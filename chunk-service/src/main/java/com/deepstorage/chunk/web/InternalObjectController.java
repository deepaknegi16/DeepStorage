package com.deepstorage.chunk.web;

import com.deepstorage.chunk.service.ObjectReadHandle;
import com.deepstorage.chunk.service.ObjectStorageService;
import com.deepstorage.common.api.InternalHeaders;
import com.deepstorage.common.api.ListObjectsResponse;
import com.deepstorage.common.api.ObjectKeys;
import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.chunk.metadata.MetadataStore;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

/**
 * The internal storage API. Not intended to be reachable from outside the deployment: it has no
 * authentication and trusts the key it is given.
 *
 * <p>The key travels as a query parameter rather than in the path. On this hop we control both
 * ends, and a query parameter avoids the whole class of path problems &mdash; Tomcat rejecting
 * percent-encoded slashes, path normalisation rewriting segments &mdash; for keys that are
 * perfectly legal objects.
 */
@RestController
@RequestMapping("/internal/objects")
class InternalObjectController {

    private static final int DEFAULT_LIST_LIMIT = 1000;
    private static final int MAX_LIST_LIMIT = 10_000;

    private final ObjectStorageService storage;

    InternalObjectController(ObjectStorageService storage) {
        this.storage = storage;
    }

    /**
     * Stores the request body under {@code key}.
     *
     * <p>Reads {@link HttpServletRequest#getInputStream()} directly. Nothing about this path
     * buffers the body, so object size is bounded by disk rather than by heap.
     */
    @PutMapping
    ResponseEntity<ObjectMetadata> put(
            @RequestParam String key,
            @RequestHeader(value = InternalHeaders.OBJECT_CONTENT_TYPE, required = false)
            String objectContentType,
            HttpServletRequest request) throws IOException {

        ObjectKeys.validate(key);
        try (InputStream body = request.getInputStream()) {
            ObjectMetadata stored = storage.ingest(key, objectContentType, body);
            return ResponseEntity.status(HttpStatus.CREATED).body(stored);
        }
    }

    /**
     * Reassembles the object's chunks into the response body, or one byte range of it.
     *
     * <p>See {@link RangeRequest} for which {@code Range} requests become a {@code 206}. A
     * {@code 416} carries no body, only {@code Content-Range: bytes *}{@code /size}, which is what
     * a client needs to retry with a valid range.
     */
    @GetMapping
    void get(@RequestParam String key,
             @RequestHeader(value = HttpHeaders.RANGE, required = false) String range,
             @RequestHeader(value = HttpHeaders.IF_RANGE, required = false) String ifRange,
             HttpServletResponse response) throws IOException {
        ObjectKeys.validate(key);
        try (ObjectReadHandle handle = storage.open(key).orElseThrow(() -> new ObjectNotFoundException(key))) {
            ObjectMetadata metadata = handle.metadata();
            applyMetadataHeaders(response, metadata);
            long size = metadata.size();
            // Status and lengths are set before the first byte: once the stream is written the
            // headers are committed.
            switch (RangeRequest.decide(range, ifRange, metadata.toSummary().etagHeader(), size)) {
                case RangeRequest.Unsatisfiable u -> {
                    response.setStatus(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE.value());
                    response.setHeader(HttpHeaders.CONTENT_RANGE, RangeRequest.Unsatisfiable.contentRange(size));
                    response.setContentLengthLong(0);
                }
                case RangeRequest.Partial p -> {
                    response.setStatus(HttpStatus.PARTIAL_CONTENT.value());
                    response.setHeader(HttpHeaders.CONTENT_RANGE, p.contentRange(size));
                    response.setContentLengthLong(p.length());
                    OutputStream out = response.getOutputStream();
                    handle.writeRange(out, p.first(), p.length());
                    out.flush();
                }
                case RangeRequest.Full f -> {
                    response.setContentLengthLong(size);
                    OutputStream out = response.getOutputStream();
                    handle.writeTo(out);
                    out.flush();
                }
            }
        }
    }

    /**
     * Metadata only.
     *
     * <p>A dedicated mapping, not Spring's automatic HEAD-from-GET: that would run the GET
     * handler and discard the body, so every HEAD would reassemble the whole object from disk
     * to produce headers it already had.
     */
    @RequestMapping(method = RequestMethod.HEAD)
    void head(@RequestParam String key, HttpServletResponse response) {
        ObjectKeys.validate(key);
        ObjectMetadata metadata = storage.head(key).orElseThrow(() -> new ObjectNotFoundException(key));
        applyMetadataHeaders(response, metadata);
        response.setContentLengthLong(metadata.size());
    }

    @DeleteMapping
    ResponseEntity<Void> delete(@RequestParam String key) {
        ObjectKeys.validate(key);
        if (!storage.delete(key)) {
            throw new ObjectNotFoundException(key);
        }
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/list")
    ListObjectsResponse list(
            @RequestParam(defaultValue = "") String prefix,
            @RequestParam(defaultValue = "" + DEFAULT_LIST_LIMIT) int limit) {

        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive, was " + limit);
        }
        MetadataStore.ListPage page = storage.list(prefix, Math.min(limit, MAX_LIST_LIMIT));
        return new ListObjectsResponse(prefix, page.objects(), page.truncated());
    }

    private static void applyMetadataHeaders(HttpServletResponse response, ObjectMetadata metadata) {
        response.setStatus(HttpStatus.OK.value());
        response.setContentType(metadata.contentType());
        response.setHeader(HttpHeaders.ETAG, metadata.toSummary().etagHeader());
        response.setHeader(HttpHeaders.ACCEPT_RANGES, "bytes");
        response.setHeader(HttpHeaders.LAST_MODIFIED,
                java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME
                        .format(metadata.createdAt().atZone(java.time.ZoneOffset.UTC)));
    }
}
