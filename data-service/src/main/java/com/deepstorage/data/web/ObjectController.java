package com.deepstorage.data.web;

import com.deepstorage.common.api.CompleteMultipartUploadRequest;
import com.deepstorage.common.api.ListObjectsResponse;
import com.deepstorage.common.api.ListPartsResponse;
import com.deepstorage.common.api.MultipartUpload;
import com.deepstorage.common.api.ObjectKeys;
import com.deepstorage.common.api.ObjectSummary;
import com.deepstorage.common.api.UploadedPart;
import com.deepstorage.data.client.ChunkServiceClient;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.io.InputStream;

/**
 * The public object API.
 *
 * <p>Routes capture the key with {@code {*key}} so it can contain slashes. Under Spring's
 * {@code PathPattern} matcher that capture includes a leading slash, which
 * {@link ObjectKeys#normalize} strips.
 *
 * <p>This controller holds no state and stores nothing: it validates, hands the stream to
 * storage, and forwards what comes back.
 *
 * <h2>Multipart routes</h2>
 * Multipart uploads share the object's URL and are told apart by query parameters, as in S3:
 * {@code ?uploads} starts one, {@code ?uploadId=} names one, and {@code &partNumber=} names a
 * part. The plain object routes declare {@code !uploadId}, so a request carrying an upload id
 * can never fall through to them: a part {@code PUT} that forgot its {@code partNumber} is
 * rejected with {@code 400} instead of overwriting the object with one part's bytes.
 */
@RestController
class ObjectController {

    private static final int DEFAULT_LIST_LIMIT = 1000;

    private final ChunkServiceClient storage;

    ObjectController(ChunkServiceClient storage) {
        this.storage = storage;
    }

    /**
     * Stores the request body under the key.
     *
     * <p>Rejects form encodings outright. Tomcat parses a {@code application/x-www-form-urlencoded}
     * body into request parameters before a handler runs, which would leave
     * {@code getInputStream()} empty and silently store a zero-byte object.
     */
    @PutMapping(path = "/objects/{*key}", params = "!uploadId")
    ResponseEntity<ObjectSummary> put(@PathVariable String key, HttpServletRequest request)
            throws IOException {

        String normalized = ObjectKeys.normalize(key);
        rejectFormEncodedBody(request);

        try (InputStream body = request.getInputStream()) {
            ObjectSummary stored = storage
                    .upload(normalized, request.getContentType(), request.getContentLengthLong(), body)
                    .toSummary();
            return ResponseEntity.status(HttpStatus.CREATED)
                    .eTag(stored.etagHeader())
                    .body(stored);
        }
    }

    /** The object, or one byte range of it; {@code Range} and {@code If-Range} pass through. */
    @GetMapping(path = "/objects/{*key}", params = "!uploadId")
    void get(@PathVariable String key,
             @RequestHeader(value = HttpHeaders.RANGE, required = false) String range,
             @RequestHeader(value = HttpHeaders.IF_RANGE, required = false) String ifRange,
             HttpServletResponse response) throws IOException {
        storage.download(ObjectKeys.normalize(key), range, ifRange, response);
    }

    /**
     * Metadata only.
     *
     * <p>Mapped explicitly rather than relying on Spring servicing HEAD from the GET handler: that
     * fallback runs the handler and discards the body, so every HEAD would pull the entire object
     * across the network just to throw it away.
     */
    @RequestMapping(path = "/objects/{*key}", method = RequestMethod.HEAD)
    void head(@PathVariable String key, HttpServletResponse response) {
        storage.head(ObjectKeys.normalize(key), response);
    }

    @DeleteMapping(path = "/objects/{*key}", params = "!uploadId")
    ResponseEntity<Void> delete(@PathVariable String key) {
        storage.delete(ObjectKeys.normalize(key));
        return ResponseEntity.noContent().build();
    }

    /**
     * Starts a multipart upload. The request's {@code Content-Type}, if any, is the type the
     * completed object will carry; the request has no body.
     */
    @PostMapping(path = "/objects/{*key}", params = "uploads")
    ResponseEntity<MultipartUpload> initiateUpload(@PathVariable String key, HttpServletRequest request) {
        MultipartUpload upload = storage.initiateUpload(ObjectKeys.normalize(key), request.getContentType());
        return ResponseEntity.status(HttpStatus.CREATED).body(upload);
    }

    /** Stores the body as one part, replacing any earlier upload of the same part number. */
    @PutMapping(path = "/objects/{*key}", params = {"uploadId", "partNumber"})
    ResponseEntity<UploadedPart> uploadPart(@PathVariable String key, @RequestParam String uploadId,
                                            @RequestParam int partNumber, HttpServletRequest request)
            throws IOException {
        String normalized = ObjectKeys.normalize(key);
        rejectFormEncodedBody(request);
        try (InputStream body = request.getInputStream()) {
            UploadedPart part = storage.uploadPart(normalized, uploadId, partNumber,
                    request.getContentLengthLong(), body);
            return ResponseEntity.ok().eTag(part.etagHeader()).body(part);
        }
    }

    /** The parts stored so far, so a client that lost track can resume. */
    @GetMapping(path = "/objects/{*key}", params = "uploadId")
    ListPartsResponse listParts(@PathVariable String key, @RequestParam String uploadId) {
        return storage.listParts(ObjectKeys.normalize(key), uploadId);
    }

    /** Assembles the listed parts into the object, replacing any object at the key. */
    @PostMapping(path = "/objects/{*key}", params = "uploadId")
    ResponseEntity<ObjectSummary> completeUpload(@PathVariable String key, @RequestParam String uploadId,
                                                 @RequestBody CompleteMultipartUploadRequest parts) {
        ObjectSummary stored = storage.completeUpload(ObjectKeys.normalize(key), uploadId, parts).toSummary();
        return ResponseEntity.status(HttpStatus.CREATED).eTag(stored.etagHeader()).body(stored);
    }

    /** Discards the upload and its parts. */
    @DeleteMapping(path = "/objects/{*key}", params = "uploadId")
    ResponseEntity<Void> abortUpload(@PathVariable String key, @RequestParam String uploadId) {
        storage.abortUpload(ObjectKeys.normalize(key), uploadId);
        return ResponseEntity.noContent().build();
    }

    /**
     * Lists keys under a prefix.
     *
     * <p>This literal mapping and {@code /objects/{*key}} both match {@code /objects}.
     * {@code PathPattern}'s specificity ordering puts the literal first, so this wins; there is a
     * test for it, because the failure mode would be a listing request being treated as a read of
     * an empty key.
     */
    @GetMapping("/objects")
    ListObjectsResponse list(
            @RequestParam(defaultValue = "") String prefix,
            @RequestParam(defaultValue = "" + DEFAULT_LIST_LIMIT) int limit) {
        return storage.list(prefix, limit);
    }

    private static void rejectFormEncodedBody(HttpServletRequest request) {
        String contentType = request.getContentType();
        if (contentType == null) {
            return;
        }
        MediaType type = MediaType.parseMediaType(contentType);
        if (MediaType.APPLICATION_FORM_URLENCODED.isCompatibleWith(type)
                || MediaType.MULTIPART_FORM_DATA.isCompatibleWith(type)) {
            throw new UnsupportedUploadEncodingException(type);
        }
    }

    /** A form-encoded upload, which the servlet container would consume before we could read it. */
    static class UnsupportedUploadEncodingException extends RuntimeException {
        UnsupportedUploadEncodingException(MediaType type) {
            super("Upload the object as a raw request body; " + type + " is not supported. "
                    + "Send the bytes with Content-Type: " + MediaType.APPLICATION_OCTET_STREAM_VALUE
                    + " (curl: use -T or --data-binary, not -d).");
        }
    }
}
