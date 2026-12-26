package com.deepstorage.data.client;

import com.deepstorage.common.api.CompleteMultipartUploadRequest;
import com.deepstorage.common.api.InternalHeaders;
import com.deepstorage.common.api.ListObjectsResponse;
import com.deepstorage.common.api.ListPartsResponse;
import com.deepstorage.common.api.MultipartUpload;
import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.UploadedPart;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.web.client.RestClient.RequestHeadersSpec.ConvertibleClientHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;

/** The storage hop. Streams request and response bodies; never buffers object content. */
@Component
public class ChunkServiceClient {

    /*
     * Every key travels as a URI variable ("{key}"), never as literal template text. Spring encodes
     * a literal query value only where it is illegal, so a '+' went through as '+' and Tomcat read
     * it as a space: "a+b.txt" was stored as "a b.txt". A variable is encoded in full.
     */
    private static final String OBJECTS = "/internal/objects";
    private static final String UPLOADS = "/internal/uploads";

    /**
     * Headers worth carrying from the storage response to the caller. Deliberately excludes the
     * hop-by-hop ones ({@code Transfer-Encoding}, {@code Connection}) and {@code Content-Length},
     * which is set explicitly from the upstream value so the two cannot disagree.
     */
    private static final List<String> FORWARDED_RESPONSE_HEADERS = List.of(
            HttpHeaders.CONTENT_TYPE, HttpHeaders.ETAG, HttpHeaders.LAST_MODIFIED,
            HttpHeaders.ACCEPT_RANGES, HttpHeaders.CONTENT_RANGE);

    private final RestClient client;

    public ChunkServiceClient(RestClient client) {
        this.client = client;
    }

    /**
     * Streams {@code body} to storage under {@code key}.
     *
     * @param contentLength the length the container reported, or -1 if the caller used chunked
     *                      encoding and the length is unknown
     */
    public ObjectMetadata upload(String key, String contentType, long contentLength, InputStream body) {
        return upload(key, contentType, contentLength, body, null, null, null, null);
    }

    /**
     * As {@link #upload(String, String, long, InputStream)}, asking storage to refuse the upload
     * before it commits unless the body has these digests and the key meets these conditions.
     *
     * @param expectedSha256 hex, or null
     * @param expectedMd5    hex, or null
     * @param ifMatch        ETags, one of which the object being replaced must have, or null
     * @param ifNoneMatch    {@code *} to only create, never replace, or null
     */
    public ObjectMetadata upload(String key, String contentType, long contentLength, InputStream body,
                                 String expectedSha256, String expectedMd5, String ifMatch, String ifNoneMatch) {
        return streamUp(OBJECTS, key, contentType, contentLength, body, ObjectMetadata.class, headers -> {
            expectDigests(headers, expectedSha256, expectedMd5);
            if (ifMatch != null) {
                headers.set(HttpHeaders.IF_MATCH, ifMatch);
            }
            if (ifNoneMatch != null) {
                headers.set(HttpHeaders.IF_NONE_MATCH, ifNoneMatch);
            }
        });
    }

    private static void expectDigests(HttpHeaders headers, String expectedSha256, String expectedMd5) {
        if (expectedSha256 != null) {
            headers.set(InternalHeaders.EXPECTED_SHA256, expectedSha256);
        }
        if (expectedMd5 != null) {
            headers.set(InternalHeaders.EXPECTED_MD5, expectedMd5);
        }
    }

    /**
     * PUTs {@code body} to {@code path}, streaming.
     *
     * @param contentType   the object's content type, carried in its own header, or null
     * @param contentLength the container-reported length, or -1 for a chunked request
     */
    private <T> T streamUp(String path, String key, String contentType, long contentLength, InputStream body,
                           Class<T> answer, java.util.function.Consumer<HttpHeaders> extraHeaders) {
        return client.put()
                .uri(builder -> builder.path(path).queryParam("key", "{key}").build(key))
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .headers(headers -> {
                    if (contentType != null && !contentType.isBlank()) {
                        headers.set(InternalHeaders.OBJECT_CONTENT_TYPE, contentType);
                    }
                    // Pass through only the container-reported length. Declaring a length and then
                    // writing a different number of bytes makes the JDK client throw, so a
                    // client-supplied header we have not validated must never be trusted here.
                    // Omitting it is fine: the request is then chunked, which storage handles.
                    if (contentLength >= 0) {
                        headers.setContentLength(contentLength);
                    }
                    extraHeaders.accept(headers);
                })
                // StreamingHttpOutputMessage.Body: hands us the socket's OutputStream with no
                // message converter in the way, so bytes flow client -> here -> storage without
                // ever being collected into an array.
                .body(out -> body.transferTo(out))
                .exchange((request, response) -> requireSuccess(response).bodyTo(answer), false);
    }

    // --- multipart uploads --------------------------------------------------------------------
    // The upload id is 32 hex characters when valid; anything else is passed along for storage to
    // reject as not found. It is a URI variable, encoded as one path segment, so it cannot reach a
    // different route or be read as template syntax.

    public MultipartUpload initiateUpload(String key, String contentType) {
        return client.post()
                .uri(builder -> builder.path(UPLOADS).queryParam("key", "{key}").build(key))
                .headers(headers -> {
                    if (contentType != null && !contentType.isBlank()) {
                        headers.set(InternalHeaders.OBJECT_CONTENT_TYPE, contentType);
                    }
                })
                .exchange((request, response) -> requireSuccess(response).bodyTo(MultipartUpload.class), false);
    }

    /** Streams one part; never buffers it. See {@link #upload} for {@code contentLength}. */
    public UploadedPart uploadPart(String key, String uploadId, int partNumber, long contentLength, InputStream body) {
        return uploadPart(key, uploadId, partNumber, contentLength, body, null, null);
    }

    /** As above, asking storage to refuse the part unless it has these hex digests; either may be null. */
    public UploadedPart uploadPart(String key, String uploadId, int partNumber, long contentLength, InputStream body,
                                   String expectedSha256, String expectedMd5) {
        return client.put()
                .uri(builder -> builder.path(UPLOADS).pathSegment("{uploadId}", "parts", Integer.toString(partNumber))
                        .queryParam("key", "{key}").build(uploadId, key))
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .headers(headers -> {
                    if (contentLength >= 0) {
                        headers.setContentLength(contentLength);
                    }
                    expectDigests(headers, expectedSha256, expectedMd5);
                })
                .body(out -> body.transferTo(out))
                .exchange((request, response) -> requireSuccess(response).bodyTo(UploadedPart.class), false);
    }

    public ListPartsResponse listParts(String key, String uploadId) {
        return client.get()
                .uri(builder -> builder.path(UPLOADS).pathSegment("{uploadId}").queryParam("key", "{key}").build(uploadId, key))
                .exchange((request, response) -> requireSuccess(response).bodyTo(ListPartsResponse.class), false);
    }

    public ObjectMetadata completeUpload(String key, String uploadId, CompleteMultipartUploadRequest parts) {
        return client.post()
                .uri(builder -> builder.path(UPLOADS).pathSegment("{uploadId}", "complete")
                        .queryParam("key", "{key}").build(uploadId, key))
                .contentType(MediaType.APPLICATION_JSON)
                .body(parts)
                .exchange((request, response) -> requireSuccess(response).bodyTo(ObjectMetadata.class), false);
    }

    public void abortUpload(String key, String uploadId) {
        client.delete()
                .uri(builder -> builder.path(UPLOADS).pathSegment("{uploadId}").queryParam("key", "{key}").build(uploadId, key))
                .exchange((request, response) -> requireSuccess(response), false);
    }

    /**
     * Streams the object to {@code servletResponse}, copying the storage response's headers first.
     *
     * <p>All of it happens inside the exchange callback because the upstream response &mdash; and
     * therefore its body stream &mdash; is closed as soon as the callback returns.
     *
     * <p>Range handling is entirely storage's: {@code range} and {@code ifRange} are forwarded
     * as received, and the status ({@code 200} or {@code 206}) and {@code Content-Range} come
     * back unchanged. A {@code 416} is passed through as a status with its
     * {@code Content-Range}, not as an error, because that header is what tells the client the
     * object's length.
     *
     * @param range   the caller's {@code Range} header, or null
     * @param ifRange the caller's {@code If-Range} header, or null
     */
    public void download(String key, String range, String ifRange, HttpServletResponse servletResponse)
            throws IOException {
        client.get()
                .uri(builder -> builder.path(OBJECTS).queryParam("key", "{key}").build(key))
                .headers(headers -> {
                    if (range != null) {
                        headers.set(HttpHeaders.RANGE, range);
                    }
                    if (ifRange != null) {
                        headers.set(HttpHeaders.IF_RANGE, ifRange);
                    }
                })
                .exchange((request, response) -> {
                    if (response.getStatusCode().value() == HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE.value()) {
                        servletResponse.setStatus(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE.value());
                        copyHeaders(response, servletResponse);
                        servletResponse.setContentLengthLong(0);
                        return null;
                    }
                    requireSuccess(response);
                    servletResponse.setStatus(response.getStatusCode().value());
                    copyHeaders(response, servletResponse);
                    long length = response.getHeaders().getContentLength();
                    if (length >= 0) {
                        servletResponse.setContentLengthLong(length);
                    }
                    try (InputStream upstream = response.getBody()) {
                        OutputStream out = servletResponse.getOutputStream();
                        upstream.transferTo(out);
                        out.flush();
                    }
                    return null;
                }, false);
    }

    /** Copies the object's headers onto {@code servletResponse} without fetching its body. */
    public void head(String key, HttpServletResponse servletResponse) {
        client.head()
                .uri(builder -> builder.path(OBJECTS).queryParam("key", "{key}").build(key))
                .exchange((request, response) -> {
                    requireSuccess(response);
                    copyHeaders(response, servletResponse);
                    long length = response.getHeaders().getContentLength();
                    if (length >= 0) {
                        servletResponse.setContentLengthLong(length);
                    }
                    return null;
                }, false);
    }

    public void delete(String key) {
        client.delete()
                .uri(builder -> builder.path(OBJECTS).queryParam("key", "{key}").build(key))
                .exchange((request, response) -> requireSuccess(response), false);
    }

    public ListObjectsResponse list(String prefix, int limit) {
        return list(prefix, limit, null, null);
    }

    /**
     * @param startAfter null, or the previous page's {@code nextStartAfter}
     * @param delimiter  null for a flat listing
     */
    public ListObjectsResponse list(String prefix, int limit, String startAfter, String delimiter) {
        return client.get()
                .uri(builder -> {
                    builder.path(OBJECTS + "/list").queryParam("prefix", "{prefix}").queryParam("limit", limit);
                    if (startAfter != null) {
                        builder.queryParam("startAfter", "{startAfter}");
                    }
                    if (delimiter != null) {
                        builder.queryParam("delimiter", "{delimiter}");
                    }
                    // Values as URI variables, so they are encoded in full: a prefix holding '&',
                    // '+' or '{' must reach storage as written.
                    java.util.Map<String, String> values = new java.util.HashMap<>();
                    values.put("prefix", prefix);
                    values.put("startAfter", startAfter);
                    values.put("delimiter", delimiter);
                    return builder.build(values);
                })
                .exchange((request, response) ->
                        requireSuccess(response).bodyTo(ListObjectsResponse.class), false);
    }

    /** The storage response's headers for {@code key}, without its body. */
    public HttpHeaders headers(String key) {
        return client.head()
                .uri(builder -> builder.path(OBJECTS).queryParam("key", "{key}").build(key))
                .exchange((request, response) -> {
                    requireSuccess(response);
                    HttpHeaders copy = new HttpHeaders();
                    copy.putAll(response.getHeaders());
                    return copy;
                }, false);
    }

    /** Receives a successful (or {@code 416}) download while its body is still open. */
    @FunctionalInterface
    public interface DownloadHandler {
        void handle(int status, HttpHeaders headers, InputStream body) throws IOException;
    }

    /**
     * Streams the object to {@code handler}, which must finish with the body before returning.
     * Error statuses other than {@code 416} throw {@link UpstreamProblemException} first.
     */
    public void download(String key, String range, String ifRange, DownloadHandler handler) {
        client.get()
                .uri(builder -> builder.path(OBJECTS).queryParam("key", "{key}").build(key))
                .headers(headers -> {
                    if (range != null) {
                        headers.set(HttpHeaders.RANGE, range);
                    }
                    if (ifRange != null) {
                        headers.set(HttpHeaders.IF_RANGE, ifRange);
                    }
                })
                .exchange((request, response) -> {
                    int status = response.getStatusCode().value();
                    if (status != HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE.value()) {
                        requireSuccess(response);
                    }
                    try (InputStream body = response.getBody()) {
                        handler.handle(status, response.getHeaders(), body);
                    }
                    return null;
                }, false);
    }

    /**
     * Captures a non-2xx response and throws, otherwise returns it for body conversion. Returning
     * the convertible type keeps {@code bodyTo} available at the call sites.
     */
    private static ConvertibleClientHttpResponse requireSuccess(ConvertibleClientHttpResponse response)
            throws IOException {
        HttpStatusCode status = response.getStatusCode();
        if (status.isError()) {
            try (InputStream in = response.getBody()) {
                throw new UpstreamProblemException(status, response.getHeaders().getContentType(),
                        in.readAllBytes());
            }
        }
        return response;
    }

    private static void copyHeaders(ClientHttpResponse from, HttpServletResponse to) {
        for (String name : FORWARDED_RESPONSE_HEADERS) {
            String value = from.getHeaders().getFirst(name);
            if (value != null) {
                to.setHeader(name, value);
            }
        }
    }
}
