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
        return streamUp(OBJECTS, key, contentType, contentLength, body, ObjectMetadata.class);
    }

    /**
     * PUTs {@code body} to {@code path}, streaming.
     *
     * @param contentType   the object's content type, carried in its own header, or null
     * @param contentLength the container-reported length, or -1 for a chunked request
     */
    private <T> T streamUp(String path, String key, String contentType, long contentLength, InputStream body,
                           Class<T> answer) {
        return client.put()
                .uri(builder -> builder.path(path).queryParam("key", key).build())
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
                })
                // StreamingHttpOutputMessage.Body: hands us the socket's OutputStream with no
                // message converter in the way, so bytes flow client -> here -> storage without
                // ever being collected into an array.
                .body(out -> body.transferTo(out))
                .exchange((request, response) -> requireSuccess(response).bodyTo(answer), false);
    }

    // --- multipart uploads --------------------------------------------------------------------
    // The upload id is 32 hex characters when valid; anything else is passed along for storage to
    // reject as not found. It is percent-encoded as a path segment either way, so it cannot reach
    // a different route.

    public MultipartUpload initiateUpload(String key, String contentType) {
        return client.post()
                .uri(builder -> builder.path(UPLOADS).queryParam("key", key).build())
                .headers(headers -> {
                    if (contentType != null && !contentType.isBlank()) {
                        headers.set(InternalHeaders.OBJECT_CONTENT_TYPE, contentType);
                    }
                })
                .exchange((request, response) -> requireSuccess(response).bodyTo(MultipartUpload.class), false);
    }

    /** Streams one part; never buffers it. See {@link #upload} for {@code contentLength}. */
    public UploadedPart uploadPart(String key, String uploadId, int partNumber, long contentLength, InputStream body) {
        return client.put()
                .uri(builder -> builder.path(UPLOADS).pathSegment(uploadId, "parts", Integer.toString(partNumber))
                        .queryParam("key", key).build())
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .headers(headers -> {
                    if (contentLength >= 0) {
                        headers.setContentLength(contentLength);
                    }
                })
                .body(out -> body.transferTo(out))
                .exchange((request, response) -> requireSuccess(response).bodyTo(UploadedPart.class), false);
    }

    public ListPartsResponse listParts(String key, String uploadId) {
        return client.get()
                .uri(builder -> builder.path(UPLOADS).pathSegment(uploadId).queryParam("key", key).build())
                .exchange((request, response) -> requireSuccess(response).bodyTo(ListPartsResponse.class), false);
    }

    public ObjectMetadata completeUpload(String key, String uploadId, CompleteMultipartUploadRequest parts) {
        return client.post()
                .uri(builder -> builder.path(UPLOADS).pathSegment(uploadId, "complete")
                        .queryParam("key", key).build())
                .contentType(MediaType.APPLICATION_JSON)
                .body(parts)
                .exchange((request, response) -> requireSuccess(response).bodyTo(ObjectMetadata.class), false);
    }

    public void abortUpload(String key, String uploadId) {
        client.delete()
                .uri(builder -> builder.path(UPLOADS).pathSegment(uploadId).queryParam("key", key).build())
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
                .uri(builder -> builder.path(OBJECTS).queryParam("key", key).build())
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
                .uri(builder -> builder.path(OBJECTS).queryParam("key", key).build())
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
                .uri(builder -> builder.path(OBJECTS).queryParam("key", key).build())
                .exchange((request, response) -> requireSuccess(response), false);
    }

    public ListObjectsResponse list(String prefix, int limit) {
        return client.get()
                .uri(builder -> builder.path(OBJECTS + "/list")
                        .queryParam("prefix", prefix)
                        .queryParam("limit", limit)
                        .build())
                .exchange((request, response) ->
                        requireSuccess(response).bodyTo(ListObjectsResponse.class), false);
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
