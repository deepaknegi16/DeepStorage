package com.deepstorage.data.client;

import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;

/**
 * A non-2xx response from chunk-service, captured so it can be forwarded to the caller verbatim.
 *
 * <p>Forwarding rather than re-describing keeps one source of truth for error shapes: a 404 for a
 * missing object says the same thing at the edge as it does inside, and a storage-side problem
 * detail is not flattened into a generic 502.
 *
 * <p>Safe to buffer: this is an error body, which is small by construction.
 */
public class UpstreamProblemException extends RuntimeException {

    private final HttpStatusCode status;
    private final MediaType contentType;
    private final byte[] body;

    public UpstreamProblemException(HttpStatusCode status, MediaType contentType, byte[] body) {
        super("chunk-service responded " + status);
        this.status = status;
        this.contentType = contentType;
        this.body = body;
    }

    public HttpStatusCode status() {
        return status;
    }

    public MediaType contentType() {
        return contentType;
    }

    public byte[] body() {
        return body.clone();
    }
}
