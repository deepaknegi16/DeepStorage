package com.deepstorage.common.api;

/** Header names used on the internal data-service &rarr; chunk-service hop. */
public final class InternalHeaders {

    /**
     * Carries the object's declared content type on upload.
     *
     * <p>It cannot ride in {@code Content-Type}: that header describes the request body, which
     * on the internal hop is always {@code application/octet-stream}. Sending the object's own
     * type there would make Tomcat's parameter parsing kick in for form-ish values &mdash; see
     * the note in chunk-service's config.
     */
    public static final String OBJECT_CONTENT_TYPE = "X-DeepStorage-Object-Content-Type";

    private InternalHeaders() {
    }
}
