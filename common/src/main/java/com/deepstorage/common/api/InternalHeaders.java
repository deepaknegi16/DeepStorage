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

    /**
     * On upload: hex SHA-256 the body must have, or the upload is refused before it commits. Lets
     * the S3 gateway enforce {@code x-amz-content-sha256} without buffering: only chunk-service
     * sees the whole stream before deciding to commit.
     */
    public static final String EXPECTED_SHA256 = "X-DeepStorage-Expected-SHA256";

    /** On upload: hex MD5 the body must have ({@code Content-MD5}, decoded). As above. */
    public static final String EXPECTED_MD5 = "X-DeepStorage-Expected-MD5";

    /**
     * On download and HEAD, when an MD5 is recorded: the object's S3 ETag, unquoted. That is its hex
     * MD5, or {@code <md5>-<parts>} for an object assembled from a multipart upload.
     */
    public static final String CONTENT_MD5 = "X-DeepStorage-Content-MD5";

    private InternalHeaders() {
    }
}
