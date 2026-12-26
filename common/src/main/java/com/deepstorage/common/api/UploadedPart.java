package com.deepstorage.common.api;

import java.time.Instant;

/**
 * One stored part of a multipart upload, as reported to clients.
 *
 * @param etag hex SHA-256 of the part's bytes, unquoted and without an algorithm prefix
 * @param md5  hex MD5 of the part's bytes, or null for a part stored before MD5s were recorded
 */
public record UploadedPart(int partNumber, long size, String etag, Instant createdAt, String md5) {

    /** A part with no MD5 recorded. */
    public UploadedPart(int partNumber, long size, String etag, Instant createdAt) {
        this(partNumber, size, etag, createdAt, null);
    }

    /** The part's ETag as an RFC 9110 strong validator: {@code "sha256:<hex>"}. */
    public String etagHeader() {
        return "\"sha256:" + etag + "\"";
    }

    /** The part's ETag as the S3 API presents it: its MD5, or its SHA-256 when it has none. */
    public String s3Etag() {
        return "\"" + (md5 != null ? md5 : etag) + "\"";
    }
}
