package com.deepstorage.common.api;

import java.time.Instant;

/**
 * One stored part of a multipart upload, as reported to clients.
 *
 * @param etag hex SHA-256 of the part's bytes, unquoted and without an algorithm prefix
 */
public record UploadedPart(int partNumber, long size, String etag, Instant createdAt) {

    /** The part's ETag as an RFC 9110 strong validator: {@code "sha256:<hex>"}. */
    public String etagHeader() {
        return "\"sha256:" + etag + "\"";
    }
}
