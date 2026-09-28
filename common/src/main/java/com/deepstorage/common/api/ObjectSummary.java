package com.deepstorage.common.api;

import java.time.Instant;

/**
 * Public projection of an object's metadata.
 *
 * <p>Deliberately omits chunk hashes: how an object is split is an internal detail of
 * chunk-service, and exposing it through the public API would make the chunking strategy
 * part of the contract.
 *
 * @param etag hex SHA-256 of the whole object, unquoted and without an algorithm prefix
 */
public record ObjectSummary(
        String key,
        long size,
        String etag,
        String contentType,
        Instant createdAt) {

    /** Renders the ETag as an RFC 9110 strong validator: {@code "sha256:<hex>"}. */
    public String etagHeader() {
        return "\"sha256:" + etag + "\"";
    }
}
