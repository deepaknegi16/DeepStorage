package com.deepstorage.common.api;

import java.time.Instant;

/**
 * Public projection of an object's metadata.
 *
 * <p>Deliberately omits chunk hashes: how an object is split is an internal detail of
 * chunk-service, and exposing it through the public API would make the chunking strategy
 * part of the contract.
 *
 * @param etag  unquoted hex, without an algorithm prefix: the SHA-256 of the whole object when
 *              {@code parts} is 0, otherwise the SHA-256 over its parts' raw digests
 * @param parts 0 for an object stored by a single upload, otherwise its multipart part count.
 *              Boxed so that JSON without the field still reads: absent means 0
 */
public record ObjectSummary(
        String key,
        long size,
        String etag,
        String contentType,
        Instant createdAt,
        Integer parts) {

    public ObjectSummary {
        if (parts == null) {
            parts = 0;
        }
    }

    /** An object stored by a single upload. */
    public ObjectSummary(String key, long size, String etag, String contentType, Instant createdAt) {
        this(key, size, etag, contentType, createdAt, 0);
    }

    /**
     * Renders the ETag as an RFC 9110 strong validator: {@code "sha256:<hex>"}, or
     * {@code "sha256:<hex>-<parts>"} for a multipart object. The suffix says the digest is not of
     * the object's bytes, so a client comparing it with its own SHA-256 can tell why they differ.
     */
    public String etagHeader() {
        return "\"sha256:" + etag + (parts > 0 ? "-" + parts : "") + "\"";
    }
}
