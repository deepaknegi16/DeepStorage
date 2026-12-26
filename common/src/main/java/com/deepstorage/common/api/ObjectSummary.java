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
 * @param md5   hex MD5 of the whole object when {@code parts} is 0, otherwise the MD5 over its
 *              parts' raw MD5 digests; null when none is recorded
 */
public record ObjectSummary(
        String key,
        long size,
        String etag,
        String contentType,
        Instant createdAt,
        Integer parts,
        String md5) {

    public ObjectSummary {
        if (parts == null) {
            parts = 0;
        }
    }

    /** An object stored by a single upload, with no MD5 recorded. */
    public ObjectSummary(String key, long size, String etag, String contentType, Instant createdAt) {
        this(key, size, etag, contentType, createdAt, 0, null);
    }

    /** An object with no MD5 recorded. */
    public ObjectSummary(String key, long size, String etag, String contentType, Instant createdAt, Integer parts) {
        this(key, size, etag, contentType, createdAt, parts, null);
    }

    /**
     * Renders the ETag as an RFC 9110 strong validator: {@code "sha256:<hex>"}, or
     * {@code "sha256:<hex>-<parts>"} for a multipart object. The suffix says the digest is not of
     * the object's bytes, so a client comparing it with its own SHA-256 can tell why they differ.
     */
    public String etagHeader() {
        return "\"sha256:" + etag + (parts > 0 ? "-" + parts : "") + "\"";
    }

    /**
     * The ETag as the S3 API presents it: {@code "<md5>"} when an MD5 is recorded, which is what S3
     * clients check a single upload against, or {@code "<md5>-<parts>"} for a multipart object, as
     * S3 computes it. Otherwise the SHA-256 form without its prefix,
     * {@code "<hex>"} or {@code "<hex>-<parts>"}: 64 hex characters, so no client mistakes it for
     * an MD5 and checks it against the bytes.
     */
    public String s3Etag() {
        return "\"" + (md5 != null ? md5 : etag) + (parts > 0 ? "-" + parts : "") + "\"";
    }
}
