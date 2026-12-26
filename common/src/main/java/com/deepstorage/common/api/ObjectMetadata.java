package com.deepstorage.common.api;

import java.time.Instant;
import java.util.List;

/**
 * Internal metadata record: the value stored in the metadata KV and the body exchanged on
 * the data-service &harr; chunk-service hop.
 *
 * <p>{@code chunkHashes} is ordered and is the only link from an object to its blobs. It may
 * contain the same hash more than once (a run of identical chunks), and every occurrence
 * counts as a separate reference &mdash; see {@code MetadataStore}.
 *
 * <p>Empty objects are represented by an empty chunk list, not by a zero-length chunk.
 *
 * @param etag  hex SHA-256 of the whole object when {@code parts} is 0; for an object assembled
 *              from a multipart upload, hex SHA-256 over its parts' raw SHA-256 digests in order
 * @param parts 0 for an object stored by a single upload, otherwise how many parts it was
 *              assembled from. Boxed so that JSON without the field, from a build that predates
 *              multipart uploads, still reads: absent means 0
 * @param md5   the digest behind the S3 ETag, or null for an object stored before MD5s were
 *              recorded. Hex MD5 of the whole object when {@code parts} is 0; otherwise hex MD5
 *              over its parts' raw MD5 digests in order, which is S3's scheme
 */
public record ObjectMetadata(
        String key,
        long size,
        String etag,
        String contentType,
        Instant createdAt,
        List<String> chunkHashes,
        Integer parts,
        String md5) {

    public ObjectMetadata {
        chunkHashes = List.copyOf(chunkHashes);
        if (parts == null) {
            parts = 0;
        }
        if (parts < 0) {
            throw new IllegalArgumentException("parts must not be negative, was " + parts);
        }
    }

    /** An object stored by a single upload, with no MD5 recorded. */
    public ObjectMetadata(String key, long size, String etag, String contentType, Instant createdAt,
                          List<String> chunkHashes) {
        this(key, size, etag, contentType, createdAt, chunkHashes, 0, null);
    }

    /** An object with no MD5 recorded. */
    public ObjectMetadata(String key, long size, String etag, String contentType, Instant createdAt,
                          List<String> chunkHashes, Integer parts) {
        this(key, size, etag, contentType, createdAt, chunkHashes, parts, null);
    }

    public ObjectSummary toSummary() {
        return new ObjectSummary(key, size, etag, contentType, createdAt, parts, md5);
    }
}
