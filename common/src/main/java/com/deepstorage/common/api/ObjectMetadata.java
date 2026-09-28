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
 * @param etag hex SHA-256 of the whole object
 */
public record ObjectMetadata(
        String key,
        long size,
        String etag,
        String contentType,
        Instant createdAt,
        List<String> chunkHashes) {

    public ObjectMetadata {
        chunkHashes = List.copyOf(chunkHashes);
    }

    public ObjectSummary toSummary() {
        return new ObjectSummary(key, size, etag, contentType, createdAt);
    }
}
