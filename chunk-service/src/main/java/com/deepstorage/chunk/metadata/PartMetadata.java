package com.deepstorage.chunk.metadata;

import com.deepstorage.common.api.UploadedPart;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * One stored part of a multipart upload: the internal record, carrying the chunk list that
 * {@link UploadedPart} leaves out.
 *
 * <p>A part's chunks are <em>committed</em> references, exactly like an object's: they are
 * durable, survive a restart, and keep their blobs safe from the orphan sweep. That is the point
 * of a multipart upload &mdash; a part acknowledged yesterday must still be there today.
 *
 * @param etag hex SHA-256 of the part's bytes
 * @param md5  hex MD5 of the part's bytes, or null for a part stored before MD5s were recorded
 */
public record PartMetadata(
        String uploadId,
        int partNumber,
        long size,
        String etag,
        Instant createdAt,
        List<String> chunkHashes,
        String md5) {

    public PartMetadata {
        chunkHashes = List.copyOf(chunkHashes);
    }

    /** A part with no MD5 recorded. */
    public PartMetadata(String uploadId, int partNumber, long size, String etag, Instant createdAt,
                        List<String> chunkHashes) {
        this(uploadId, partNumber, size, etag, createdAt, chunkHashes, null);
    }

    public UploadedPart toUploadedPart() {
        return new UploadedPart(partNumber, size, etag, createdAt, md5);
    }

    /**
     * Throws unless every occurrence in {@code chunks} is matched by an occurrence in one of
     * {@code parts}. Completing an upload moves the parts' references to the object; an object
     * naming a chunk no part holds would be counted against a blob nobody wrote.
     */
    static void requireDrawnFrom(List<String> chunks, List<PartMetadata> parts) {
        Map<String, Integer> available = new HashMap<>();
        for (PartMetadata part : parts) {
            for (String hash : part.chunkHashes()) {
                available.merge(hash, 1, Integer::sum);
            }
        }
        for (String hash : chunks) {
            Integer left = available.get(hash);
            if (left == null || left == 0) {
                throw new IllegalStateException("the completed object references chunk " + hash
                        + " more often than the upload's parts hold it");
            }
            available.put(hash, left - 1);
        }
    }
}
