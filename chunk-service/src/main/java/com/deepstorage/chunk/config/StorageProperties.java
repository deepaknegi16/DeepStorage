package com.deepstorage.chunk.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.unit.DataSize;

import java.nio.file.Path;

/**
 * @param root      storage root; holds {@code blobs/} and {@code tmp/}
 * @param chunkSize the fixed chunk size, or with content-defined chunking the <em>maximum</em>
 *                  (average half of it, minimum an eighth), so the per-upload buffer is the same
 *                  either way. Changing it does not rewrite existing objects &mdash; each object's
 *                  chunk list is already recorded, so old objects keep reading correctly; only
 *                  new uploads use the new size.
 * @param chunking  how boundaries are chosen. Switching does not affect stored objects either,
 *                  but new uploads of content already stored under the other strategy will not
 *                  deduplicate against it, since its chunks are cut in different places
 */
@ConfigurationProperties(prefix = "deepstorage.storage")
public record StorageProperties(Path root, DataSize chunkSize, Chunking chunking) {

    public enum Chunking {
        /** Cut every {@code chunk-size} bytes. */
        FIXED,
        /** FastCDC: cut where the content says, so an edit re-chunks only locally. */
        CONTENT_DEFINED
    }

    public StorageProperties {
        if (chunking == null) {
            chunking = Chunking.FIXED;
        }
        if (root == null) {
            throw new IllegalArgumentException("deepstorage.storage.root is required");
        }
        if (chunkSize == null || chunkSize.toBytes() <= 0) {
            throw new IllegalArgumentException("deepstorage.storage.chunk-size must be positive");
        }
        // One buffer of this size is allocated per in-flight upload thread, so the cap keeps a
        // misconfiguration from turning into an OOM under concurrency.
        if (chunkSize.toBytes() > Integer.MAX_VALUE / 2) {
            throw new IllegalArgumentException("deepstorage.storage.chunk-size is unreasonably large: " + chunkSize);
        }
    }

    public int chunkSizeBytes() {
        return (int) chunkSize.toBytes();
    }
}
