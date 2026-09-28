package com.deepstorage.chunk.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.unit.DataSize;

import java.nio.file.Path;

/**
 * @param root      storage root; holds {@code blobs/} and {@code tmp/}
 * @param chunkSize fixed chunk size. Changing it does not rewrite existing objects &mdash;
 *                  each object's chunk list is already recorded, so old objects keep reading
 *                  correctly; only new uploads use the new size.
 */
@ConfigurationProperties(prefix = "deepstorage.storage")
public record StorageProperties(Path root, DataSize chunkSize) {

    public StorageProperties {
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
