package com.deepstorage.chunk.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.unit.DataSize;

import java.nio.file.Path;

/**
 * The storage settings as configured. {@code chunkSize} and {@code chunking} may be left unset,
 * and usually should be: the store records the layout it was created with ({@link StoreLayout}),
 * and an unset setting adopts it. Use {@link StoreLayout} for the values actually in effect.
 *
 * @param root               storage root; holds {@code blobs/}, {@code tmp/} and the layout record
 * @param chunkSize          the fixed chunk size, or with content-defined chunking the
 *                           <em>maximum</em> (average half of it, minimum an eighth), so the
 *                           per-upload buffer is the same either way. Null to adopt the recorded
 *                           size, or 4 MiB for a new store
 * @param chunking           how boundaries are chosen. Null to adopt the recorded strategy, or
 *                           content-defined for a new store
 * @param allowLayoutChange  let a set {@code chunkSize} or {@code chunking} replace a different
 *                           recorded one. Stored objects keep reading either way, since each
 *                           chunk list is stored with its object, but new uploads stop
 *                           deduplicating against them, so a change is refused by default
 */
@ConfigurationProperties(prefix = "deepstorage.storage")
public record StorageProperties(Path root, DataSize chunkSize, Chunking chunking, boolean allowLayoutChange) {

    public enum Chunking {
        /** Cut every {@code chunk-size} bytes. */
        FIXED,
        /** FastCDC: cut where the content says, so an edit re-chunks only locally. */
        CONTENT_DEFINED
    }

    public StorageProperties {
        if (root == null) {
            throw new IllegalArgumentException("deepstorage.storage.root is required");
        }
        if (chunkSize != null && chunkSize.toBytes() <= 0) {
            throw new IllegalArgumentException("deepstorage.storage.chunk-size must be positive");
        }
        // One buffer of this size is allocated per in-flight upload thread, so the cap keeps a
        // misconfiguration from turning into an OOM under concurrency.
        if (chunkSize != null && chunkSize.toBytes() > Integer.MAX_VALUE / 2) {
            throw new IllegalArgumentException("deepstorage.storage.chunk-size is unreasonably large: " + chunkSize);
        }
    }

    /** The configured chunk size in bytes, or null when unset. */
    public Integer chunkSizeBytes() {
        return chunkSize == null ? null : (int) chunkSize.toBytes();
    }
}
