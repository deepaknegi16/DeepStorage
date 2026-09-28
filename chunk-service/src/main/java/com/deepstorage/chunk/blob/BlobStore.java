package com.deepstorage.chunk.blob;

import java.io.IOException;
import java.io.InputStream;

/**
 * Content-addressed chunk storage. The seam for replacing local files with a distributed or
 * object-backed store later.
 *
 * <p>Blobs are addressed only by the hash of their content, never by object key, so the same
 * bytes stored under many keys occupy one blob and no operation on a key can reach a path.
 */
public interface BlobStore {

    /**
     * Durably stores {@code len} bytes of {@code buf} under {@code hash}.
     *
     * <p>Idempotent: writing a hash that already exists is a no-op from the caller's point of
     * view. Implementations should still perform the write rather than short-circuit on an
     * existence check &mdash; it costs a few hundred microseconds and makes the store
     * self-healing if a blob was truncated or lost.
     */
    void put(String hash, byte[] buf, int off, int len) throws IOException;

    boolean exists(String hash);

    /** @throws java.nio.file.NoSuchFileException if the blob is absent */
    InputStream openRead(String hash) throws IOException;

    /** @return true if a blob was removed, false if it was already gone */
    boolean deleteIfExists(String hash) throws IOException;
}
