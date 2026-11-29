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
     * <p>Idempotent. Because a blob is addressed by the hash of its content, a blob already stored
     * under {@code hash} with the expected length holds these bytes, and implementations should
     * skip the write: rewriting means a full fsync per chunk, which made re-uploading duplicate
     * content cost as much as uploading new content. A blob of the <em>wrong</em> length is
     * damaged and must be rewritten, so the store still repairs a truncated blob the next time
     * its content is uploaded.
     *
     * <p><strong>Precondition:</strong> the caller must exclude a concurrent
     * {@link #deleteIfExists} of the same hash for the duration of the call. Otherwise the blob
     * could be unlinked between the existence check and the caller's commit. In chunk-service
     * that is the hash's {@code ChunkLocks} stripe.
     *
     * @return true if the blob was written, false if an intact one was already stored
     */
    boolean put(String hash, byte[] buf, int off, int len) throws IOException;

    boolean exists(String hash);

    /** @throws java.nio.file.NoSuchFileException if the blob is absent */
    InputStream openRead(String hash) throws IOException;

    /** @return true if a blob was removed, false if it was already gone */
    boolean deleteIfExists(String hash) throws IOException;
}
