package com.deepstorage.chunk.blob;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.stream.Stream;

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

    /**
     * Whether an intact blob of {@code length} bytes is stored under {@code hash}: the check
     * {@link #put} makes before deciding to write. Same precondition as {@link #put}, if the
     * answer is to be relied on until a commit.
     */
    boolean holds(String hash, long length) throws IOException;

    /** A blob written to staging but not yet durable or visible under its hash. */
    interface Staged {
        String hash();
    }

    /**
     * Writes {@code len} bytes of {@code buf} to a staging file, without forcing it to disk.
     * Once this returns the caller may reuse {@code buf}: the bytes are in the file (and the page
     * cache), so the slow part, {@link #sync}, can run later on another thread.
     *
     * <p>{@link #put} is {@code stage}, {@link #sync}, {@link #publish}. Splitting them lets an
     * upload overlap one chunk's fsync with receiving the next. Every staged blob must end in
     * either {@link #publish} or {@link #discard}.
     */
    Staged stage(String hash, byte[] buf, int off, int len) throws IOException;

    /** Forces a staged blob's bytes to stable storage. Needs no lock: nothing else sees the file. */
    void sync(Staged staged) throws IOException;

    /**
     * Atomically moves a synced blob into place under its hash, replacing any existing copy
     * (identical content, by construction). Same precondition as {@link #put}.
     */
    void publish(Staged staged) throws IOException;

    /** Removes a staged blob that will not be published. Never throws. */
    void discard(Staged staged);

    boolean exists(String hash);

    /** @throws java.nio.file.NoSuchFileException if the blob is absent */
    InputStream openRead(String hash) throws IOException;

    /**
     * The stored blob's length in bytes. Used to locate a byte offset within an object without
     * reading the chunks before it.
     *
     * @throws java.nio.file.NoSuchFileException if the blob is absent
     */
    long size(String hash) throws IOException;

    /** @return true if a blob was removed, false if it was already gone */
    boolean deleteIfExists(String hash) throws IOException;

    /**
     * Moves the blob out of the store, keeping its bytes for inspection, so that the next
     * {@link #put} of its content writes a fresh copy. Used for a blob whose content no longer
     * matches its hash.
     *
     * <p>Same precondition as {@link #put}: the caller must exclude a concurrent write of the
     * same hash.
     *
     * @return false if the blob was already gone
     */
    boolean quarantine(String hash) throws IOException;

    /**
     * Every stored blob's hash, for the orphan sweep. Weakly consistent: blobs written or deleted
     * during the scan may or may not appear. Only files that are exactly where a blob of their
     * name belongs are reported, so a stray file in the blob tree is never mistaken for a blob.
     *
     * <p>The caller must close the stream.
     */
    Stream<String> hashes() throws IOException;

    /**
     * Removes staging files last modified before {@code cutoff}, left behind by a crash mid-write.
     *
     * <p>A staging file younger than the cutoff may belong to a write in progress. Removing one of
     * those cannot corrupt anything &mdash; its rename would fail and that upload would error &mdash;
     * but it would fail a request for nothing, which is what the cutoff prevents.
     *
     * @return how many staging files were removed
     */
    int deleteStagingOlderThan(Instant cutoff) throws IOException;
}
