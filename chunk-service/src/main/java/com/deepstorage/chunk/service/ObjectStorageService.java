package com.deepstorage.chunk.service;

import com.deepstorage.chunk.blob.BlobStore;
import com.deepstorage.chunk.chunk.Chunker;
import com.deepstorage.chunk.metadata.MetadataStore;
import com.deepstorage.common.api.ObjectMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Ties chunking, blob storage, and the metadata KV into the object operations.
 *
 * <p>The ordering here is the point of the class. Every mutating path follows the same shape:
 * pin chunks first, do blob I/O second, commit metadata third, and unlink orphaned blobs last,
 * outside the metadata lock. See {@link MetadataStore} for why that order and not another.
 *
 * <p>Blob writes and unlinks of the same hash are serialised by {@link ChunkLocks}, and an unlink
 * re-checks the hash is still unreferenced first, because the orphan list it acts on is stale by
 * the time the metadata lock is released.
 */
@Service
public class ObjectStorageService {

    private static final Logger log = LoggerFactory.getLogger(ObjectStorageService.class);

    public static final String DEFAULT_CONTENT_TYPE = "application/octet-stream";

    private final Chunker chunker;
    private final BlobStore blobs;
    private final MetadataStore metadata;
    private final Clock clock;
    private final ChunkLocks chunkLocks = new ChunkLocks();

    /**
     * Runs the slow half of each blob write (fsync, then rename into place) off the upload thread.
     * Virtual threads, because the work is blocking file I/O and the concurrency is bounded per
     * upload by {@link #MAX_SYNCS_IN_FLIGHT}, not by a pool size that would have to be tuned.
     */
    private final ExecutorService blobSyncs = Executors.newVirtualThreadPerTaskExecutor();

    /**
     * Per upload, how many blobs may be staged but not yet synced and published. Bounds open
     * files and staging disk use; each in-flight blob holds no heap, only a staging file.
     */
    static final int MAX_SYNCS_IN_FLIGHT = 4;

    public ObjectStorageService(Chunker chunker, BlobStore blobs, MetadataStore metadata, Clock clock) {
        this.chunker = chunker;
        this.blobs = blobs;
        this.metadata = metadata;
        this.clock = clock;
    }

    /**
     * Chunks {@code in}, stores the chunks, and commits the object's metadata.
     *
     * <p>Overwrites the key if it already exists; chunks the two versions share are kept and the
     * rest are unlinked.
     *
     * <p>On any failure every chunk pinned so far is released and the blobs that become
     * unreferenced are unlinked, so a failed upload leaves the store exactly as it was. The pins
     * are what make that safe: until they are dropped, no concurrent operation can reclaim a blob
     * this upload wrote.
     */
    public ObjectMetadata ingest(String key, String contentType, InputStream in) throws IOException {
        return ingest(key, contentType, in, null, null, WriteCondition.NONE);
    }

    /**
     * As {@link #ingest(String, String, InputStream)}, refusing the upload unless its bytes have
     * the digests the client declared. The check is made once every blob is written and before the
     * commit, so a mismatch unwinds like any other failed upload and the key is untouched.
     *
     * @param expectedSha256 hex, or null for no check
     * @param expectedMd5    hex, or null for no check
     * @param condition      what must hold of the key. Decided in the commit, atomically with it;
     *                       also tried before the body is read, so an upload that is already
     *                       refused does not send all of it first
     * @throws DigestMismatchException     if either digest differs
     * @throws PreconditionFailedException if {@code condition} does not hold
     */
    public ObjectMetadata ingest(String key, String contentType, InputStream in, String expectedSha256,
                                 String expectedMd5, WriteCondition condition) throws IOException {
        if (!condition.isNone()) {
            condition.check(metadata.get(key));
        }
        return storeThenCommit(key, in, (size, sha256, md5, chunkHashes) -> {
            DigestMismatchException.check(expectedSha256, sha256, expectedMd5, md5);
            ObjectMetadata stored = new ObjectMetadata(
                    key,
                    size,
                    sha256,
                    contentType == null || contentType.isBlank() ? DEFAULT_CONTENT_TYPE : contentType,
                    Instant.now(clock),
                    chunkHashes,
                    0,
                    md5);
            return new Committed<>(stored, metadata.commit(stored, condition::check));
        });
    }

    /**
     * Turns the chunks a stream was stored as into durable metadata. Called once all of the
     * stream's blobs are durable, with one pin held per occurrence in {@code chunkHashes}.
     */
    @FunctionalInterface
    interface Committer<T> {
        /**
         * Commits, converting the pins into committed references, and returns what the caller
         * reports. If it throws, it must have changed nothing: the pins are then released.
         *
         * @param sha256 hex SHA-256 of the whole stream
         * @param md5    hex MD5 of the whole stream
         */
        Committed<T> commit(long size, String sha256, String md5, List<String> chunkHashes);
    }

    /** @param orphans hashes the commit orphaned, which are unlinked before returning */
    record Committed<T>(T result, List<String> orphans) {
    }

    /**
     * The write path every upload shares, whole objects and multipart parts alike: chunks
     * {@code in}, pins and stores each chunk, waits until every blob is durable, then hands over to
     * {@code committer}.
     *
     * <p>On any failure every chunk pinned so far is released and the blobs that become
     * unreferenced are unlinked, so a failed upload leaves the store exactly as it was. The pins
     * are what make that safe: until they are dropped, no concurrent operation can reclaim a blob
     * this upload wrote.
     *
     * @param label names the upload in logs
     */
    <T> T storeThenCommit(String label, InputStream in, Committer<T> committer) throws IOException {
        // Both digests are locals. A shared MessageDigest field would be mutated by every
        // concurrent upload at once and produce hashes belonging to no object in particular.
        MessageDigest objectDigest = newSha256();
        MessageDigest objectMd5 = newMd5();
        MessageDigest chunkDigest = newSha256();
        HexFormat hex = HexFormat.of();

        List<String> retained = new ArrayList<>();
        BlobWrites writes = new BlobWrites();
        boolean committed = false;
        try {
            long size = chunker.chunk(in, (buf, off, len) -> {
                objectDigest.update(buf, off, len);
                objectMd5.update(buf, off, len);
                // digest() resets the instance, so the next chunk starts clean.
                chunkDigest.update(buf, off, len);
                String hash = hex.formatHex(chunkDigest.digest());

                metadata.retain(hash);      // pin before the blob exists, never after
                retained.add(hash);
                writes.write(hash, buf, off, len);
            });
            // Every blob durable and in place before the commit, so a 201 never outlives its data.
            writes.awaitAll();

            Committed<T> result = committer.commit(size, hex.formatHex(objectDigest.digest()),
                    hex.formatHex(objectMd5.digest()), List.copyOf(retained));
            committed = true;
            unlinkOrphans(result.orphans());
            log.debug("Stored {} ({} bytes, {} chunks, {} new blobs)", label, size, retained.size(), writes.written);
            return result.result();
        } finally {
            if (!committed) {
                // Let in-flight publishes land first, so none can rename a blob into place after
                // the unwind has decided it is reclaimable.
                writes.awaitQuietly();
                unwind(label, retained);
            }
        }
    }

    /**
     * One upload's blob writes, pipelined. Each new chunk is written to staging on the upload
     * thread, a page-cache copy after which the chunker may reuse its buffer, and then synced
     * and published on a virtual thread while the next chunk is received and hashed.
     *
     * <p>The protocol from {@link ChunkLocks} is unchanged, just split across threads: the "already
     * stored?" check is made under the hash's stripe after the pin, and the rename into place is
     * made under it too. The fsync, the slow part, is made outside it, which also shortens how
     * long a stripe is held compared with writing under it.
     *
     * <p>Not thread-safe: used only from the uploading thread, apart from the tasks it submits.
     */
    private final class BlobWrites {

        /** Hashes this upload has already stored or queued; a repeat needs nothing more. */
        private final Set<String> handled = new java.util.HashSet<>();
        private final Semaphore slots = new Semaphore(MAX_SYNCS_IN_FLIGHT);
        private final List<Future<?>> pending = new ArrayList<>();
        private int written;

        void write(String hash, byte[] buf, int off, int len) throws IOException {
            if (!handled.add(hash)) {
                return;   // an earlier occurrence in this upload is storing it; awaitAll covers it
            }
            ReentrantLock lock = chunkLocks.lockFor(hash);
            lock.lock();
            try {
                // Under the stripe, so "already stored" cannot be invalidated by an unlink
                // before this upload commits; see BlobStore#put.
                if (blobs.holds(hash, len)) {
                    return;
                }
            } finally {
                lock.unlock();
            }
            // The slot before the staging file, so at most MAX_SYNCS_IN_FLIGHT staging files exist
            // per upload, not one more waiting for a slot.
            try {
                slots.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new java.io.InterruptedIOException("interrupted waiting to sync blob " + hash);
            }
            BlobStore.Staged staged;
            try {
                staged = blobs.stage(hash, buf, off, len);
            } catch (IOException | RuntimeException e) {
                slots.release();
                throw e;
            }
            written++;
            pending.add(blobSyncs.submit(() -> {
                try {
                    blobs.sync(staged);
                    ReentrantLock stripe = chunkLocks.lockFor(hash);
                    stripe.lock();
                    try {
                        blobs.publish(staged);
                    } finally {
                        stripe.unlock();
                    }
                    return null;
                } finally {
                    blobs.discard(staged);   // a no-op once published
                    slots.release();
                }
            }));
        }

        /** Waits for every publish; rethrows the first failure after all have finished. */
        void awaitAll() throws IOException {
            IOException first = null;
            for (Future<?> f : pending) {
                try {
                    f.get();
                } catch (ExecutionException e) {
                    if (first == null) {
                        first = e.getCause() instanceof IOException io ? io
                                : new IOException("writing a blob failed", e.getCause());
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new java.io.InterruptedIOException("interrupted waiting for blob writes");
                }
            }
            pending.clear();
            if (first != null) {
                throw first;
            }
        }

        void awaitQuietly() {
            try {
                awaitAll();
            } catch (IOException e) {
                log.debug("A blob write of an aborted upload also failed", e);
            }
        }
    }

    /**
     * Opens {@code key} for reading, pinning its chunks for the lifetime of the handle.
     *
     * @return empty if the key does not exist
     */
    public Optional<ObjectReadHandle> open(String key) {
        return metadata.getAndRetain(key).map(PinnedRead::new);
    }

    /** Metadata only, for HEAD. Pins nothing, because no blob is opened. */
    public Optional<ObjectMetadata> head(String key) {
        return metadata.get(key);
    }

    public MetadataStore.ListPage list(String prefix, int limit) {
        return metadata.list(prefix, limit);
    }

    public MetadataStore.ListPage list(String prefix, String startAfter, String delimiter, int limit) {
        return metadata.list(prefix, startAfter, delimiter, limit);
    }

    /** @return false if the key did not exist */
    public boolean delete(String key) {
        Optional<MetadataStore.DeleteResult> result = metadata.delete(key);
        result.ifPresent(deleted -> {
            unlinkOrphans(deleted.orphans());
            log.debug("Deleted {} ({} blobs reclaimed)", key, deleted.orphans().size());
        });
        return result.isPresent();
    }

    /**
     * Releases the pins taken by a failed upload and unlinks whatever that orphans.
     *
     * <p>Swallows its own failures deliberately: this runs from a {@code finally} while an
     * exception is already propagating, and letting a second one escape would replace the
     * original cause with a less useful one.
     */
    private void unwind(String key, List<String> retained) {
        try {
            unlinkOrphans(metadata.release(retained));
        } catch (RuntimeException e) {
            log.error("Failed to unwind the aborted upload of {}; {} chunks may be leaked",
                    key, retained.size(), e);
        }
    }

    /**
     * Unlinks blobs that no longer have a reference.
     *
     * <p>{@code orphans} was true when the metadata store returned it and may not be now: another
     * upload of the same content can have pinned a hash since, and written its blob. So each hash
     * is re-checked under its stripe, which that upload's blob write also takes, and kept if
     * anything references it.
     *
     * <p>A failure here leaks disk space but corrupts nothing: the metadata store has already
     * forgotten the chunk, so no object can reach it. Worth logging, not worth failing an
     * otherwise successful request over.
     */
    void unlinkOrphans(List<String> orphans) {
        for (String hash : orphans) {
            try {
                if (!reclaimIfUnreferenced(hash)) {
                    log.debug("Kept blob {}: re-referenced after it was orphaned", hash);
                }
            } catch (IOException | RuntimeException e) {
                log.error("Failed to unlink orphaned blob {}; the space is leaked", hash, e);
            }
        }
    }

    /**
     * Unlinks {@code hash}'s blob if, checked under its stripe, nothing references it.
     *
     * <p>The only way a blob is ever deleted. Every caller &mdash; the unlink after a mutation and
     * the orphan sweep alike &mdash; goes through here, so the protocol in {@link ChunkLocks} holds
     * for all of them.
     *
     * @return true if the blob was unreferenced (and is now gone, if it existed); false if it is
     *         referenced and was kept
     */
    public boolean reclaimIfUnreferenced(String hash) throws IOException {
        ReentrantLock lock = chunkLocks.lockFor(hash);
        lock.lock();
        try {
            if (metadata.isReferenced(hash)) {
                return false;
            }
            blobs.deleteIfExists(hash);
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Whether {@code hash} is a dangling reference: committed, yet its blob is absent.
     *
     * <p>Checked under the hash's stripe, which every unlink and write also takes. Unlocked, a
     * blob could look missing because an unlink of a no-longer-committed hash, or the delete half
     * of a sweep that a new upload is about to undo, was in progress. Under the stripe neither can
     * be, so "committed and absent" is a real fault: the metadata promises a blob the disk lacks.
     */
    public boolean isDanglingReference(String hash) {
        ReentrantLock lock = chunkLocks.lockFor(hash);
        lock.lock();
        try {
            return metadata.isCommitted(hash) && !blobs.exists(hash);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Moves {@code hash}'s blob to quarantine if, re-read in full under its stripe, its content
     * does not match its hash.
     *
     * <p>The re-check matters twice over. A put of the same content may have repaired the blob
     * since the reader saw bad bytes, and the stripe keeps a put from landing mid-check. And the
     * reader's verdict could in principle be wrong; moving a good blob would make every object
     * referencing it unreadable, so the decision is made again from the file itself.
     *
     * <p>Quarantine rather than delete: the bytes are evidence of what went wrong, and either way
     * the hash is now absent, so the next upload of that content writes it afresh.
     *
     * @return true if the blob was corrupt and has been moved
     */
    public boolean quarantineIfCorrupt(String hash) throws IOException {
        ReentrantLock lock = chunkLocks.lockFor(hash);
        lock.lock();
        try {
            MessageDigest digest = newSha256();
            try (InputStream in = blobs.openRead(hash)) {
                copyAtMost(in, OutputStream.nullOutputStream(), Long.MAX_VALUE, digest);
            } catch (java.nio.file.NoSuchFileException e) {
                return false;
            }
            if (HexFormat.of().formatHex(digest.digest()).equals(hash)) {
                return false;
            }
            return blobs.quarantine(hash);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Copies until {@code limit} bytes or end of stream, whichever is first, feeding
     * {@code digest} with every byte copied when it is not null.
     */
    private static long copyAtMost(InputStream in, OutputStream out, long limit, MessageDigest digest)
            throws IOException {
        byte[] buffer = new byte[64 * 1024];
        long copied = 0;
        while (copied < limit) {
            int n = in.read(buffer, 0, (int) Math.min(buffer.length, limit - copied));
            if (n < 0) {
                break;
            }
            out.write(buffer, 0, n);
            if (digest != null) {
                digest.update(buffer, 0, n);
            }
            copied += n;
        }
        return copied;
    }

    /** For the S3 ETag only: S3 clients check a single upload's ETag against its MD5. */
    private static MessageDigest newMd5() {
        try {
            return MessageDigest.getInstance("MD5");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 is required by every Java platform", e);
        }
    }

    private static MessageDigest newSha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by every Java platform", e);
        }
    }

    /** A read whose chunks stay pinned until it is closed. */
    private final class PinnedRead implements ObjectReadHandle {

        private final ObjectMetadata metadataSnapshot;
        private boolean closed;

        private PinnedRead(ObjectMetadata metadataSnapshot) {
            this.metadataSnapshot = metadataSnapshot;
        }

        @Override
        public ObjectMetadata metadata() {
            return metadataSnapshot;
        }

        @Override
        public void writeRange(OutputStream out, long offset, long length) throws IOException {
            long size = metadataSnapshot.size();
            if (offset < 0 || length < 0 || offset > size - length) {
                throw new IllegalArgumentException("range " + offset + "+" + length
                        + " is outside an object of " + size + " bytes");
            }
            // Chunk lengths are read from the blobs rather than assumed equal, so this does not
            // depend on how the object was chunked.
            long chunkStart = 0;
            long remaining = length;
            for (String hash : metadataSnapshot.chunkHashes()) {
                if (remaining == 0) {
                    return;
                }
                if (offset > chunkStart) {
                    long chunkLength = blobs.size(hash);
                    if (offset >= chunkStart + chunkLength) {
                        chunkStart += chunkLength;   // wholly before the range: never opened
                        continue;
                    }
                }
                long skip = Math.max(0, offset - chunkStart);
                // Only a chunk read from its first byte can be verified as it streams; one the
                // range enters partway is sent unverified rather than read in full (see
                // writeRange's contract).
                MessageDigest digest = skip == 0 ? newSha256() : null;
                try (InputStream chunk = blobs.openRead(hash)) {
                    chunk.skipNBytes(skip);   // a seek for file-backed streams
                    long copied = copyAtMost(chunk, out, remaining, digest);
                    remaining -= copied;
                    chunkStart += skip + copied;
                    // Read to its end: either the copy stopped short of the limit, or the range
                    // ended exactly where the chunk does.
                    if (digest != null && chunk.read() < 0) {
                        verify(hash, digest);
                    }
                }
            }
            if (remaining != 0) {
                throw new java.io.EOFException(metadataSnapshot.key() + " ended " + remaining
                        + " bytes short of its recorded size; a blob is shorter than it should be");
            }
        }

        private void verify(String hash, MessageDigest digest) throws CorruptChunkException {
            String actual = HexFormat.of().formatHex(digest.digest());
            if (actual.equals(hash)) {
                return;
            }
            log.error("Chunk {} of {} is corrupt on disk: its bytes hash to {}", hash, metadataSnapshot.key(), actual);
            try {
                if (quarantineIfCorrupt(hash)) {
                    log.error("Moved corrupt blob {} to quarantine; objects referencing it are unreadable "
                            + "until its content is uploaded again", hash);
                }
            } catch (IOException | RuntimeException e) {
                log.error("Failed to quarantine corrupt blob {}", hash, e);
            }
            throw new CorruptChunkException(metadataSnapshot.key(), hash, actual);
        }

        @Override
        public void close() {
            if (closed) {
                return;   // idempotent: a double release would corrupt the reference counts
            }
            closed = true;
            try {
                unlinkOrphans(metadata.release(metadataSnapshot.chunkHashes()));
            } catch (RuntimeException e) {
                log.error("Failed to release the read pins for {}", metadataSnapshot.key(), e);
            }
        }
    }
}
