package com.deepstorage.chunk.service;

import java.util.concurrent.locks.ReentrantLock;

/**
 * Striped mutual exclusion between writing a chunk's blob and unlinking it.
 *
 * <h2>The race this closes</h2>
 * The metadata store reports a hash as orphaned under its lock, but the blob is unlinked after
 * that lock is released. In between, an upload of identical content can pin the hash and write
 * its blob; the late unlink then removes the blob the upload is about to commit, and the object
 * is unreadable. The orphan list is stale the moment the store's lock is released.
 *
 * <h2>The protocol</h2>
 * <ul>
 *   <li><strong>Write:</strong> pin the hash, <em>then</em> take its stripe and write the blob.</li>
 *   <li><strong>Unlink:</strong> take the hash's stripe, re-check under it that nothing references
 *       the hash (committed or pinned), and only then delete the file.</li>
 * </ul>
 * If the writer's pin lands before the re-check, the re-check sees it and the unlink is skipped.
 * If it lands after, the writer's blob write is still to come and must wait for the stripe, so it
 * happens after the delete and recreates the file. Either way the blob exists when the upload
 * commits. Readers need no stripe: they can only pin a chunk of a committed object, whose
 * reference already keeps the re-check from passing.
 *
 * <p><strong>Lock order:</strong> stripe, then the metadata store's lock (taken inside the
 * re-check). The metadata store never takes a stripe, so the order cannot invert.
 *
 * <p>Striped rather than per-hash so the table is fixed-size and needs no cleanup. Two different
 * hashes sharing a stripe only serialise each other's blob I/O, which costs throughput, never
 * correctness.
 */
final class ChunkLocks {

    static final int DEFAULT_STRIPES = 256;

    private final ReentrantLock[] stripes;

    ChunkLocks() {
        this(DEFAULT_STRIPES);
    }

    ChunkLocks(int stripeCount) {
        if (Integer.bitCount(stripeCount) != 1) {
            throw new IllegalArgumentException("stripe count must be a power of two, got " + stripeCount);
        }
        stripes = new ReentrantLock[stripeCount];
        for (int i = 0; i < stripeCount; i++) {
            stripes[i] = new ReentrantLock();
        }
    }

    /** The lock guarding {@code hash}'s blob. Always the same lock for the same hash. */
    ReentrantLock lockFor(String hash) {
        // Hashes are SHA-256 hex, so hashCode is already well spread; the mix is cheap insurance.
        int h = hash.hashCode();
        return stripes[(h ^ (h >>> 16)) & (stripes.length - 1)];
    }
}
