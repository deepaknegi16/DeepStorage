package com.deepstorage.chunk.service;

import com.deepstorage.chunk.blob.BlobStore;
import com.deepstorage.chunk.metadata.MetadataStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

/**
 * Reclaims blobs that nothing references, and staging files left behind by a crash.
 *
 * <h2>Where orphans come from</h2>
 * Reclamation is synchronous on delete and overwrite, so in normal operation nothing is left to
 * sweep. Orphans are what that path misses: a crash between writing a blob and committing its
 * object, or an unlink that failed and was logged. Before pins moved to memory a crash also
 * stranded reference counts; now it strands only files, which is what makes them findable here.
 *
 * <h2>Why it is safe against concurrent uploads</h2>
 * Every candidate goes through {@link ObjectStorageService#reclaimIfUnreferenced}, the same
 * re-check under the hash's stripe that every other unlink uses. An upload of the same content
 * either pinned the hash before the re-check, so the blob is kept, or will write its blob under
 * the stripe after the delete, recreating it. See {@link ChunkLocks}.
 *
 * <h2>Why it can refuse to run</h2>
 * The sweep trusts the metadata store's answer absolutely, so a store that is wrong rather than
 * merely stale would make it delete live data. Two cases are refused outright:
 * <ul>
 *   <li><strong>The in-memory engine.</strong> Its metadata does not survive a restart, so every
 *       blob from a previous run would look unreferenced. The sweeper is built disabled.</li>
 *   <li><strong>Empty metadata with blobs on disk</strong> (no objects and no multipart uploads
 *       in progress). Far more likely a mistyped metadata
 *       directory, which RocksDB would silently create empty, than a store whose every object was
 *       deleted while every unlink failed. Refused with a warning; such blobs need removing by
 *       hand.</li>
 * </ul>
 *
 * <p>One sweep at a time: a sweep requested while another runs is skipped, not queued.
 */
public final class OrphanSweeper {

    private static final Logger log = LoggerFactory.getLogger(OrphanSweeper.class);

    private final ObjectStorageService storage;
    private final BlobStore blobs;
    private final MetadataStore metadata;
    private final Clock clock;
    private final boolean enabled;
    private final Duration stagingGrace;
    private final AtomicBoolean running = new AtomicBoolean();

    public OrphanSweeper(ObjectStorageService storage, BlobStore blobs, MetadataStore metadata,
                         Clock clock, boolean enabled, Duration stagingGrace) {
        this.storage = storage;
        this.blobs = blobs;
        this.metadata = metadata;
        this.clock = clock;
        this.enabled = enabled;
        this.stagingGrace = stagingGrace;
    }

    @Scheduled(initialDelayString = "${deepstorage.sweep.initial-delay:5m}",
               fixedDelayString = "${deepstorage.sweep.interval:1h}")
    void scheduledSweep() {
        if (enabled) {
            sweep();
        }
    }

    public SweepReport sweep() {
        Instant startedAt = clock.instant();
        if (!enabled) {
            return SweepReport.skipped("the orphan sweep is disabled", startedAt);
        }
        if (!running.compareAndSet(false, true)) {
            return SweepReport.skipped("another sweep is in progress", startedAt);
        }
        try {
            return run(startedAt);
        } catch (IOException | RuntimeException e) {
            log.error("Orphan sweep aborted", e);
            throw e instanceof RuntimeException re ? re : new java.io.UncheckedIOException((IOException) e);
        } finally {
            running.set(false);
        }
    }

    private SweepReport run(Instant startedAt) throws IOException {
        if (metadataLooksMissing()) {
            String reason = "metadata holds no objects but blobs exist on disk; refusing to sweep "
                    + "(is deepstorage.metadata.directory pointing at the right place?)";
            log.warn("Orphan sweep skipped: {}", reason);
            return SweepReport.skipped(reason, startedAt);
        }

        long scanned = 0;
        long reclaimed = 0;
        long kept = 0;
        long failures = 0;
        try (Stream<String> hashes = blobs.hashes()) {
            for (String hash : (Iterable<String>) hashes::iterator) {
                scanned++;
                try {
                    // The unlocked check only saves taking the stripe for the common case of a
                    // live blob; the decision that matters is re-made under the stripe.
                    if (metadata.isReferenced(hash) || !storage.reclaimIfUnreferenced(hash)) {
                        kept++;
                    } else {
                        reclaimed++;
                    }
                } catch (IOException | RuntimeException e) {
                    failures++;
                    log.error("Orphan sweep could not process blob {}", hash, e);
                }
            }
        }
        int stagingRemoved = blobs.deleteStagingOlderThan(startedAt.minus(stagingGrace));

        long tookMillis = Duration.between(startedAt, clock.instant()).toMillis();
        SweepReport report = new SweepReport(SweepReport.Status.COMPLETED, null, scanned, reclaimed,
                kept, failures, stagingRemoved, startedAt, tookMillis);
        if (reclaimed > 0 || stagingRemoved > 0 || failures > 0) {
            log.info("Orphan sweep: {} blobs scanned, {} reclaimed, {} staging files removed, {} failures, {} ms",
                    scanned, reclaimed, stagingRemoved, failures, tookMillis);
        } else {
            log.debug("Orphan sweep: {} blobs scanned, nothing to reclaim, {} ms", scanned, tookMillis);
        }
        return report;
    }

    private boolean metadataLooksMissing() throws IOException {
        if (!metadata.list("", 1).objects().isEmpty() || !metadata.uploadsAfter(null, 1).isEmpty()) {
            return false;
        }
        try (Stream<String> hashes = blobs.hashes()) {
            return hashes.findAny().isPresent();
        }
    }
}
