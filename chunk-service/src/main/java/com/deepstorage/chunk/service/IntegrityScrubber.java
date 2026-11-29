package com.deepstorage.chunk.service;

import com.deepstorage.chunk.blob.BlobStore;
import com.deepstorage.chunk.metadata.MetadataStore;
import com.deepstorage.common.api.ObjectMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Checks that every blob the metadata promises exists and still hashes to its name.
 *
 * <h2>Why, given that reads verify</h2>
 * Reads verify the chunks they touch, so damage is found only when someone asks for the object,
 * which for archival data may be never, or long after a backup has rotated out the last good
 * copy. The scrub finds it on a schedule instead. It is the mirror image of the
 * {@link OrphanSweeper}: the sweep looks for blobs no metadata wants, the scrub for metadata no
 * blob satisfies.
 *
 * <h2>What it does about what it finds</h2>
 * A <strong>corrupt</strong> blob is quarantined through the same re-check the read path uses,
 * so the next upload of its content repairs it. A <strong>missing</strong> blob, a dangling
 * reference (the parent-directory fsync gap can cause one), is only reported: there is nothing to
 * restore it from until replication exists. Either way the report names the affected objects, so
 * an operator knows what to re-upload.
 *
 * <h2>Consistency</h2>
 * The scan pages through committed hashes, so the store's lock is held for one page at a time,
 * never for the whole scan. Each verdict is then re-made under the hash's stripe: a hash deleted
 * mid-scan is not reported missing, and a blob repaired mid-scan is not quarantined.
 *
 * <p>One scrub at a time; a scrub requested while another runs is skipped, not queued.
 */
public final class IntegrityScrubber {

    private static final Logger log = LoggerFactory.getLogger(IntegrityScrubber.class);

    /** Entries kept per list in a {@link ScrubReport}; counts beyond it are still exact. */
    static final int REPORT_LIMIT = 100;
    static final int DEFAULT_PAGE_SIZE = 1000;

    private final ObjectStorageService storage;
    private final BlobStore blobs;
    private final MetadataStore metadata;
    private final Clock clock;
    private final boolean enabled;
    private final long maxBytesPerSecond;
    private final int pageSize;
    private final AtomicBoolean running = new AtomicBoolean();

    public IntegrityScrubber(ObjectStorageService storage, BlobStore blobs, MetadataStore metadata,
                             Clock clock, boolean enabled, long maxBytesPerSecond) {
        this(storage, blobs, metadata, clock, enabled, maxBytesPerSecond, DEFAULT_PAGE_SIZE);
    }

    IntegrityScrubber(ObjectStorageService storage, BlobStore blobs, MetadataStore metadata,
                      Clock clock, boolean enabled, long maxBytesPerSecond, int pageSize) {
        this.storage = storage;
        this.blobs = blobs;
        this.metadata = metadata;
        this.clock = clock;
        this.enabled = enabled;
        this.maxBytesPerSecond = maxBytesPerSecond;
        this.pageSize = pageSize;
    }

    @Scheduled(initialDelayString = "${deepstorage.scrub.initial-delay:1h}",
               fixedDelayString = "${deepstorage.scrub.interval:24h}")
    void scheduledScrub() {
        if (enabled) {
            scrub();
        }
    }

    public ScrubReport scrub() {
        Instant startedAt = clock.instant();
        if (!enabled) {
            return ScrubReport.skipped("the integrity scrub is disabled", startedAt);
        }
        if (!running.compareAndSet(false, true)) {
            return ScrubReport.skipped("another scrub is in progress", startedAt);
        }
        try {
            return run(startedAt);
        } finally {
            running.set(false);
        }
    }

    private ScrubReport run(Instant startedAt) {
        Throttle throttle = new Throttle(maxBytesPerSecond);
        long checked = 0;
        long failures = 0;
        Set<String> missing = new HashSet<>();
        Set<String> corrupt = new HashSet<>();
        List<String> missingSample = new ArrayList<>();
        List<String> corruptSample = new ArrayList<>();

        String after = null;
        while (true) {
            List<String> page = metadata.committedChunksAfter(after, pageSize);
            if (page.isEmpty()) {
                break;
            }
            for (String hash : page) {
                checked++;
                try {
                    switch (check(hash, throttle)) {
                        case MISSING -> record(hash, missing, missingSample);
                        case CORRUPT -> record(hash, corrupt, corruptSample);
                        case INTACT -> { }
                    }
                } catch (InterruptedIOException e) {
                    Thread.currentThread().interrupt();
                    log.warn("Integrity scrub interrupted after {} chunks", checked);
                    return finish(startedAt, checked, throttle.bytes(), missing, missingSample,
                            corrupt, corruptSample, failures);
                } catch (IOException | RuntimeException e) {
                    failures++;
                    log.error("Integrity scrub could not check chunk {}", hash, e);
                }
            }
            after = page.getLast();
        }
        return finish(startedAt, checked, throttle.bytes(), missing, missingSample, corrupt, corruptSample, failures);
    }

    private enum Health { INTACT, MISSING, CORRUPT }

    private Health check(String hash, Throttle throttle) throws IOException {
        MessageDigest digest = newSha256();
        try (InputStream in = blobs.openRead(hash)) {
            byte[] buffer = new byte[64 * 1024];
            int n;
            while ((n = in.read(buffer)) >= 0) {
                digest.update(buffer, 0, n);
                throttle.consumed(n);
            }
        } catch (java.nio.file.NoSuchFileException e) {
            // Absent now; decide under the stripe whether it should be there.
            if (storage.isDanglingReference(hash)) {
                log.error("Chunk {} is committed but its blob is missing", hash);
                return Health.MISSING;
            }
            return Health.INTACT;   // no longer committed: deleted mid-scan, not a fault
        }
        if (HexFormat.of().formatHex(digest.digest()).equals(hash)) {
            return Health.INTACT;
        }
        if (storage.quarantineIfCorrupt(hash)) {
            log.error("Chunk {} failed its hash and was moved to quarantine", hash);
            return Health.CORRUPT;
        }
        return Health.INTACT;   // repaired or removed since it was read
    }

    private static void record(String hash, Set<String> all, List<String> sample) {
        all.add(hash);
        if (sample.size() < REPORT_LIMIT) {
            sample.add(hash);
        }
    }

    private ScrubReport finish(Instant startedAt, long checked, long bytes, Set<String> missing,
                               List<String> missingSample, Set<String> corrupt, List<String> corruptSample,
                               long failures) {
        long affected = 0;
        List<String> affectedSample = new ArrayList<>();
        if (!missing.isEmpty() || !corrupt.isEmpty()) {
            // Only paid for when something is wrong: map the bad chunks back to the objects an
            // operator needs to re-upload.
            String after = null;
            while (true) {
                List<ObjectMetadata> page = metadata.objectsAfter(after, pageSize);
                if (page.isEmpty()) {
                    break;
                }
                for (ObjectMetadata object : page) {
                    if (object.chunkHashes().stream().anyMatch(h -> missing.contains(h) || corrupt.contains(h))) {
                        affected++;
                        if (affectedSample.size() < REPORT_LIMIT) {
                            affectedSample.add(object.key());
                        }
                    }
                }
                after = page.getLast().key();
            }
        }
        long tookMillis = Duration.between(startedAt, clock.instant()).toMillis();
        ScrubReport report = new ScrubReport(ScrubReport.Status.COMPLETED, null, checked, bytes,
                missing.size(), missingSample, corrupt.size(), corruptSample, affected, affectedSample,
                failures, startedAt, tookMillis);
        if (report.healthy() && failures == 0) {
            log.info("Integrity scrub: {} chunks, {} bytes verified, all intact, {} ms", checked, bytes, tookMillis);
        } else {
            log.warn("Integrity scrub: {} chunks checked, {} missing, {} corrupt (quarantined), {} objects affected, "
                    + "{} failures, {} ms", checked, missing.size(), corrupt.size(), affected, failures, tookMillis);
        }
        return report;
    }

    private static MessageDigest newSha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by every Java platform", e);
        }
    }

    /**
     * Holds the read rate under a ceiling by sleeping whenever the bytes read so far are ahead of
     * what the ceiling allows for the time elapsed. Coarse, which is enough: the point is to
     * leave I/O for foreground traffic, not to hit a rate exactly.
     */
    private static final class Throttle {
        private final long bytesPerSecond;
        private final long start = System.nanoTime();
        private long bytes;

        Throttle(long bytesPerSecond) {
            this.bytesPerSecond = bytesPerSecond;
        }

        void consumed(int n) throws InterruptedIOException {
            bytes += n;
            if (bytesPerSecond <= 0) {
                return;
            }
            long dueNanos = (long) (bytes * 1e9 / bytesPerSecond);
            long aheadNanos = dueNanos - (System.nanoTime() - start);
            if (aheadNanos > 1_000_000) {
                try {
                    TimeUnit.NANOSECONDS.sleep(aheadNanos);
                } catch (InterruptedException e) {
                    throw new InterruptedIOException("scrub interrupted");
                }
            }
        }

        long bytes() {
            return bytes;
        }
    }
}
