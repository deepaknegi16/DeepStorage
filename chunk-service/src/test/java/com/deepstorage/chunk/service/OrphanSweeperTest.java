package com.deepstorage.chunk.service;

import com.deepstorage.chunk.blob.BlobStore;
import com.deepstorage.chunk.blob.FileSystemBlobStore;
import com.deepstorage.chunk.chunk.FixedSizeChunker;
import com.deepstorage.chunk.metadata.InMemoryMetadataStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real chunker, blob store and metadata store; the sweep's decisions are what is under test. */
class OrphanSweeperTest {

    private static final int CHUNK = 1024;
    private static final Instant NOW = Instant.parse("2026-11-29T12:00:00Z");
    private static final Duration GRACE = Duration.ofMinutes(15);

    @TempDir
    Path root;

    private InMemoryMetadataStore metadata;
    private FileSystemBlobStore blobs;
    private ObjectStorageService service;
    private OrphanSweeper sweeper;

    @BeforeEach
    void setUp() throws IOException {
        metadata = new InMemoryMetadataStore();
        blobs = new FileSystemBlobStore(root);
        Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
        service = new ObjectStorageService(new FixedSizeChunker(CHUNK), blobs, metadata, clock);
        sweeper = new OrphanSweeper(service, blobs, metadata, clock, true, GRACE);
    }

    private void put(String key, byte[] content) throws IOException {
        service.ingest(key, "application/octet-stream", new ByteArrayInputStream(content));
    }

    private byte[] get(String key) throws IOException {
        try (ObjectReadHandle handle = service.open(key).orElseThrow()) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            handle.writeTo(out);
            return out.toByteArray();
        }
    }

    /** What a crash between writing a blob and committing its object leaves on disk. */
    private String strandBlob(byte[] content) throws Exception {
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
        blobs.put(hash, content, 0, content.length);
        return hash;
    }

    private static byte[] random(int size, int seed) {
        byte[] b = new byte[size];
        new Random(seed).nextBytes(b);
        return b;
    }

    @Test
    @DisplayName("reclaims a blob nothing references and leaves live objects readable")
    void reclaimsStrandedBlob() throws Exception {
        byte[] live = random(3 * CHUNK, 1);
        put("live.bin", live);
        String stranded = strandBlob(random(CHUNK, 2));

        SweepReport report = sweeper.sweep();

        assertEquals(SweepReport.Status.COMPLETED, report.status());
        assertEquals(4, report.blobsScanned());
        assertEquals(1, report.blobsReclaimed());
        assertEquals(3, report.blobsKept());
        assertEquals(0, report.failures());
        assertFalse(blobs.exists(stranded));
        assertArrayEquals(live, get("live.bin"));
    }

    @Test
    @DisplayName("keeps the blobs of a multipart upload's parts, even with no object in the store")
    void keepsMultipartParts() throws Exception {
        MultipartUploadService uploads = new MultipartUploadService(service, metadata,
                Clock.fixed(NOW, ZoneOffset.UTC),
                new com.deepstorage.chunk.config.MultipartProperties(null, null, null));
        var upload = uploads.initiate("big.bin", null);
        uploads.uploadPart("big.bin", upload.uploadId(), 1, new ByteArrayInputStream(random(2 * CHUNK, 1)));
        String stranded = strandBlob(random(CHUNK, 2));

        SweepReport report = sweeper.sweep();

        assertEquals(SweepReport.Status.COMPLETED, report.status(),
                "an upload in progress is metadata; the store does not look missing");
        assertEquals(1, report.blobsReclaimed());
        assertEquals(2, report.blobsKept(), "a part's blobs are committed references");
        assertFalse(blobs.exists(stranded));
    }

    @Test
    @DisplayName("keeps a blob pinned by an upload that has not committed yet")
    void keepsPinnedBlob() throws Exception {
        put("live.bin", random(CHUNK, 1));
        byte[] inFlight = random(CHUNK, 2);
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(inFlight));
        metadata.retain(hash);                          // the upload's pin...
        blobs.put(hash, inFlight, 0, inFlight.length);  // ...and its blob, before its commit

        SweepReport report = sweeper.sweep();

        assertEquals(0, report.blobsReclaimed());
        assertTrue(blobs.exists(hash), "an in-flight upload's blob must survive the sweep");
    }

    @Test
    @DisplayName("a second run finds nothing left to reclaim")
    void sweepIsIdempotent() throws Exception {
        put("live.bin", random(CHUNK, 1));
        strandBlob(random(CHUNK, 2));
        sweeper.sweep();

        SweepReport again = sweeper.sweep();

        assertEquals(0, again.blobsReclaimed());
        assertEquals(1, again.blobsKept());
    }

    @Test
    @DisplayName("removes stale staging files and keeps recent ones")
    void removesStaleStaging() throws Exception {
        put("live.bin", random(CHUNK, 1));
        Path stale = Files.writeString(blobs.tmpDir().resolve("crashed.tmp"), "partial");
        Path fresh = Files.writeString(blobs.tmpDir().resolve("inflight.tmp"), "partial");
        Files.setLastModifiedTime(stale, FileTime.from(NOW.minus(GRACE).minusSeconds(1)));
        Files.setLastModifiedTime(fresh, FileTime.from(NOW.minus(GRACE).plusSeconds(1)));

        assertEquals(1, sweeper.sweep().stagingRemoved());

        assertFalse(Files.exists(stale));
        assertTrue(Files.exists(fresh));
    }

    /**
     * The guard against the sweep's one catastrophic failure: a metadata directory that points
     * somewhere new is opened as an empty store, and every blob would then look unreferenced.
     */
    @Test
    @DisplayName("refuses to run when metadata is empty but blobs exist")
    void refusesWithEmptyMetadata() throws Exception {
        String blob = strandBlob(random(CHUNK, 2));

        SweepReport report = sweeper.sweep();

        assertEquals(SweepReport.Status.SKIPPED, report.status());
        assertTrue(report.reason().contains("metadata holds no objects"), report.reason());
        assertTrue(blobs.exists(blob), "nothing may be deleted on a refused sweep");
    }

    @Test
    @DisplayName("an empty store with no blobs is simply nothing to do")
    void emptyStoreCompletes() {
        SweepReport report = sweeper.sweep();

        assertEquals(SweepReport.Status.COMPLETED, report.status());
        assertEquals(0, report.blobsScanned());
    }

    @Test
    @DisplayName("a disabled sweeper deletes nothing")
    void disabledSweeperSkips() throws Exception {
        put("live.bin", random(CHUNK, 1));
        String blob = strandBlob(random(CHUNK, 2));
        OrphanSweeper disabled = new OrphanSweeper(service, blobs, metadata,
                Clock.fixed(NOW, ZoneOffset.UTC), false, GRACE);

        assertEquals(SweepReport.Status.SKIPPED, disabled.sweep().status());
        assertTrue(blobs.exists(blob));
    }

    @Test
    @DisplayName("a sweep requested while one is running is skipped, not run alongside")
    void oneSweepAtATime() throws Exception {
        put("live.bin", random(CHUNK, 1));
        CountDownLatch scanning = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        BlobStore slowListing = new DelegatingBlobStore(blobs) {
            private int calls;

            @Override
            public synchronized Stream<String> hashes() throws IOException {
                // With objects in the store the empty-metadata guard does not list, so the first
                // call is the scan itself.
                if (++calls == 1) {
                    scanning.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return super.hashes();
            }
        };
        OrphanSweeper slow = new OrphanSweeper(service, slowListing, metadata,
                Clock.fixed(NOW, ZoneOffset.UTC), true, GRACE);
        AtomicReference<SweepReport> first = new AtomicReference<>();
        Thread running = Thread.ofPlatform().start(() -> first.set(slow.sweep()));
        assertTrue(scanning.await(5, TimeUnit.SECONDS));

        SweepReport second = slow.sweep();

        release.countDown();
        running.join(5000);
        assertEquals(SweepReport.Status.SKIPPED, second.status());
        assertEquals("another sweep is in progress", second.reason());
        assertEquals(SweepReport.Status.COMPLETED, first.get().status());
    }

    private static class DelegatingBlobStore implements BlobStore {
        private final BlobStore delegate;

        DelegatingBlobStore(BlobStore delegate) {
            this.delegate = delegate;
        }

        @Override public boolean put(String hash, byte[] buf, int off, int len) throws IOException {
            return delegate.put(hash, buf, off, len);
        }
        @Override public boolean exists(String hash) { return delegate.exists(hash); }
        @Override public InputStream openRead(String hash) throws IOException { return delegate.openRead(hash); }
        @Override public boolean deleteIfExists(String hash) throws IOException { return delegate.deleteIfExists(hash); }
        @Override public Stream<String> hashes() throws IOException { return delegate.hashes(); }
        @Override public long size(String hash) throws IOException { return delegate.size(hash); }
        @Override public boolean quarantine(String hash) throws IOException { return delegate.quarantine(hash); }
        @Override public boolean holds(String hash, long length) throws IOException { return delegate.holds(hash, length); }
        @Override public Staged stage(String hash, byte[] buf, int off, int len) throws IOException {
            return delegate.stage(hash, buf, off, len);
        }
        @Override public void sync(Staged staged) throws IOException { delegate.sync(staged); }
        @Override public void publish(Staged staged) throws IOException { delegate.publish(staged); }
        @Override public void discard(Staged staged) { delegate.discard(staged); }
        @Override public int deleteStagingOlderThan(Instant cutoff) throws IOException {
            return delegate.deleteStagingOlderThan(cutoff);
        }
    }
}
