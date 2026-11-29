package com.deepstorage.chunk.service;

import com.deepstorage.chunk.blob.FileSystemBlobStore;
import com.deepstorage.chunk.chunk.FixedSizeChunker;
import com.deepstorage.chunk.metadata.InMemoryMetadataStore;
import com.deepstorage.common.api.ObjectMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real chunker, blob store and metadata store; damage is made by editing files on disk. */
class IntegrityScrubberTest {

    private static final int CHUNK = 1024;
    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-11-29T12:00:00Z"), ZoneOffset.UTC);

    @TempDir
    Path root;

    private InMemoryMetadataStore metadata;
    private FileSystemBlobStore blobs;
    private ObjectStorageService service;

    @BeforeEach
    void setUp() throws IOException {
        metadata = new InMemoryMetadataStore();
        blobs = new FileSystemBlobStore(root);
        service = new ObjectStorageService(new FixedSizeChunker(CHUNK), blobs, metadata, CLOCK);
    }

    private IntegrityScrubber scrubber(int pageSize) {
        return new IntegrityScrubber(service, blobs, metadata, CLOCK, true, 0, pageSize);
    }

    private ObjectMetadata put(String key, byte[] content) throws IOException {
        return service.ingest(key, "application/octet-stream", new ByteArrayInputStream(content));
    }

    private byte[] get(String key) throws IOException {
        try (ObjectReadHandle handle = service.open(key).orElseThrow()) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            handle.writeTo(out);
            return out.toByteArray();
        }
    }

    private static byte[] random(int size, int seed) {
        byte[] b = new byte[size];
        new Random(seed).nextBytes(b);
        return b;
    }

    @Test
    @DisplayName("a healthy store verifies every distinct committed chunk once")
    void healthyStore() throws IOException {
        byte[] content = random(3 * CHUNK + 5, 1);
        put("a.bin", content);
        put("b.bin", content);   // shares every chunk

        ScrubReport report = scrubber(1000).scrub();

        assertEquals(ScrubReport.Status.COMPLETED, report.status());
        assertTrue(report.healthy());
        assertEquals(4, report.chunksChecked(), "shared chunks are checked once, not once per object");
        assertEquals(content.length, report.bytesVerified());
        assertEquals(0, report.affectedObjectCount());
    }

    /** A dangling reference: metadata promises a blob the disk lacks. Reported, not repairable. */
    @Test
    @DisplayName("a missing blob is reported with every object that references it")
    void missingBlobIsReported() throws IOException {
        byte[] content = random(2 * CHUNK, 1);
        ObjectMetadata a = put("a.bin", content);
        put("b.bin", content);
        put("unrelated.bin", random(CHUNK, 2));
        String lost = a.chunkHashes().get(1);
        Files.delete(blobs.pathFor(lost));

        ScrubReport report = scrubber(1000).scrub();

        assertEquals(1, report.missingCount());
        assertEquals(List.of(lost), report.missing());
        assertEquals(0, report.corruptCount());
        assertEquals(2, report.affectedObjectCount());
        assertEquals(List.of("a.bin", "b.bin"), report.affectedObjects());
    }

    @Test
    @DisplayName("a corrupt blob is quarantined and reported; re-uploading repairs it")
    void corruptBlobIsQuarantinedAndRepairable() throws IOException {
        byte[] content = random(2 * CHUNK, 1);
        ObjectMetadata a = put("a.bin", content);
        String bad = a.chunkHashes().getFirst();
        byte[] bytes = Files.readAllBytes(blobs.pathFor(bad));
        bytes[3] ^= 0x01;
        Files.write(blobs.pathFor(bad), bytes);

        ScrubReport report = scrubber(1000).scrub();

        assertEquals(1, report.corruptCount());
        assertEquals(List.of(bad), report.corrupt());
        assertEquals(List.of("a.bin"), report.affectedObjects());
        assertFalse(blobs.exists(bad), "found by the scrub, before anyone read the object");

        put("again.bin", content);

        assertTrue(scrubber(1000).scrub().healthy());
        assertArrayEquals(content, get("a.bin"));
    }

    @Test
    @DisplayName("a hash pinned by an upload but not yet committed is not expected to exist")
    void pinnedOnlyHashIsNotChecked() throws IOException {
        put("a.bin", random(CHUNK, 1));
        metadata.retain("e".repeat(64));   // pinned; its blob has not been written yet

        ScrubReport report = scrubber(1000).scrub();

        assertTrue(report.healthy());
        assertEquals(1, report.chunksChecked());
    }

    @Test
    @DisplayName("paging visits every chunk once, and affected objects are found across pages")
    void pagesThroughEverything() throws IOException {
        for (int i = 0; i < 7; i++) {
            put("obj-" + i, random(CHUNK, 10 + i));
        }
        ObjectMetadata last = metadata.get("obj-6").orElseThrow();
        Files.delete(blobs.pathFor(last.chunkHashes().getFirst()));

        ScrubReport report = scrubber(2).scrub();

        assertEquals(7, report.chunksChecked());
        assertEquals(1, report.missingCount());
        assertEquals(List.of("obj-6"), report.affectedObjects());
    }

    @Test
    @DisplayName("a disabled scrubber does nothing")
    void disabled() throws IOException {
        put("a.bin", random(CHUNK, 1));

        ScrubReport report = new IntegrityScrubber(service, blobs, metadata, CLOCK, false, 0).scrub();

        assertEquals(ScrubReport.Status.SKIPPED, report.status());
        assertEquals(0, report.chunksChecked());
    }

    /** A lower bound only: the throttle guarantees a minimum duration, never a maximum. */
    @Test
    @DisplayName("the read-rate ceiling slows the scrub down")
    void throttled() throws IOException {
        put("a.bin", random(64 * CHUNK, 1));   // 64 KiB
        IntegrityScrubber slow = new IntegrityScrubber(service, blobs, metadata, CLOCK, true, 128 * 1024, 1000);

        long start = System.nanoTime();
        slow.scrub();
        long millis = (System.nanoTime() - start) / 1_000_000;

        assertTrue(millis >= 400, "64 KiB at 128 KiB/s should take about 500 ms, took " + millis);
    }
}
