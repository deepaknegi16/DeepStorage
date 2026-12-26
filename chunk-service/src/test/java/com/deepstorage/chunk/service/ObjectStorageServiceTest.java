package com.deepstorage.chunk.service;

import com.deepstorage.chunk.blob.BlobStore;
import com.deepstorage.chunk.blob.FileSystemBlobStore;
import com.deepstorage.chunk.chunk.FixedSizeChunker;
import com.deepstorage.chunk.metadata.InMemoryMetadataStore;
import com.deepstorage.chunk.metadata.MetadataStore;
import com.deepstorage.common.api.ObjectMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises the real chunker, blob store, and metadata store together, because the behaviour
 * worth testing here is the <em>ordering</em> between them, which stubs would hide.
 */
class ObjectStorageServiceTest {

    private static final int CHUNK = 1024;
    private static final Instant NOW = Instant.parse("2026-09-28T10:15:30Z");
    /** SHA-256 of zero bytes. */
    private static final String EMPTY_SHA256 =
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    @TempDir
    Path root;

    private InMemoryMetadataStore metadata;
    private FileSystemBlobStore blobs;
    private ObjectStorageService service;

    @BeforeEach
    void setUp() throws IOException {
        metadata = new InMemoryMetadataStore();
        blobs = new FileSystemBlobStore(root);
        service = new ObjectStorageService(new FixedSizeChunker(CHUNK), blobs, metadata,
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private ObjectMetadata put(String key, byte[] content) throws IOException {
        return service.ingest(key, "application/octet-stream", new ByteArrayInputStream(content));
    }

    private byte[] get(String key) throws IOException {
        return get(service, key);
    }

    private static byte[] get(ObjectStorageService from, String key) throws IOException {
        try (ObjectReadHandle handle = from.open(key).orElseThrow()) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            handle.writeTo(out);
            return out.toByteArray();
        }
    }

    private long blobCount() throws IOException {
        try (Stream<Path> files = Files.walk(blobs.blobsDir())) {
            return files.filter(Files::isRegularFile).count();
        }
    }

    private static byte[] random(int size) {
        byte[] b = new byte[size];
        new Random(size).nextBytes(b);
        return b;
    }

    private static String sha256Hex(byte[] content) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
    }

    @Test
    @DisplayName("a multi-chunk object round-trips byte for byte")
    void roundTripsMultipleChunks() throws Exception {
        byte[] content = random(3 * CHUNK + 7);

        ObjectMetadata stored = put("docs/report.bin", content);

        assertEquals(4, stored.chunkHashes().size());
        assertEquals(content.length, stored.size());
        assertEquals(sha256Hex(content), stored.etag(), "the ETag is the digest of the whole object");
        assertEquals(NOW, stored.createdAt());
        assertArrayEquals(content, get("docs/report.bin"));
    }

    @Test
    @DisplayName("an object smaller than one chunk is a single chunk")
    void singleChunkObject() throws IOException {
        byte[] content = "small".getBytes(StandardCharsets.UTF_8);

        assertEquals(1, put("small.txt", content).chunkHashes().size());
        assertArrayEquals(content, get("small.txt"));
    }

    @Test
    @DisplayName("an empty object stores no chunks, pins nothing, and reads back empty")
    void emptyObject() throws IOException {
        ObjectMetadata stored = put("empty.txt", new byte[0]);

        assertEquals(0, stored.size());
        assertEquals(List.of(), stored.chunkHashes());
        assertEquals(EMPTY_SHA256, stored.etag());
        assertEquals(0, blobCount(), "an empty object must not create a blob");
        assertEquals(Map.of(), metadata.refCounts());
        assertEquals(0, get("empty.txt").length);
    }

    @Test
    @DisplayName("a content type is defaulted rather than stored blank")
    void defaultsContentType() throws IOException {
        for (String given : List.of("", "   ")) {
            ObjectMetadata stored = service.ingest("k", given, new ByteArrayInputStream(new byte[1]));
            assertEquals(ObjectStorageService.DEFAULT_CONTENT_TYPE, stored.contentType());
        }
        ObjectMetadata nullType = service.ingest("k", null, new ByteArrayInputStream(new byte[1]));
        assertEquals(ObjectStorageService.DEFAULT_CONTENT_TYPE, nullType.contentType());

        assertEquals("text/csv", service.ingest("k", "text/csv", new ByteArrayInputStream(new byte[1]))
                .contentType());
    }

    @Test
    @DisplayName("identical content under two keys shares one set of blobs")
    void dedupesIdenticalContentAcrossKeys() throws IOException {
        byte[] content = random(2 * CHUNK);

        ObjectMetadata first = put("a.bin", content);
        long afterFirst = blobCount();

        Path firstBlob = blobs.pathFor(first.chunkHashes().getFirst());
        Object identity = Files.readAttributes(firstBlob, java.nio.file.attribute.BasicFileAttributes.class).fileKey();
        ObjectMetadata second = put("b.bin", content);

        assertEquals(2, afterFirst);
        assertEquals(afterFirst, blobCount(), "the second upload should add no blobs");
        assertEquals(identity,
                Files.readAttributes(firstBlob, java.nio.file.attribute.BasicFileAttributes.class).fileKey(),
                "the second upload should not rewrite a blob it shares");
        assertEquals(first.chunkHashes(), second.chunkHashes());
        assertEquals(2, metadata.refCount(first.chunkHashes().getFirst()));
        assertArrayEquals(content, get("a.bin"));
        assertArrayEquals(content, get("b.bin"));
    }

    @Test
    @DisplayName("a run of identical chunks inside one object stores one blob")
    void dedupesRepeatedChunksWithinOneObject() throws IOException {
        ObjectMetadata stored = put("zeros.bin", new byte[3 * CHUNK]);

        assertEquals(3, stored.chunkHashes().size());
        assertEquals(1, stored.chunkHashes().stream().distinct().count());
        assertEquals(1, blobCount());
        assertEquals(3, metadata.refCount(stored.chunkHashes().getFirst()));
        assertArrayEquals(new byte[3 * CHUNK], get("zeros.bin"));
    }

    /**
     * The service-level guard for the refcount ordering: if the previous chunk list were released
     * before the new one was retained, the shared blobs would be gone from disk by now and the
     * other key would read back short or fail.
     */
    @Test
    @DisplayName("overwriting keeps blobs the new version still shares with the old one")
    void overwriteKeepsSharedBlobs() throws IOException {
        byte[] original = random(3 * CHUNK);
        byte[] edited = original.clone();
        edited[2 * CHUNK] = (byte) ~original[2 * CHUNK];   // same first two chunks, third differs

        put("shared.bin", original);          // second key keeps the original chunks referenced
        ObjectMetadata before = put("report.bin", original);
        ObjectMetadata after = put("report.bin", edited);

        assertEquals(before.chunkHashes().subList(0, 2), after.chunkHashes().subList(0, 2));
        assertArrayEquals(edited, get("report.bin"));
        assertArrayEquals(original, get("shared.bin"));
        for (String hash : before.chunkHashes()) {
            assertTrue(blobs.exists(hash), "blob still referenced by shared.bin was unlinked: " + hash);
        }
    }

    @Test
    @DisplayName("overwriting with disjoint content reclaims the old blobs")
    void overwriteWithDisjointContentReclaims() throws IOException {
        put("report.bin", random(2 * CHUNK));
        assertEquals(2, blobCount());

        put("report.bin", random(CHUNK));

        assertEquals(1, blobCount());
    }

    @Test
    @DisplayName("delete reclaims every blob once the last reference goes")
    void deleteReclaimsBlobs() throws IOException {
        byte[] content = random(2 * CHUNK);
        put("a.bin", content);
        put("b.bin", content);

        assertTrue(service.delete("a.bin"));
        assertEquals(2, blobCount(), "b.bin still references these chunks");
        assertArrayEquals(content, get("b.bin"));

        assertTrue(service.delete("b.bin"));
        assertEquals(0, blobCount());
        assertEquals(Map.of(), metadata.refCounts());
    }

    @Test
    @DisplayName("deleting a missing key reports false")
    void deleteOfMissingKey() {
        assertFalse(service.delete("nope.bin"));
    }

    @Test
    @DisplayName("head returns metadata without opening a blob")
    void headReturnsMetadata() throws IOException {
        put("report.bin", random(CHUNK));

        assertEquals(CHUNK, service.head("report.bin").orElseThrow().size());
        assertEquals(Optional.empty(), service.head("nope.bin"));
    }

    @Test
    @DisplayName("opening a missing key is empty rather than an exception")
    void openMissingKey() {
        assertEquals(Optional.empty(), service.open("nope.bin"));
    }

    /**
     * The pin is what stops a download from failing partway through a response whose
     * Content-Length has already been sent.
     */
    @Test
    @DisplayName("an open read survives a concurrent delete, and frees the blobs on close")
    void openReadSurvivesConcurrentDelete() throws IOException {
        byte[] content = random(2 * CHUNK);
        put("report.bin", content);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ObjectReadHandle handle = service.open("report.bin").orElseThrow()) {
            assertTrue(service.delete("report.bin"));
            assertEquals(2, blobCount(), "the reader's pin must keep the blobs alive");

            handle.writeTo(out);
        }

        assertArrayEquals(content, out.toByteArray());
        assertEquals(0, blobCount(), "closing the last reference reclaims the blobs");
        assertEquals(Map.of(), metadata.refCounts());
    }

    @Test
    @DisplayName("closing a handle twice does not double-release")
    void closeIsIdempotent() throws IOException {
        byte[] content = random(CHUNK);
        put("report.bin", content);

        ObjectReadHandle handle = service.open("report.bin").orElseThrow();
        handle.close();
        handle.close();

        assertEquals(1, metadata.refCount(metadata.get("report.bin").orElseThrow().chunkHashes().getFirst()),
                "only the committed reference should remain");
    }

    /**
     * Retain-first is what makes this recoverable: the chunks written before the failure were
     * pinned, so releasing those pins is enough to identify and reclaim exactly them.
     */
    @Test
    @DisplayName("an upload that fails mid-stream leaves no metadata, no blobs, and no pins")
    void failedUploadLeavesNothingBehind() throws IOException {
        put("existing.bin", random(CHUNK));
        long baseline = blobCount();

        assertThrows(IOException.class, () -> service.ingest("broken.bin", "application/octet-stream",
                new FailingInputStream(random(5 * CHUNK), 3 * CHUNK)));

        assertEquals(Optional.empty(), service.head("broken.bin"));
        assertEquals(baseline, blobCount(), "partial chunks must be reclaimed");
        assertEquals(1, metadata.refCounts().size(), "only existing.bin's chunk should remain pinned");
        assertArrayEquals(get("existing.bin"), get("existing.bin"));
    }

    @Test
    @DisplayName("a failed overwrite leaves the previous version intact")
    void failedOverwriteLeavesPreviousVersionIntact() throws IOException {
        byte[] original = random(2 * CHUNK);
        put("report.bin", original);

        assertThrows(IOException.class, () -> service.ingest("report.bin", "application/octet-stream",
                new FailingInputStream(random(5 * CHUNK), 3 * CHUNK)));

        assertArrayEquals(original, get("report.bin"));
        assertEquals(2, blobCount());
    }

    @Test
    @DisplayName("a failed upload of content that duplicates a live object keeps that object readable")
    void failedUploadSharingChunksWithALiveObject() throws IOException {
        byte[] content = random(4 * CHUNK);
        put("live.bin", content);

        // The failing upload re-retains live.bin's chunks, then unwinds; the unwind must drop
        // only its own references.
        assertThrows(IOException.class, () -> service.ingest("broken.bin", "application/octet-stream",
                new FailingInputStream(content, 3 * CHUNK)));

        assertArrayEquals(content, get("live.bin"));
        assertEquals(4, blobCount());
    }

    private byte[] getRange(String key, long offset, long length) throws IOException {
        try (ObjectReadHandle handle = service.open(key).orElseThrow()) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            handle.writeRange(out, offset, length);
            return out.toByteArray();
        }
    }

    /**
     * Every range whose ends fall on, just before, or just after a chunk boundary, against the
     * same slice of the original bytes. Off-by-one errors in range reads live at exactly these
     * offsets.
     */
    @Test
    @DisplayName("a range matches the same slice of the original, at every chunk boundary")
    void rangesMatchTheOriginalAcrossBoundaries() throws IOException {
        byte[] content = random(3 * CHUNK + 7);
        put("report.bin", content);
        java.util.TreeSet<Integer> points = new java.util.TreeSet<>();
        for (int boundary = 0; boundary <= content.length; boundary += CHUNK) {
            for (int d = -1; d <= 1; d++) {
                int p = boundary + d;
                if (p >= 0 && p <= content.length) {
                    points.add(p);
                }
            }
        }
        points.add(content.length);
        points.add(content.length - 1);

        for (int start : points) {
            for (int end : points.tailSet(start, true)) {
                assertArrayEquals(java.util.Arrays.copyOfRange(content, start, end),
                        getRange("report.bin", start, end - start),
                        "bytes [" + start + ", " + end + ")");
            }
        }
    }

    /** A repeated chunk is one blob read several times; the offset arithmetic must not care. */
    @Test
    @DisplayName("ranges work across repeats of the same chunk")
    void rangesAcrossRepeatedChunks() throws IOException {
        byte[] content = new byte[3 * CHUNK];
        java.util.Arrays.fill(content, (byte) 7);
        content[2 * CHUNK + 5] = 9;   // so the last chunk differs and a wrong offset shows
        put("mostly-sevens.bin", content);

        assertArrayEquals(java.util.Arrays.copyOfRange(content, CHUNK - 3, 2 * CHUNK + 10),
                getRange("mostly-sevens.bin", CHUNK - 3, CHUNK + 13));
    }

    @Test
    @DisplayName("a range outside the object is rejected before any byte is written")
    void rangeOutsideObjectRejected() throws IOException {
        put("small.bin", random(10));
        try (ObjectReadHandle handle = service.open("small.bin").orElseThrow()) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            assertThrows(IllegalArgumentException.class, () -> handle.writeRange(out, 5, 6));
            assertThrows(IllegalArgumentException.class, () -> handle.writeRange(out, -1, 2));
            assertThrows(IllegalArgumentException.class, () -> handle.writeRange(out, 0, -1));
            assertEquals(0, out.size());
        }
    }

    /**
     * The same service over a content-defined chunker, whose chunks vary in length. Range reads
     * locate offsets by blob length rather than {@code offset / chunkSize}; this is where that
     * design is actually exercised.
     */
    @Nested
    @DisplayName("with content-defined chunking")
    class ContentDefined {

        private ObjectStorageService cdc;

        @BeforeEach
        void useContentDefinedChunker() {
            cdc = new ObjectStorageService(new com.deepstorage.chunk.chunk.ContentDefinedChunker(256, 1024, 4096),
                    blobs, metadata, Clock.fixed(NOW, ZoneOffset.UTC));
        }

        private ObjectMetadata store(String key, byte[] content) throws IOException {
            return cdc.ingest(key, "application/octet-stream", new ByteArrayInputStream(content));
        }

        private byte[] range(String key, long offset, long length) throws IOException {
            try (ObjectReadHandle handle = cdc.open(key).orElseThrow()) {
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                handle.writeRange(out, offset, length);
                return out.toByteArray();
            }
        }

        @Test
        @DisplayName("variable-length chunks round-trip byte for byte")
        void roundTrips() throws IOException {
            byte[] content = random(64 * 1024 + 3);
            ObjectMetadata stored = store("report.bin", content);

            assertTrue(stored.chunkHashes().size() > 10, "expected many chunks, got " + stored.chunkHashes().size());
            assertArrayEquals(content, get(cdc, "report.bin"));
        }

        @Test
        @DisplayName("a range matches the original at every variable chunk boundary")
        void rangesAtEveryVariableBoundary() throws IOException {
            byte[] content = random(24 * 1024 + 5);
            ObjectMetadata stored = store("report.bin", content);
            java.util.TreeSet<Integer> points = new java.util.TreeSet<>(List.of(0, content.length));
            int boundary = 0;
            for (String hash : stored.chunkHashes()) {
                boundary += (int) blobs.size(hash);
                for (int d = -1; d <= 1; d++) {
                    int p = boundary + d;
                    if (p >= 0 && p <= content.length) {
                        points.add(p);
                    }
                }
            }
            assertEquals(content.length, boundary, "blob lengths must sum to the object size");

            for (int start : points) {
                for (int end : points.tailSet(start, true)) {
                    assertArrayEquals(java.util.Arrays.copyOfRange(content, start, end),
                            range("report.bin", start, end - start), "bytes [" + start + ", " + end + ")");
                }
            }
        }

        /** The dedup win in stored blobs, not just chunk hashes. */
        @Test
        @DisplayName("an edited copy stores only the few chunks around the edit")
        void editedCopyStoresOnlyLocalChunks() throws IOException {
            byte[] original = random(64 * 1024);
            ObjectMetadata first = store("v1.bin", original);
            long before = blobCount();
            byte[] edited = new byte[original.length + 1];
            System.arraycopy(original, 0, edited, 0, 500);
            edited[500] = 1;
            System.arraycopy(original, 500, edited, 501, original.length - 500);

            store("v2.bin", edited);

            long added = blobCount() - before;
            assertTrue(added <= 3, "a 1-byte insert added " + added + " blobs to an object of "
                    + first.chunkHashes().size() + " chunks");
            assertArrayEquals(edited, get(cdc, "v2.bin"));
            assertArrayEquals(original, get(cdc, "v1.bin"));
        }
    }

    /** Flips one byte in place, so the blob keeps its length and only a content check sees it. */
    private void corrupt(String hash, int position) throws IOException {
        Path blob = blobs.pathFor(hash);
        byte[] bytes = Files.readAllBytes(blob);
        bytes[position] ^= 0x01;
        Files.write(blob, bytes);
    }

    private long quarantined() throws IOException {
        if (!Files.isDirectory(blobs.quarantineDir())) {
            return 0;
        }
        try (Stream<Path> files = Files.list(blobs.quarantineDir())) {
            return files.count();
        }
    }

    /**
     * Bit rot the write path cannot see: same length, different bytes. The read must fail rather
     * than hand corrupt bytes over as a complete object, and the blob must be moved aside so the
     * next upload of that content can repair it — a length check alone would keep it forever.
     */
    @Test
    @DisplayName("a corrupt chunk fails the read, is quarantined, and is repaired by re-uploading its content")
    void corruptChunkIsDetectedQuarantinedAndRepaired() throws Exception {
        byte[] content = random(3 * CHUNK);
        ObjectMetadata stored = put("report.bin", content);
        String bad = stored.chunkHashes().get(1);
        corrupt(bad, 100);

        CorruptChunkException thrown = assertThrows(CorruptChunkException.class, () -> get("report.bin"));
        assertEquals(bad, thrown.hash());
        assertFalse(blobs.exists(bad), "the corrupt blob must be moved out of the store");
        assertEquals(1, quarantined(), "and kept for inspection");

        put("copy.bin", content);   // the same content, uploaded again by anyone

        assertArrayEquals(content, get("report.bin"), "the re-upload must have repaired the original object");
    }

    @Test
    @DisplayName("a truncated chunk is caught on read, not just at the next upload")
    void truncatedChunkFailsTheRead() throws Exception {
        ObjectMetadata stored = put("report.bin", random(2 * CHUNK));
        String hash = stored.chunkHashes().getFirst();
        Files.write(blobs.pathFor(hash), new byte[CHUNK / 2]);

        assertThrows(CorruptChunkException.class, () -> get("report.bin"));
    }

    @Test
    @DisplayName("a range that covers a corrupt chunk whole is verified and fails")
    void rangeCoveringACorruptChunkFails() throws Exception {
        ObjectMetadata stored = put("report.bin", random(3 * CHUNK));
        corrupt(stored.chunkHashes().get(1), 7);

        assertThrows(CorruptChunkException.class, () -> getRange("report.bin", CHUNK, CHUNK));
    }

    /**
     * The documented limit: verifying a chunk the range enters partway would mean reading all of
     * it, so those bytes are sent unchecked. This test pins that trade-off, so changing it is a
     * decision rather than an accident.
     */
    @Test
    @DisplayName("a range inside part of a corrupt chunk is served unverified")
    void partialChunkIsNotVerified() throws Exception {
        byte[] content = random(3 * CHUNK);
        ObjectMetadata stored = put("report.bin", content);
        corrupt(stored.chunkHashes().get(1), 100);

        byte[] slice = getRange("report.bin", CHUNK + 50, 100);

        assertEquals((byte) (content[CHUNK + 100] ^ 0x01), slice[50], "the flipped byte is sent as stored");
        assertTrue(blobs.exists(stored.chunkHashes().get(1)), "nothing was detected, so nothing moved");
    }

    /**
     * The scrub's missing-blob verdict. Only "committed and absent" is a fault: a blob that is
     * absent because its object was deleted mid-scan is exactly what should happen.
     */
    @Test
    @DisplayName("a dangling reference is a committed hash with no blob, and nothing else")
    void danglingReference() throws Exception {
        ObjectMetadata stored = put("report.bin", random(CHUNK));
        String hash = stored.chunkHashes().getFirst();
        assertFalse(service.isDanglingReference(hash), "committed and present");

        Files.delete(blobs.pathFor(hash));
        assertTrue(service.isDanglingReference(hash), "committed and absent");

        service.delete("report.bin");
        assertFalse(service.isDanglingReference(hash), "absent because nothing commits it any more");
    }

    @Test
    @DisplayName("quarantine re-checks the file and leaves an intact blob alone")
    void quarantineLeavesIntactBlob() throws Exception {
        ObjectMetadata stored = put("report.bin", random(CHUNK));
        String hash = stored.chunkHashes().getFirst();

        assertFalse(service.quarantineIfCorrupt(hash));
        assertTrue(blobs.exists(hash));
        assertEquals(0, quarantined());
    }

    /**
     * An unlink acts on an orphan list that was true when the metadata store produced it and may
     * be stale by the time the blob is removed: the store's lock is released in between, and an
     * upload of identical content can pin the hash and write its blob in that gap. Each test here
     * forces one interleaving with gates rather than timing, so it fails every time if the
     * protocol is broken.
     */
    @Nested
    @DisplayName("unlink race")
    class UnlinkRace {

        private static final long WAIT_SECONDS = 5;

        private GatedMetadataStore gatedMetadata;
        private GatedBlobStore gatedBlobs;
        private ObjectStorageService raced;

        @BeforeEach
        void setUpGates() {
            gatedMetadata = new GatedMetadataStore(metadata);
            gatedBlobs = new GatedBlobStore(blobs);
            raced = new ObjectStorageService(new FixedSizeChunker(CHUNK), gatedBlobs, gatedMetadata,
                    Clock.fixed(NOW, ZoneOffset.UTC));
        }

        /**
         * The upload's pin lands before the unlink's re-check: the delete has its orphan list in
         * hand, then a whole upload of the same content completes, then the delete resumes.
         */
        @Test
        @DisplayName("a chunk re-referenced after it was orphaned is not unlinked")
        void reReferencedChunkSurvivesALateUnlink() throws Exception {
            byte[] content = random(CHUNK);
            raced.ingest("old.bin", "application/octet-stream", new ByteArrayInputStream(content));

            gatedMetadata.pauseAfterNextDelete();
            Thread deleter = background(() -> raced.delete("old.bin"));
            assertTrue(gatedMetadata.paused.await(WAIT_SECONDS, TimeUnit.SECONDS),
                    "the delete should be holding its orphan list");

            raced.ingest("new.bin", "application/octet-stream", new ByteArrayInputStream(content));

            gatedMetadata.resume.countDown();
            join(deleter);
            assertArrayEquals(content, get(raced, "new.bin"),
                    "the late unlink must re-check and keep a blob that is referenced again");
            assertEquals(1, blobCount());
        }

        /**
         * The upload's pin lands after the unlink's re-check: the unlink has decided and is about
         * to delete, so the upload's blob write must wait for it and recreate the file afterwards.
         */
        @Test
        @DisplayName("a blob write waits for an in-progress unlink of the same hash")
        void blobWriteWaitsForAnUnlinkThatAlreadyDecided() throws Exception {
            byte[] content = random(CHUNK);
            raced.ingest("old.bin", "application/octet-stream", new ByteArrayInputStream(content));
            String hash = metadata.get("old.bin").orElseThrow().chunkHashes().getFirst();

            gatedBlobs.pauseNextDelete();
            Thread deleter = background(() -> raced.delete("old.bin"));
            assertTrue(gatedBlobs.deletePaused.await(WAIT_SECONDS, TimeUnit.SECONDS),
                    "the unlink should have passed its re-check");

            gatedBlobs.watchWrites();
            Thread uploader = background(() ->
                    raced.ingest("new.bin", "application/octet-stream", new ByteArrayInputStream(content)));
            awaitPinned(hash);
            assertFalse(gatedBlobs.writeEntered.await(300, TimeUnit.MILLISECONDS),
                    "the blob write must not run while an unlink of the same hash is in progress");

            gatedBlobs.resumeDelete.countDown();
            join(deleter);
            join(uploader);
            assertArrayEquals(content, get(raced, "new.bin"),
                    "the write after the unlink must have recreated the blob");
        }

        /**
         * The sweep unlinks through the same stripe and re-check, so the same interleaving must be
         * safe when the unlink is the sweep's: an upload of the swept content waits, then
         * recreates the blob.
         */
        @Test
        @DisplayName("a sweep's unlink is excluded from a concurrent write of the same blob")
        void sweepUnlinkWaitsForNoOneAndBlocksTheWrite() throws Exception {
            byte[] content = random(CHUNK);
            raced.ingest("anchor.bin", "application/octet-stream", new ByteArrayInputStream(random(CHUNK + 1)));
            String hash = sha256Hex(content);
            blobs.put(hash, content, 0, content.length);   // a blob a crashed upload left behind

            OrphanSweeper sweeper = new OrphanSweeper(raced, gatedBlobs, metadata,
                    Clock.fixed(NOW, ZoneOffset.UTC), true, java.time.Duration.ofMinutes(15));
            gatedBlobs.pauseNextDelete();
            AtomicReference<SweepReport> report = new AtomicReference<>();
            Thread sweeping = background(() -> report.set(sweeper.sweep()));
            assertTrue(gatedBlobs.deletePaused.await(WAIT_SECONDS, TimeUnit.SECONDS),
                    "the sweep should have passed its re-check for the orphan");

            gatedBlobs.watchWrites();
            Thread uploader = background(() ->
                    raced.ingest("new.bin", "application/octet-stream", new ByteArrayInputStream(content)));
            awaitPinned(hash);
            assertFalse(gatedBlobs.writeEntered.await(300, TimeUnit.MILLISECONDS),
                    "the blob write must wait for the sweep's unlink");

            gatedBlobs.resumeDelete.countDown();
            join(sweeping);
            join(uploader);
            assertEquals(1, report.get().blobsReclaimed());
            assertArrayEquals(content, get(raced, "new.bin"), "the upload must have recreated the swept blob");
        }

        // --- the pipelined write path -------------------------------------------------------

        /** The guarantee the pipeline must not weaken: a 201 never outlives the data it reports. */
        @Test
        @DisplayName("the commit waits until every blob of the upload is synced and published")
        void commitWaitsForDurableBlobs() throws Exception {
            byte[] content = random(3 * CHUNK);
            gatedBlobs.syncGate = new CountDownLatch(1);
            AtomicReference<ObjectMetadata> stored = new AtomicReference<>();

            Thread uploader = background(() -> stored.set(
                    raced.ingest("report.bin", "application/octet-stream", new ByteArrayInputStream(content))));
            awaitStages(3);
            Thread.sleep(200);

            assertTrue(uploader.isAlive(), "ingest must not return while a blob is unsynced");
            assertEquals(Optional.empty(), metadata.get("report.bin"), "nor may the object be committed");
            assertEquals(0, blobCount(), "nor may an unsynced blob be visible under its hash");

            gatedBlobs.syncGate.countDown();
            join(uploader);
            assertArrayEquals(content, get(raced, "report.bin"));
        }

        @Test
        @DisplayName("a failed fsync fails the upload and leaves no metadata, blobs or staging files")
        void failedSyncFailsTheUpload() throws Exception {
            byte[] content = random(4 * CHUNK);
            gatedBlobs.failSyncOf = sha256Hex(java.util.Arrays.copyOfRange(content, 2 * CHUNK, 3 * CHUNK));

            IOException thrown = assertThrows(IOException.class, () ->
                    raced.ingest("report.bin", "application/octet-stream", new ByteArrayInputStream(content)));

            assertTrue(thrown.getMessage().contains("simulated fsync failure"), thrown.getMessage());
            assertEquals(Optional.empty(), metadata.get("report.bin"));
            assertEquals(0, blobCount(), "blobs the upload did publish must be reclaimed by its unwind");
            assertEquals(Map.of(), metadata.refCounts());
            try (Stream<Path> staged = Files.list(blobs.tmpDir())) {
                assertEquals(0, staged.count(), "no staging file may be left behind");
            }
        }

        /** An aborted upload must not let a late rename land after its unwind reclaimed the hash. */
        @Test
        @DisplayName("an aborted upload waits for its in-flight blobs before unwinding")
        void abortWaitsForInFlightBlobs() throws Exception {
            gatedBlobs.syncGate = new CountDownLatch(1);
            AtomicReference<Throwable> outcome = new AtomicReference<>();
            Thread uploader = Thread.ofPlatform().start(() -> {
                try {
                    raced.ingest("broken.bin", "application/octet-stream",
                            new FailingInputStream(random(5 * CHUNK), 3 * CHUNK));
                } catch (Throwable e) {
                    outcome.set(e);
                }
            });
            awaitStages(3);
            Thread.sleep(200);
            assertTrue(uploader.isAlive(), "the unwind must wait for the staged blobs");

            gatedBlobs.syncGate.countDown();
            assertTrue(uploader.join(java.time.Duration.ofSeconds(WAIT_SECONDS)));
            assertTrue(outcome.get() instanceof IOException, "the upload's own failure propagates: " + outcome.get());
            assertEquals(0, blobCount(), "every published blob of the aborted upload is reclaimed");
            assertEquals(Map.of(), metadata.refCounts());
        }

        @Test
        @DisplayName("a chunk repeated within one upload is staged once")
        void repeatedChunkStagedOnce() throws Exception {
            raced.ingest("zeros.bin", "application/octet-stream", new ByteArrayInputStream(new byte[6 * CHUNK]));

            assertEquals(1, gatedBlobs.stages.get(), "six occurrences of one chunk need one write");
            assertEquals(1, blobCount());
        }

        @Test
        @DisplayName("each upload has at most MAX_SYNCS_IN_FLIGHT blobs awaiting sync")
        void inFlightSyncsAreBounded() throws Exception {
            gatedBlobs.syncGate = new CountDownLatch(1);
            Thread uploader = background(() ->
                    raced.ingest("big.bin", "application/octet-stream", new ByteArrayInputStream(random(12 * CHUNK))));
            awaitStages(ObjectStorageService.MAX_SYNCS_IN_FLIGHT);
            Thread.sleep(200);

            assertEquals(ObjectStorageService.MAX_SYNCS_IN_FLIGHT, gatedBlobs.stages.get(),
                    "with every slot taken the upload must stop staging");

            gatedBlobs.syncGate.countDown();
            join(uploader);
            assertEquals(12, gatedBlobs.stages.get());
            assertTrue(gatedBlobs.maxSyncsInFlight.get() <= ObjectStorageService.MAX_SYNCS_IN_FLIGHT);
        }

        private void awaitStages(int n) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
            while (gatedBlobs.stages.get() < n) {
                assertTrue(System.nanoTime() < deadline, "only " + gatedBlobs.stages.get() + " blobs staged");
                Thread.sleep(5);
            }
        }

        private final AtomicReference<Throwable> failure = new AtomicReference<>();

        private Thread background(ThrowingRunnable task) {
            return Thread.ofPlatform().start(() -> {
                try {
                    task.run();
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                }
            });
        }

        private void join(Thread thread) throws InterruptedException {
            assertTrue(thread.join(java.time.Duration.ofSeconds(WAIT_SECONDS)), "a worker hung");
            assertNull(failure.get(), () -> "a worker failed: " + failure.get());
        }

        private void awaitPinned(String hash) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
            while (metadata.refCount(hash) == 0) {
                assertTrue(System.nanoTime() < deadline, "the upload never pinned its chunk");
                Thread.sleep(5);
            }
        }
    }

    @Test
    @DisplayName("an upload records the MD5 of its bytes, which the S3 API reports as its ETag")
    void recordsMd5() throws Exception {
        byte[] content = random(3 * CHUNK + 5);

        ObjectMetadata stored = put("md5.bin", content);

        String md5 = HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(content));
        assertEquals(md5, stored.md5());
        assertEquals(md5, service.head("md5.bin").orElseThrow().md5());
        assertEquals("\"" + md5 + "\"", stored.toSummary().s3Etag());
    }

    @Test
    @DisplayName("declared digests that match are accepted")
    void matchingDigestsAccepted() throws Exception {
        byte[] content = random(2 * CHUNK);
        String md5 = HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(content));

        service.ingest("ok.bin", null, new ByteArrayInputStream(content), sha256Hex(content).toUpperCase(), md5, WriteCondition.NONE);

        assertArrayEquals(content, get("ok.bin"));
    }

    @Test
    @DisplayName("a declared digest that does not match refuses the upload and leaves nothing behind")
    void mismatchedDigestUnwinds() throws Exception {
        byte[] old = random(CHUNK + 1);
        put("k.bin", old);
        long blobsBefore = blobCount();
        byte[] content = random(3 * CHUNK);

        DigestMismatchException sha = assertThrows(DigestMismatchException.class, () ->
                service.ingest("k.bin", null, new ByteArrayInputStream(content), "0".repeat(64), null, WriteCondition.NONE));
        DigestMismatchException md5 = assertThrows(DigestMismatchException.class, () ->
                service.ingest("k.bin", null, new ByteArrayInputStream(content), null, "0".repeat(32), WriteCondition.NONE));

        assertEquals("sha256", sha.algorithm());
        assertEquals("md5", md5.algorithm());
        assertArrayEquals(old, get("k.bin"), "the previous version is untouched");
        assertEquals(blobsBefore, blobCount(), "the refused upload's blobs are reclaimed");
    }

    private static final WriteCondition CREATE_ONLY = new WriteCondition(null, "*");

    private ObjectMetadata putIf(String key, InputStream content, WriteCondition condition) throws IOException {
        return service.ingest(key, null, content, null, null, condition);
    }

    @Test
    @DisplayName("create-only stores a new key, and refuses an existing one without reading the body")
    void createOnly() throws Exception {
        byte[] first = random(CHUNK + 1);
        putIf("k", new ByteArrayInputStream(first), CREATE_ONLY);

        assertTrue(assertThrows(PreconditionFailedException.class, () -> putIf("k", new InputStream() {
            @Override
            public int read() {
                throw new AssertionError("the body was read");
            }
        }, CREATE_ONLY)).objectExists());

        assertArrayEquals(first, get("k"));
    }

    @Test
    @DisplayName("create-only is decided at the commit: a key created while the body streamed is not overwritten")
    void createOnlyRace() throws Exception {
        byte[] winner = random(CHUNK + 1);
        byte[] late = random(3 * CHUNK + 7);
        InputStream slow = new java.io.FilterInputStream(new ByteArrayInputStream(late)) {
            private boolean raced;

            @Override
            public int read(byte[] buf, int off, int len) throws IOException {
                if (!raced) {
                    raced = true;
                    service.ingest("k", null, new ByteArrayInputStream(winner));
                }
                return super.read(buf, off, len);
            }
        };

        assertThrows(PreconditionFailedException.class, () -> putIf("k", slow, CREATE_ONLY));

        assertArrayEquals(winner, get("k"));
        assertEquals(2, blobCount(), "the loser's blobs are reclaimed");
    }

    @Test
    @DisplayName("If-Match replaces only the version it names, by either ETag, and needs an object to exist")
    void ifMatch() throws Exception {
        assertFalse(assertThrows(PreconditionFailedException.class, () ->
                putIf("k", new ByteArrayInputStream(random(5)), new WriteCondition("*", null))).objectExists());

        ObjectMetadata v1 = put("k", random(10));
        ObjectMetadata v2 = putIf("k", new ByteArrayInputStream(random(11)), new WriteCondition(v1.toSummary().s3Etag(), null));
        assertThrows(PreconditionFailedException.class, () ->
                putIf("k", new ByteArrayInputStream(random(12)), new WriteCondition(v1.toSummary().s3Etag(), null)));
        ObjectMetadata v3 = putIf("k", new ByteArrayInputStream(random(13)), new WriteCondition(v2.toSummary().etagHeader(), null));
        putIf("k", new ByteArrayInputStream(random(14)), new WriteCondition(v3.md5(), null));

        assertEquals(14, get("k").length);
        assertThrows(IllegalArgumentException.class, () -> new WriteCondition(null, "\"abc\""));
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    /** Delegates everything; can hold a delete just after it returns its orphans. */
    private static final class GatedMetadataStore implements MetadataStore {
        private final MetadataStore delegate;
        private volatile boolean pauseNextDelete;
        final CountDownLatch paused = new CountDownLatch(1);
        final CountDownLatch resume = new CountDownLatch(1);

        GatedMetadataStore(MetadataStore delegate) {
            this.delegate = delegate;
        }

        void pauseAfterNextDelete() {
            pauseNextDelete = true;
        }

        @Override
        public Optional<DeleteResult> delete(String key) {
            Optional<DeleteResult> result = delegate.delete(key);
            if (pauseNextDelete) {
                pauseNextDelete = false;
                paused.countDown();
                awaitOrFail(resume);
            }
            return result;
        }

        @Override public Optional<ObjectMetadata> get(String key) { return delegate.get(key); }
        @Override public Optional<ObjectMetadata> getAndRetain(String key) { return delegate.getAndRetain(key); }
        @Override public ListPage list(String prefix, String startAfter, String delimiter, int limit) {
            return delegate.list(prefix, startAfter, delimiter, limit);
        }
        @Override public boolean isReferenced(String hash) { return delegate.isReferenced(hash); }
        @Override public boolean isCommitted(String hash) { return delegate.isCommitted(hash); }
        @Override public List<String> committedChunksAfter(String after, int limit) {
            return delegate.committedChunksAfter(after, limit);
        }
        @Override public List<ObjectMetadata> objectsAfter(String after, int limit) {
            return delegate.objectsAfter(after, limit);
        }
        @Override public void retain(String hash) { delegate.retain(hash); }
        @Override public List<String> release(List<String> hashes) { return delegate.release(hashes); }
        @Override public List<String> commit(ObjectMetadata metadata,
                java.util.function.Consumer<java.util.Optional<ObjectMetadata>> check) { return delegate.commit(metadata, check); }
        @Override public void createUpload(com.deepstorage.common.api.MultipartUpload upload) {
            delegate.createUpload(upload);
        }
        @Override public Optional<com.deepstorage.common.api.MultipartUpload> getUpload(String id) {
            return delegate.getUpload(id);
        }
        @Override public List<com.deepstorage.common.api.MultipartUpload> uploadsAfter(String after, int limit) {
            return delegate.uploadsAfter(after, limit);
        }
        @Override public Optional<List<com.deepstorage.chunk.metadata.PartMetadata>> parts(String id) {
            return delegate.parts(id);
        }
        @Override public List<String> commitPart(com.deepstorage.chunk.metadata.PartMetadata part) {
            return delegate.commitPart(part);
        }
        @Override public CompleteResult completeUpload(String id, java.util.function.Function<
                List<com.deepstorage.chunk.metadata.PartMetadata>, ObjectMetadata> assemble) {
            return delegate.completeUpload(id, assemble);
        }
        @Override public Optional<List<String>> abortUpload(String id,
                java.util.function.Predicate<com.deepstorage.common.api.MultipartUpload> onlyIf) {
            return delegate.abortUpload(id, onlyIf);
        }
    }

    /** Delegates everything; can hold an unlink before it deletes, and report blob writes. */
    private static final class GatedBlobStore implements BlobStore {
        private final BlobStore delegate;
        private volatile boolean pauseNextDelete;
        private volatile boolean watchWrites;
        final CountDownLatch deletePaused = new CountDownLatch(1);
        final CountDownLatch resumeDelete = new CountDownLatch(1);
        /** Counted down by the first write decision made under a stripe once watching. */
        final CountDownLatch writeEntered = new CountDownLatch(1);
        /** When set, every sync waits for it, so a test can hold blobs staged but unpublished. */
        volatile CountDownLatch syncGate;
        /** When set, a sync of this hash fails, as a disk error would. */
        volatile String failSyncOf;
        final java.util.concurrent.atomic.AtomicInteger stages = new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.atomic.AtomicInteger syncsInFlight = new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.atomic.AtomicInteger maxSyncsInFlight = new java.util.concurrent.atomic.AtomicInteger();

        GatedBlobStore(BlobStore delegate) {
            this.delegate = delegate;
        }

        void pauseNextDelete() {
            pauseNextDelete = true;
        }

        void watchWrites() {
            watchWrites = true;
        }

        @Override
        public boolean put(String hash, byte[] buf, int off, int len) throws IOException {
            if (watchWrites) {
                writeEntered.countDown();
            }
            return delegate.put(hash, buf, off, len);
        }

        @Override
        public boolean deleteIfExists(String hash) throws IOException {
            if (pauseNextDelete) {
                pauseNextDelete = false;
                deletePaused.countDown();
                awaitOrFail(resumeDelete);
            }
            return delegate.deleteIfExists(hash);
        }

        @Override public boolean exists(String hash) { return delegate.exists(hash); }
        @Override public InputStream openRead(String hash) throws IOException { return delegate.openRead(hash); }
        @Override public Stream<String> hashes() throws IOException { return delegate.hashes(); }
        @Override public long size(String hash) throws IOException { return delegate.size(hash); }
        @Override public boolean quarantine(String hash) throws IOException { return delegate.quarantine(hash); }

        /** The first call an upload makes under a hash's stripe, so the one a held stripe blocks. */
        @Override
        public boolean holds(String hash, long length) throws IOException {
            if (watchWrites) {
                writeEntered.countDown();
            }
            return delegate.holds(hash, length);
        }

        @Override
        public Staged stage(String hash, byte[] buf, int off, int len) throws IOException {
            stages.incrementAndGet();
            return delegate.stage(hash, buf, off, len);
        }

        @Override
        public void sync(Staged staged) throws IOException {
            int now = syncsInFlight.incrementAndGet();
            maxSyncsInFlight.accumulateAndGet(now, Math::max);
            try {
                CountDownLatch gate = syncGate;
                if (gate != null) {
                    awaitOrFail(gate);
                }
                if (staged.hash().equals(failSyncOf)) {
                    throw new IOException("simulated fsync failure for " + staged.hash());
                }
                delegate.sync(staged);
            } finally {
                syncsInFlight.decrementAndGet();
            }
        }

        @Override public void publish(Staged staged) throws IOException { delegate.publish(staged); }
        @Override public void discard(Staged staged) { delegate.discard(staged); }
        @Override public int deleteStagingOlderThan(Instant cutoff) throws IOException {
            return delegate.deleteStagingOlderThan(cutoff);
        }
    }

    private static void awaitOrFail(CountDownLatch latch) {
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                throw new AssertionError("gate was never released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    /** Throws after {@code failAfter} bytes have been handed out. */
    private static final class FailingInputStream extends InputStream {
        private final byte[] content;
        private final int failAfter;
        private int pos;

        FailingInputStream(byte[] content, int failAfter) {
            this.content = content;
            this.failAfter = failAfter;
        }

        @Override
        public int read() throws IOException {
            if (pos >= failAfter) {
                throw new IOException("simulated upstream failure");
            }
            return pos < content.length ? content[pos++] & 0xFF : -1;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (pos >= failAfter) {
                throw new IOException("simulated upstream failure");
            }
            int n = Math.min(Math.min(len, failAfter - pos), content.length - pos);
            System.arraycopy(content, pos, b, off, n);
            pos += n;
            return n;
        }
    }
}
