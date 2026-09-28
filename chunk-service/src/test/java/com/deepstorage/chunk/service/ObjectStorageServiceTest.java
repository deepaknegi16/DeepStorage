package com.deepstorage.chunk.service;

import com.deepstorage.chunk.blob.BlobStore;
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
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
        try (ObjectReadHandle handle = service.open(key).orElseThrow()) {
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
        ObjectMetadata second = put("b.bin", content);

        assertEquals(2, afterFirst);
        assertEquals(afterFirst, blobCount(), "the second upload should add no blobs");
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
