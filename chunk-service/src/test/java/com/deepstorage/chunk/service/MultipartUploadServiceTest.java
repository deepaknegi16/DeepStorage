package com.deepstorage.chunk.service;

import com.deepstorage.chunk.blob.FileSystemBlobStore;
import com.deepstorage.chunk.chunk.FixedSizeChunker;
import com.deepstorage.chunk.config.MultipartProperties;
import com.deepstorage.chunk.metadata.InMemoryMetadataStore;
import com.deepstorage.chunk.metadata.UploadNotFoundException;
import com.deepstorage.common.api.CompleteMultipartUploadRequest;
import com.deepstorage.common.api.CompleteMultipartUploadRequest.Part;
import com.deepstorage.common.api.MultipartUpload;
import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.UploadedPart;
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
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Multipart uploads through the real chunker, blob store and metadata store, so that what is
 * checked is the bytes on disk and the reference counts, not calls on stubs.
 */
class MultipartUploadServiceTest {

    private static final int CHUNK = 1024;
    private static final Instant T0 = Instant.parse("2026-12-01T09:00:00Z");

    @TempDir
    Path root;

    private final MutableClock clock = new MutableClock(T0);
    private InMemoryMetadataStore metadata;
    private FileSystemBlobStore blobs;
    private ObjectStorageService storage;
    private MultipartUploadService uploads;

    @BeforeEach
    void setUp() throws IOException {
        metadata = new InMemoryMetadataStore();
        blobs = new FileSystemBlobStore(root);
        storage = new ObjectStorageService(new FixedSizeChunker(CHUNK), blobs, metadata, clock);
        uploads = new MultipartUploadService(storage, metadata, clock,
                new MultipartProperties(Duration.ofDays(7), null, null));
    }

    private UploadedPart part(MultipartUpload upload, int number, byte[] content) throws IOException {
        return uploads.uploadPart(upload.key(), upload.uploadId(), number, new ByteArrayInputStream(content));
    }

    private static CompleteMultipartUploadRequest listOf(UploadedPart... parts) {
        return new CompleteMultipartUploadRequest(
                Arrays.stream(parts).map(p -> new Part(p.partNumber(), p.etag())).toList());
    }

    private byte[] read(String key) throws IOException {
        try (ObjectReadHandle handle = storage.open(key).orElseThrow()) {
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

    private static byte[] random(int size, long seed) {
        byte[] b = new byte[size];
        new Random(seed).nextBytes(b);
        return b;
    }

    private static byte[] concat(byte[]... pieces) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] piece : pieces) {
            out.writeBytes(piece);
        }
        return out.toByteArray();
    }

    private static byte[] sha256(byte[] content) throws Exception {
        return MessageDigest.getInstance("SHA-256").digest(content);
    }

    @Test
    @DisplayName("parts uploaded out of order assemble into the object byte for byte")
    void roundTrip() throws Exception {
        byte[] p1 = random(2 * CHUNK + 100, 1);
        byte[] p2 = random(CHUNK, 2);
        byte[] p3 = random(17, 3);
        MultipartUpload upload = uploads.initiate("videos/movie.mp4", "video/mp4");

        UploadedPart third = part(upload, 3, p3);
        UploadedPart first = part(upload, 1, p1);
        UploadedPart second = part(upload, 2, p2);
        ObjectMetadata object = uploads.complete(upload.key(), upload.uploadId(), listOf(first, second, third));

        byte[] whole = concat(p1, p2, p3);
        assertArrayEquals(whole, read("videos/movie.mp4"));
        assertEquals(whole.length, object.size());
        assertEquals("video/mp4", object.contentType());
        assertEquals(3, object.parts());
        assertEquals(3 + 1 + 1, object.chunkHashes().size(), "each part is chunked on its own");
        assertEquals(HexFormat.of().formatHex(sha256(p1)), first.etag(), "a part's ETag is its SHA-256");
    }

    @Test
    @DisplayName("the object's ETag is the SHA-256 of its parts' digests, with a part-count suffix")
    void compositeEtag() throws Exception {
        byte[] p1 = random(CHUNK + 1, 1);
        byte[] p2 = random(5, 2);
        MultipartUpload upload = uploads.initiate("k", null);
        ObjectMetadata object = uploads.complete("k", upload.uploadId(),
                listOf(part(upload, 1, p1), part(upload, 2, p2)));

        String expected = HexFormat.of().formatHex(sha256(concat(sha256(p1), sha256(p2))));
        assertEquals(expected, object.etag());
        assertEquals("\"sha256:" + expected + "-2\"", object.toSummary().etagHeader());
        assertEquals(ObjectStorageService.DEFAULT_CONTENT_TYPE, object.contentType());
    }

    @Test
    @DisplayName("parts are durable before completion: the upload outlives its requests")
    void partsHoldCommittedReferences() throws Exception {
        MultipartUpload upload = uploads.initiate("k", null);
        part(upload, 1, random(3 * CHUNK, 1));

        assertEquals(3, blobCount());
        assertEquals(3, metadata.refCounts().size());
        metadata.refCounts().keySet().forEach(hash ->
                assertTrue(metadata.isCommitted(hash), "pinned only would be lost on restart and swept"));
    }

    @Test
    @DisplayName("re-uploading a part replaces it and reclaims the blobs only the old one had")
    void retryReplacesPart() throws Exception {
        MultipartUpload upload = uploads.initiate("k", null);
        part(upload, 1, random(2 * CHUNK, 1));
        UploadedPart retried = part(upload, 1, random(2 * CHUNK, 2));

        assertEquals(2, blobCount());
        ObjectMetadata object = uploads.complete("k", upload.uploadId(), listOf(retried));
        assertArrayEquals(random(2 * CHUNK, 2), read("k"));
        assertEquals(1, object.parts());
    }

    @Test
    @DisplayName("completion discards stored parts it does not list, reclaiming their blobs")
    void unlistedPartsAreDiscarded() throws Exception {
        MultipartUpload upload = uploads.initiate("k", null);
        UploadedPart one = part(upload, 1, random(CHUNK, 1));
        part(upload, 2, random(CHUNK, 2));
        UploadedPart three = part(upload, 3, random(CHUNK, 3));
        assertEquals(3, blobCount());

        uploads.complete("k", upload.uploadId(), listOf(one, three));

        assertEquals(2, blobCount());
        assertArrayEquals(concat(random(CHUNK, 1), random(CHUNK, 3)), read("k"));
    }

    @Test
    @DisplayName("completion replaces an existing object and reclaims what only it used")
    void completionOverwrites() throws Exception {
        storage.ingest("k", null, new ByteArrayInputStream(random(2 * CHUNK, 9)));
        MultipartUpload upload = uploads.initiate("k", null);
        UploadedPart one = part(upload, 1, random(CHUNK, 1));

        uploads.complete("k", upload.uploadId(), listOf(one));

        assertEquals(1, blobCount());
        assertArrayEquals(random(CHUNK, 1), read("k"));
    }

    @Test
    @DisplayName("identical content in two parts is stored once, and survives either part's release")
    void dedupAcrossParts() throws Exception {
        byte[] same = random(CHUNK, 1);
        MultipartUpload upload = uploads.initiate("k", null);
        UploadedPart one = part(upload, 1, same);
        UploadedPart two = part(upload, 2, same);
        assertEquals(1, blobCount());

        uploads.complete("k", upload.uploadId(), listOf(one, two));

        assertEquals(1, blobCount());
        assertArrayEquals(concat(same, same), read("k"));
        assertEquals(Map.of(one.etag(), 2), metadata.refCounts(), "one chunk, two occurrences in the object");
    }

    @Test
    @DisplayName("an ETag that does not match the stored part fails the completion and changes nothing")
    void etagMismatch() throws Exception {
        MultipartUpload upload = uploads.initiate("k", null);
        UploadedPart stale = part(upload, 1, random(CHUNK, 1));
        part(upload, 1, random(CHUNK, 2));   // a retry the client lost track of

        InvalidPartException thrown = assertThrows(InvalidPartException.class,
                () -> uploads.complete("k", upload.uploadId(), listOf(stale)));

        assertEquals(1, thrown.partNumber());
        assertTrue(storage.head("k").isEmpty());
        assertEquals(1, uploads.listParts("k", upload.uploadId()).parts().size(), "the upload is untouched");
    }

    @Test
    @DisplayName("an ETag is accepted bare or exactly as the ETag header carried it")
    void etagForms() throws Exception {
        MultipartUpload upload = uploads.initiate("k", null);
        UploadedPart one = part(upload, 1, random(10, 1));

        uploads.complete("k", upload.uploadId(), new CompleteMultipartUploadRequest(
                List.of(new Part(1, one.etagHeader()))));

        assertArrayEquals(random(10, 1), read("k"));
    }

    @Test
    @DisplayName("a completion naming a missing part, out of order, or nothing at all is refused")
    void invalidPartLists() throws Exception {
        MultipartUpload upload = uploads.initiate("k", null);
        UploadedPart one = part(upload, 1, random(10, 1));
        UploadedPart two = part(upload, 2, random(10, 2));
        String id = upload.uploadId();

        assertEquals(5, assertThrows(InvalidPartException.class, () -> uploads.complete("k", id,
                new CompleteMultipartUploadRequest(List.of(new Part(1, one.etag()), new Part(5, "ab"))))).partNumber());
        assertEquals(1, assertThrows(InvalidPartException.class,
                () -> uploads.complete("k", id, listOf(two, one))).partNumber());
        assertEquals(1, assertThrows(InvalidPartException.class,
                () -> uploads.complete("k", id, listOf(one, one))).partNumber());
        assertThrows(InvalidPartException.class,
                () -> uploads.complete("k", id, new CompleteMultipartUploadRequest(List.of())));

        assertEquals(2, uploads.listParts("k", id).parts().size());
        assertEquals(2, blobCount());
    }

    @Test
    @DisplayName("part numbers outside 1..10000 are refused before the body is read")
    void partNumberBounds() throws Exception {
        MultipartUpload upload = uploads.initiate("k", null);
        for (int bad : new int[]{0, -1, MultipartUploadService.MAX_PART_NUMBER + 1}) {
            assertThrows(IllegalArgumentException.class, () -> part(upload, bad, new byte[1]));
        }
        part(upload, MultipartUploadService.MAX_PART_NUMBER, new byte[1]);
        assertEquals(1, blobCount());
    }

    @Test
    @DisplayName("an upload is found only under its own key")
    void uploadIsBoundToItsKey() throws Exception {
        MultipartUpload upload = uploads.initiate("mine", null);
        String id = upload.uploadId();

        assertThrows(UploadNotFoundException.class,
                () -> uploads.uploadPart("theirs", id, 1, new ByteArrayInputStream(new byte[10])));
        assertThrows(UploadNotFoundException.class, () -> uploads.listParts("theirs", id));
        assertThrows(UploadNotFoundException.class, () -> uploads.abort("theirs", id));
        assertThrows(UploadNotFoundException.class, () -> uploads.complete("theirs", id, listOf()));
        assertEquals(0, blobCount());
        assertTrue(metadata.getUpload(id).isPresent());
    }

    @Test
    @DisplayName("an unknown or malformed upload id is not found")
    void unknownUpload() {
        assertThrows(UploadNotFoundException.class, () -> uploads.listParts("k", "0".repeat(32)));
        assertThrows(UploadNotFoundException.class, () -> uploads.listParts("k", "../x"));
    }

    @Test
    @DisplayName("abort reclaims every part's blobs, and the upload is gone")
    void abortReclaims() throws Exception {
        MultipartUpload upload = uploads.initiate("k", null);
        part(upload, 1, random(2 * CHUNK, 1));
        part(upload, 2, random(CHUNK, 2));

        uploads.abort("k", upload.uploadId());

        assertEquals(0, blobCount());
        assertEquals(Map.of(), metadata.refCounts());
        assertThrows(UploadNotFoundException.class, () -> uploads.listParts("k", upload.uploadId()));
        assertThrows(UploadNotFoundException.class, () -> uploads.abort("k", upload.uploadId()));
    }

    @Test
    @DisplayName("abort keeps blobs another object still uses")
    void abortKeepsSharedBlobs() throws Exception {
        byte[] shared = random(CHUNK, 1);
        storage.ingest("other", null, new ByteArrayInputStream(shared));
        MultipartUpload upload = uploads.initiate("k", null);
        part(upload, 1, concat(shared, random(CHUNK, 2)));

        uploads.abort("k", upload.uploadId());

        assertEquals(1, blobCount());
        assertArrayEquals(shared, read("other"));
    }

    @Test
    @DisplayName("a part that finishes after its upload was aborted is unwound, leaving nothing")
    void partRacingAnAbort() throws Exception {
        MultipartUpload upload = uploads.initiate("k", null);
        // The abort lands while the body is still streaming: after the up-front check, before the commit.
        InputStream body = new InputStream() {
            private final InputStream data = new ByteArrayInputStream(random(3 * CHUNK, 1));
            private boolean aborted;

            @Override
            public int read() throws IOException {
                throw new UnsupportedOperationException();
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                if (!aborted) {
                    aborted = true;
                    uploads.abort("k", upload.uploadId());
                }
                return data.read(b, off, len);
            }
        };

        assertThrows(UploadNotFoundException.class, () -> uploads.uploadPart("k", upload.uploadId(), 1, body));

        assertEquals(0, blobCount(), "the part's blobs are unlinked by the unwind");
        assertEquals(Map.of(), metadata.refCounts(), "and its pins released");
    }

    @Test
    @DisplayName("ranges read correctly across part boundaries")
    void rangesAcrossParts() throws Exception {
        byte[] p1 = random(CHUNK + 300, 1);
        byte[] p2 = random(CHUNK / 2, 2);
        byte[] p3 = random(2 * CHUNK + 1, 3);
        MultipartUpload upload = uploads.initiate("k", null);
        uploads.complete("k", upload.uploadId(),
                listOf(part(upload, 1, p1), part(upload, 2, p2), part(upload, 3, p3)));
        byte[] whole = concat(p1, p2, p3);

        int[] boundaries = {CHUNK, p1.length, p1.length + p2.length, whole.length - 1};
        try (ObjectReadHandle handle = storage.open("k").orElseThrow()) {
            for (int boundary : boundaries) {
                for (int from = Math.max(0, boundary - 3); from <= boundary; from++) {
                    int length = Math.min(7, whole.length - from);
                    ByteArrayOutputStream out = new ByteArrayOutputStream();
                    handle.writeRange(out, from, length);
                    assertArrayEquals(Arrays.copyOfRange(whole, from, from + length), out.toByteArray(),
                            "range " + from + "+" + length);
                }
            }
        }
    }

    @Test
    @DisplayName("an empty part is allowed, and contributes nothing but its digest")
    void emptyPart() throws Exception {
        MultipartUpload upload = uploads.initiate("k", null);
        UploadedPart one = part(upload, 1, random(10, 1));
        UploadedPart empty = part(upload, 2, new byte[0]);

        ObjectMetadata object = uploads.complete("k", upload.uploadId(), listOf(one, empty));

        assertArrayEquals(random(10, 1), read("k"));
        assertEquals(2, object.parts());
        assertEquals(0, empty.size());
    }

    @Test
    @DisplayName("expiry aborts uploads idle past the limit and keeps ones that made progress")
    void expiry() throws Exception {
        MultipartUpload idle = uploads.initiate("idle", null);
        part(idle, 1, random(CHUNK, 1));
        MultipartUpload busy = uploads.initiate("busy", null);
        part(busy, 1, random(CHUNK, 2));

        clock.advance(Duration.ofDays(6));
        part(busy, 2, random(CHUNK, 3));   // progress resets busy's clock
        clock.advance(Duration.ofDays(1).plusSeconds(1));

        assertEquals(1, uploads.expireIdleUploads());

        assertThrows(UploadNotFoundException.class, () -> uploads.listParts("idle", idle.uploadId()));
        assertEquals(2, uploads.listParts("busy", busy.uploadId()).parts().size());
        assertEquals(2, blobCount(), "the idle upload's blob is reclaimed");
        assertEquals(0, uploads.expireIdleUploads(), "nothing more is idle");
    }

    @Test
    @DisplayName("expiry pages through many uploads")
    void expiryPages() {
        for (int i = 0; i < 1203; i++) {
            uploads.initiate("k" + i, null);
        }
        clock.advance(Duration.ofDays(8));

        assertEquals(1203, uploads.expireIdleUploads());
        assertTrue(metadata.uploadsAfter(null, 1).isEmpty());
    }

    @Test
    @DisplayName("two uploads to one key are independent; the last to complete wins")
    void concurrentUploadsToOneKey() throws Exception {
        MultipartUpload a = uploads.initiate("k", null);
        MultipartUpload b = uploads.initiate("k", null);
        assertNotEquals(a.uploadId(), b.uploadId());
        UploadedPart pa = part(a, 1, random(CHUNK, 1));
        UploadedPart pb = part(b, 1, random(CHUNK, 2));

        uploads.complete("k", b.uploadId(), listOf(pb));
        uploads.complete("k", a.uploadId(), listOf(pa));

        assertArrayEquals(random(CHUNK, 1), read("k"));
        assertEquals(1, blobCount(), "b's object was replaced, and its blob reclaimed");
        assertFalse(metadata.getUpload(b.uploadId()).isPresent());
    }

    /** A clock tests can move. */
    private static final class MutableClock extends Clock {
        private Instant now;

        MutableClock(Instant start) {
            this.now = start;
        }

        void advance(Duration by) {
            now = now.plus(by);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    // --- MD5s, for the S3 API -------------------------------------------------------------------

    private static byte[] md5(byte[]... content) throws Exception {
        return MessageDigest.getInstance("MD5").digest(concat(content));
    }

    private static String hex(byte[] raw) {
        return HexFormat.of().formatHex(raw);
    }

    @Test
    @DisplayName("completing by the parts' MD5s gives S3's composite ETag, and leaves the native one as it was")
    void s3Etag() throws Exception {
        byte[] p1 = random(CHUNK + 1, 1);
        byte[] p2 = random(10, 2);
        MultipartUpload upload = uploads.initiate("k", null);
        UploadedPart first = part(upload, 1, p1);
        UploadedPart second = part(upload, 2, p2);
        assertEquals("\"" + hex(md5(p1)) + "\"", first.s3Etag());

        ObjectMetadata object = uploads.complete("k", upload.uploadId(), new CompleteMultipartUploadRequest(
                List.of(new Part(1, first.s3Etag()), new Part(2, second.md5()))));

        assertEquals("\"" + hex(md5(md5(p1), md5(p2))) + "-2\"", object.toSummary().s3Etag());
        assertEquals("\"sha256:" + hex(sha256(concat(sha256(p1), sha256(p2)))) + "-2\"", object.toSummary().etagHeader());
        assertArrayEquals(concat(p1, p2), read("k"));
    }

    @Test
    @DisplayName("the MD5 of a part since replaced is refused, like its SHA-256")
    void staleMd5() throws Exception {
        MultipartUpload upload = uploads.initiate("k", null);
        UploadedPart old = part(upload, 1, random(10, 1));
        part(upload, 1, random(10, 2));

        assertThrows(InvalidPartException.class, () -> uploads.complete("k", upload.uploadId(),
                new CompleteMultipartUploadRequest(List.of(new Part(1, old.s3Etag())))));
    }

    @Test
    @DisplayName("a part stored before MD5s were recorded still completes, and the object claims no MD5")
    void partWithoutMd5() throws Exception {
        MultipartUpload upload = uploads.initiate("k", null);
        UploadedPart current = part(upload, 1, random(10, 1));
        String chunk = hex(sha256(random(10, 2)));
        metadata.retain(chunk);
        metadata.commitPart(new com.deepstorage.chunk.metadata.PartMetadata(upload.uploadId(), 2, 10, chunk, T0, List.of(chunk)));

        ObjectMetadata object = uploads.complete("k", upload.uploadId(), new CompleteMultipartUploadRequest(
                List.of(new Part(1, current.s3Etag()), new Part(2, chunk))));

        assertEquals(null, object.md5());
        assertEquals("\"" + object.etag() + "-2\"", object.toSummary().s3Etag(), "64 hex, not mistaken for an MD5");
    }

    @Test
    @DisplayName("a part whose bytes do not have the declared digest is refused, keeping the earlier part and no new blobs")
    void declaredDigests() throws Exception {
        byte[] good = random(2 * CHUNK, 1);
        byte[] bad = random(2 * CHUNK, 2);
        MultipartUpload upload = uploads.initiate("k", null);
        UploadedPart kept = uploads.uploadPart("k", upload.uploadId(), 1, new ByteArrayInputStream(good),
                hex(sha256(good)), hex(md5(good)));
        long before = blobCount();

        assertEquals("md5", assertThrows(DigestMismatchException.class, () -> uploads.uploadPart("k", upload.uploadId(), 1,
                new ByteArrayInputStream(bad), null, hex(md5(good)))).algorithm());
        assertEquals("sha256", assertThrows(DigestMismatchException.class, () -> uploads.uploadPart("k", upload.uploadId(), 1,
                new ByteArrayInputStream(bad), hex(sha256(good)), null)).algorithm());

        assertEquals(List.of(kept), uploads.listParts("k", upload.uploadId()).parts());
        assertEquals(before, blobCount());
    }
}
