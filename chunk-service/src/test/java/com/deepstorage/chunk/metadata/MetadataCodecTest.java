package com.deepstorage.chunk.metadata;

import com.deepstorage.common.api.MultipartUpload;
import com.deepstorage.common.api.ObjectMetadata;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The codec defines a durable on-disk format, so these tests exist to make a format change
 * deliberate: anything that alters the bytes for a given record breaks a test here.
 */
class MetadataCodecTest {

    private static String hash(String label) throws Exception {
        return HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(label.getBytes(StandardCharsets.UTF_8)));
    }

    private static ObjectMetadata metadata(String key, Instant createdAt, List<String> chunks)
            throws Exception {
        return new ObjectMetadata(key, chunks.size() * 4096L, hash("etag"),
                "application/octet-stream", createdAt, chunks);
    }

    @Test
    @DisplayName("a full record round-trips field for field")
    void roundTripsEveryField() throws Exception {
        ObjectMetadata original = metadata("docs/report.bin",
                Instant.parse("2026-09-28T10:15:30.123456789Z"),
                List.of(hash("A"), hash("B"), hash("C")));

        assertEquals(original, MetadataCodec.decodeObject(MetadataCodec.encodeObject(original)));
    }

    @Test
    @DisplayName("nanosecond precision on createdAt survives")
    void preservesNanoseconds() throws Exception {
        // A createdAt truncated to seconds would still round-trip a lot of tests while quietly
        // losing precision, so assert the awkward value explicitly.
        Instant precise = Instant.ofEpochSecond(1_790_000_000L, 123_456_789);
        ObjectMetadata decoded = MetadataCodec.decodeObject(
                MetadataCodec.encodeObject(metadata("k", precise, List.of(hash("A")))));

        assertEquals(precise, decoded.createdAt());
        assertEquals(123_456_789, decoded.createdAt().getNano());
    }

    @Test
    @DisplayName("chunk order and repeats survive, because reassembly depends on both")
    void preservesChunkOrderAndRepeats() throws Exception {
        List<String> chunks = List.of(hash("A"), hash("B"), hash("A"), hash("A"), hash("C"));

        assertEquals(chunks, MetadataCodec.decodeObject(MetadataCodec.encodeObject(
                metadata("k", Instant.EPOCH, chunks))).chunkHashes());
    }

    @Test
    @DisplayName("an empty chunk list round-trips as empty, not null")
    void roundTripsEmptyObject() throws Exception {
        ObjectMetadata empty = new ObjectMetadata("empty.txt", 0L, hash("etag"), "text/plain",
                Instant.EPOCH, List.of());

        ObjectMetadata decoded = MetadataCodec.decodeObject(MetadataCodec.encodeObject(empty));

        assertEquals(List.of(), decoded.chunkHashes());
        assertEquals(0L, decoded.size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"a", "docs/2026/report.bin", "報告/2026 Q1 (final).bin", "a=b&c+d%20e.bin"})
    @DisplayName("keys round-trip including Unicode and reserved characters")
    void roundTripsKeys(String key) throws Exception {
        assertEquals(key, MetadataCodec.decodeObject(MetadataCodec.encodeObject(
                metadata(key, Instant.EPOCH, List.of(hash("A"))))).key());
    }

    @Test
    @DisplayName("content type round-trips with parameters intact")
    void roundTripsContentTypeParameters() throws Exception {
        ObjectMetadata original = new ObjectMetadata("data.csv", 8L, hash("etag"),
                "text/csv;charset=UTF-8", Instant.EPOCH, List.of(hash("A")));

        assertEquals("text/csv;charset=UTF-8",
                MetadataCodec.decodeObject(MetadataCodec.encodeObject(original)).contentType());
    }

    @Test
    @DisplayName("a large chunk list round-trips, and hashes cost 32 bytes each rather than 64")
    void encodesHashesAsRawBytes() throws Exception {
        List<String> chunks = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            chunks.add(hash("chunk-" + i));
        }
        ObjectMetadata original = metadata("big.bin", Instant.EPOCH, chunks);

        byte[] encoded = MetadataCodec.encodeObject(original);

        assertEquals(chunks, MetadataCodec.decodeObject(encoded).chunkHashes());
        // 1000 chunks + the etag at 32 bytes each, plus a small header.
        assertTrue(encoded.length < 1001 * 32 + 128,
                () -> "expected roughly 32 bytes per hash, got " + encoded.length + " bytes for 1000 chunks");
        assertTrue(encoded.length > 1001 * 32,
                () -> "suspiciously small: " + encoded.length);
    }

    @Test
    @DisplayName("the version byte is the first byte, so a format change is detectable")
    void versionIsTheFirstByte() throws Exception {
        byte[] encoded = MetadataCodec.encodeObject(metadata("k", Instant.EPOCH, List.of(hash("A"))));

        assertEquals(MetadataCodec.VERSION, encoded[0]);
    }

    @Test
    @DisplayName("a record written by a newer version is refused, not misread")
    void refusesUnknownVersion() throws Exception {
        byte[] encoded = MetadataCodec.encodeObject(metadata("k", Instant.EPOCH, List.of(hash("A"))));
        encoded[0] = 99;

        IllegalStateException thrown =
                assertThrows(IllegalStateException.class, () -> MetadataCodec.decodeObject(encoded));

        assertTrue(thrown.getMessage().contains("version 99"), thrown.getMessage());
    }

    @Test
    @DisplayName("a truncated record fails rather than decoding a short chunk list")
    void refusesTruncatedRecord() throws Exception {
        byte[] encoded = MetadataCodec.encodeObject(
                metadata("k", Instant.EPOCH, List.of(hash("A"), hash("B"))));
        byte[] truncated = java.util.Arrays.copyOf(encoded, encoded.length - 40);

        assertThrows(RuntimeException.class, () -> MetadataCodec.decodeObject(truncated));
    }

    @Test
    @DisplayName("a non-SHA-256 hash is rejected at encode time")
    void refusesMalformedHash() {
        ObjectMetadata bad = new ObjectMetadata("k", 1L, "deadbeef", "text/plain",
                Instant.EPOCH, List.of("abcd"));

        assertThrows(IllegalArgumentException.class, () -> MetadataCodec.encodeObject(bad));
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 1L, 2L, 255L, 256L, 65_535L, Integer.MAX_VALUE, Long.MAX_VALUE})
    @DisplayName("reference counts round-trip across the whole long range")
    void roundTripsRefCounts(long count) {
        assertEquals(count, MetadataCodec.decodeRefCount(MetadataCodec.encodeRefCount(count)));
    }

    @Test
    @DisplayName("reference counts are 8 bytes big-endian, so bytewise order matches numeric order")
    void refCountsAreBigEndian() {
        assertEquals(8, MetadataCodec.encodeRefCount(1L).length);
        assertEquals(0, MetadataCodec.encodeRefCount(1L)[0]);
        assertEquals(1, MetadataCodec.encodeRefCount(1L)[7]);
        assertTrue(java.util.Arrays.compare(
                MetadataCodec.encodeRefCount(2L), MetadataCodec.encodeRefCount(300L)) < 0);
    }

    @Test
    @DisplayName("a wrong-sized reference count is rejected")
    void refusesMalformedRefCount() {
        assertThrows(IllegalStateException.class, () -> MetadataCodec.decodeRefCount(new byte[4]));
    }

    @Test
    @DisplayName("keys encode as plain UTF-8, so bytewise order is code-point order")
    void keysAreUtf8() {
        assertEquals("docs/a.bin", MetadataCodec.decodeKey(MetadataCodec.encodeKey("docs/a.bin")));
        assertTrue(java.util.Arrays.compare(
                MetadataCodec.encodeKey("docs/a.bin"), MetadataCodec.encodeKey("docs/b.bin")) < 0);
    }

    // --- multipart -----------------------------------------------------------------------------

    @Test
    @DisplayName("a multipart object round-trips with its part count, as version 2")
    void roundTripsMultipartObject() throws Exception {
        ObjectMetadata original = new ObjectMetadata("movie.mp4", 3 * 4096L, hash("composite"), "video/mp4",
                Instant.parse("2026-12-01T10:15:30.5Z"), List.of(hash("A"), hash("B"), hash("A")), 3);

        byte[] encoded = MetadataCodec.encodeObject(original);

        assertEquals(MetadataCodec.VERSION_MULTIPART, encoded[0]);
        assertEquals(original, MetadataCodec.decodeObject(encoded));
    }

    @Test
    @DisplayName("an object from a single upload is still written as version 1, byte for byte")
    void singleUploadObjectsKeepVersion1() throws Exception {
        ObjectMetadata plain = metadata("k", Instant.EPOCH, List.of(hash("A")));

        byte[] encoded = MetadataCodec.encodeObject(plain);

        assertEquals(MetadataCodec.VERSION, encoded[0], "older builds must still read every non-multipart object");
        assertEquals(1 + 3 + 8 + 26 + 12 + 4 + 32 + 32, encoded.length, "no trailing part count");
    }

    @Test
    @DisplayName("a version 2 record with a non-positive part count is refused")
    void refusesCorruptPartCount() throws Exception {
        byte[] encoded = MetadataCodec.encodeObject(new ObjectMetadata("k", 1, hash("e"), "x/y", Instant.EPOCH,
                List.of(hash("A")), 2));
        encoded[encoded.length - 1] = 0;

        assertThrows(IllegalStateException.class, () -> MetadataCodec.decodeObject(encoded));
    }

    @Test
    @DisplayName("an upload record round-trips, nanoseconds included")
    void roundTripsUpload() {
        MultipartUpload upload = new MultipartUpload("0123456789abcdef0123456789abcdef", "dir/movie.mp4",
                "video/mp4; codecs=avc1", Instant.ofEpochSecond(1_790_000_000L, 1),
                Instant.ofEpochSecond(1_790_000_100L, 999_999_999));

        assertEquals(upload, MetadataCodec.decodeUpload(upload.uploadId(), MetadataCodec.encodeUpload(upload)));
    }

    @Test
    @DisplayName("a part record round-trips, chunk order and repeats included")
    void roundTripsPart() throws Exception {
        PartMetadata part = new PartMetadata("0123456789abcdef0123456789abcdef", 42, 12_345L, hash("part"),
                Instant.ofEpochSecond(1_790_000_000L, 7), List.of(hash("A"), hash("B"), hash("A")));

        assertEquals(part, MetadataCodec.decodePart(part.uploadId(), 42, MetadataCodec.encodePart(part)));
    }

    @Test
    @DisplayName("an empty part round-trips")
    void roundTripsEmptyPart() throws Exception {
        PartMetadata part = new PartMetadata("0123456789abcdef0123456789abcdef", 1, 0L, hash(""),
                Instant.EPOCH, List.of());

        assertEquals(part, MetadataCodec.decodePart(part.uploadId(), 1, MetadataCodec.encodePart(part)));
    }

    @Test
    @DisplayName("upload and part records from a newer version are refused")
    void refusesUnknownUploadAndPartVersions() throws Exception {
        byte[] upload = MetadataCodec.encodeUpload(new MultipartUpload("0123456789abcdef0123456789abcdef", "k",
                "x/y", Instant.EPOCH, Instant.EPOCH));
        upload[0] = 9;
        byte[] part = MetadataCodec.encodePart(new PartMetadata("0123456789abcdef0123456789abcdef", 1, 0L,
                hash(""), Instant.EPOCH, List.of()));
        part[0] = 9;

        assertThrows(IllegalStateException.class, () -> MetadataCodec.decodeUpload("id", upload));
        assertThrows(IllegalStateException.class, () -> MetadataCodec.decodePart("id", 1, part));
    }

    // --- MD5 (version 3) ------------------------------------------------------------------------

    @Test
    @DisplayName("an object with an MD5 round-trips as version 3")
    void roundTripsMd5() throws Exception {
        ObjectMetadata original = new ObjectMetadata("k", 3, hash("e"), "text/plain", Instant.EPOCH,
                List.of(hash("A")), 0, "900150983cd24fb0d6963f7d28e17f72");

        byte[] encoded = MetadataCodec.encodeObject(original);

        assertEquals(MetadataCodec.VERSION_MD5, encoded[0]);
        assertEquals(original, MetadataCodec.decodeObject(encoded));
    }

    @Test
    @DisplayName("each record takes the oldest version that can hold it")
    void oldestSufficientVersion() throws Exception {
        assertEquals(MetadataCodec.VERSION, MetadataCodec.encodeObject(
                new ObjectMetadata("k", 1, hash("e"), "x/y", Instant.EPOCH, List.of()))[0]);
        assertEquals(MetadataCodec.VERSION_MULTIPART, MetadataCodec.encodeObject(
                new ObjectMetadata("k", 1, hash("e"), "x/y", Instant.EPOCH, List.of(), 2))[0]);
        assertEquals(MetadataCodec.VERSION_MD5, MetadataCodec.encodeObject(
                new ObjectMetadata("k", 1, hash("e"), "x/y", Instant.EPOCH, List.of(), 2, "00".repeat(16)))[0]);
    }

    @Test
    @DisplayName("a version 3 record with a bad MD5 flag, or a malformed MD5 to write, is refused")
    void refusesBadMd5() throws Exception {
        byte[] encoded = MetadataCodec.encodeObject(new ObjectMetadata("k", 1, hash("e"), "x/y", Instant.EPOCH,
                List.of(), 0, "00".repeat(16)));
        encoded[encoded.length - 17] = 7;
        assertThrows(IllegalStateException.class, () -> MetadataCodec.decodeObject(encoded));
        assertThrows(IllegalArgumentException.class, () -> MetadataCodec.encodeObject(
                new ObjectMetadata("k", 1, hash("e"), "x/y", Instant.EPOCH, List.of(), 0, "abcd")));
    }

    @Test
    @DisplayName("a part with an MD5 round-trips as version 2; one without is still version 1, byte for byte")
    void partMd5() throws Exception {
        String id = "0123456789abcdef0123456789abcdef";
        PartMetadata without = new PartMetadata(id, 1, 3, hash("p"), Instant.EPOCH, List.of(hash("A")));
        PartMetadata with = new PartMetadata(id, 1, 3, hash("p"), Instant.EPOCH, List.of(hash("A")),
                "900150983cd24fb0d6963f7d28e17f72");

        byte[] old = MetadataCodec.encodePart(without);
        byte[] current = MetadataCodec.encodePart(with);

        assertEquals(MetadataCodec.PART_VERSION, old[0]);
        assertEquals(1 + 8 + 12 + 4 + 32 + 32, old.length);
        assertEquals(without, MetadataCodec.decodePart(id, 1, old), "a part from before MD5s still reads");
        assertEquals(MetadataCodec.PART_VERSION_MD5, current[0]);
        assertEquals(old.length + 16, current.length);
        assertEquals(with, MetadataCodec.decodePart(id, 1, current));
    }
}
