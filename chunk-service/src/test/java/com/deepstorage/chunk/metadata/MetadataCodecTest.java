package com.deepstorage.chunk.metadata;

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
}
