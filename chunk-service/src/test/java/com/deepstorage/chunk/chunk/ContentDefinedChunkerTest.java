package com.deepstorage.chunk.chunk;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Bounds sized for tests (min 512, avg 2048, max 8192) so a few hundred KiB exercises thousands of
 * boundary decisions. The production bounds differ only in scale.
 */
class ContentDefinedChunkerTest {

    private static final int MIN = 512;
    private static final int AVG = 2048;
    private static final int MAX = 8192;

    private final ContentDefinedChunker chunker = new ContentDefinedChunker(MIN, AVG, MAX);

    private record Recorded(String hash, int len) {
    }

    private static List<Recorded> split(Chunker chunker, byte[] content, InputStream in) throws IOException {
        List<Recorded> out = new ArrayList<>();
        long total = chunker.chunk(in, (buf, off, len) -> out.add(new Recorded(sha256(buf, off, len), len)));
        assertEquals(content.length, total, "chunker must report total bytes read");
        assertEquals(content.length, out.stream().mapToInt(Recorded::len).sum(), "lengths must sum to the input");
        return out;
    }

    private List<Recorded> split(byte[] content) throws IOException {
        return split(chunker, content, new ByteArrayInputStream(content));
    }

    private static String sha256(byte[] buf, int off, int len) {
        try {
            MessageDigest d = MessageDigest.getInstance("SHA-256");
            d.update(buf, off, len);
            return HexFormat.of().formatHex(d.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    private static byte[] random(int size, long seed) {
        byte[] b = new byte[size];
        new Random(seed).nextBytes(b);
        return b;
    }

    private static double sharedFraction(List<Recorded> original, List<Recorded> edited) {
        Set<String> before = new HashSet<>();
        original.forEach(r -> before.add(r.hash()));
        return (double) edited.stream().filter(r -> before.contains(r.hash())).count() / edited.size();
    }

    /**
     * Freezes the algorithm. Every boundary already stored was cut by this exact table, masks and
     * bounds; changing any of them silently stops new uploads deduplicating against old ones.
     * If this fails, the change was to the on-disk contract, not a refactoring.
     */
    @Test
    @DisplayName("boundaries for a fixed input are frozen")
    void goldenBoundaries() throws IOException {
        List<Integer> lengths = split(random(64 * 1024, 7)).stream().map(Recorded::len).toList();

        assertEquals(List.of(2222, 1824, 1495, 2079, 2807, 1865, 548, 2356, 2149, 2562, 2166, 2081, 2302,
                2246, 2072, 2711, 2751, 1698, 2142, 1188, 2635, 2118, 2490, 2391, 2076, 2943, 3494, 3680,
                1519, 926), lengths);
    }

    /** The point of content-defined chunking, measured against the fixed chunker on the same edit. */
    @Test
    @DisplayName("inserting one byte near the start leaves almost every chunk shared; fixed chunking shares none")
    void insertionReChunksOnlyLocally() throws IOException {
        byte[] original = random(512 * 1024, 1);
        byte[] edited = new byte[original.length + 1];
        System.arraycopy(original, 0, edited, 0, 1000);
        edited[1000] = 42;
        System.arraycopy(original, 1000, edited, 1001, original.length - 1000);

        double cdc = sharedFraction(split(original), split(edited));
        FixedSizeChunker fixed = new FixedSizeChunker(AVG);
        double fix = sharedFraction(split(fixed, original, new ByteArrayInputStream(original)),
                split(fixed, edited, new ByteArrayInputStream(edited)));

        assertTrue(cdc > 0.95, "content-defined chunks shared after the insert: " + cdc);
        assertTrue(fix < 0.05, "fixed chunks shared after the insert: " + fix);
    }

    @Test
    @DisplayName("deleting bytes mid-object also re-chunks only locally")
    void deletionReChunksOnlyLocally() throws IOException {
        byte[] original = random(512 * 1024, 2);
        int at = 200 * 1024;
        byte[] edited = new byte[original.length - 100];
        System.arraycopy(original, 0, edited, 0, at);
        System.arraycopy(original, at + 100, edited, at, original.length - at - 100);

        assertTrue(sharedFraction(split(original), split(edited)) > 0.95);
    }

    @Test
    @DisplayName("every chunk is within [min, max], except a shorter last one")
    void respectsBounds() throws IOException {
        List<Recorded> chunks = split(random(1 << 20, 3));

        for (int i = 0; i < chunks.size() - 1; i++) {
            int len = chunks.get(i).len();
            assertTrue(len >= MIN && len <= MAX, "chunk " + i + " is " + len + " bytes");
        }
        assertTrue(chunks.getLast().len() <= MAX);
    }

    /**
     * Normalized chunking should hold sizes near the average. Measured mean on random data is about
     * 1.15x avg; the bounds leave room for seed variation without letting a broken mask through.
     */
    @Test
    @DisplayName("chunk sizes centre on the configured average")
    void averageIsNearTarget() throws IOException {
        List<Recorded> chunks = split(random(4 << 20, 4));
        double mean = chunks.stream().limit(chunks.size() - 1).mapToInt(Recorded::len).average().orElseThrow();

        assertTrue(mean > AVG * 0.9 && mean < AVG * 1.5, "mean chunk size " + mean);
    }

    @ParameterizedTest(name = "{0} bytes per read()")
    @ValueSource(ints = {1, 7, 511, 4096, 100_000})
    @DisplayName("boundaries are independent of how the stream delivers bytes")
    void independentOfReadGranularity(int granularity) throws IOException {
        byte[] content = random(300 * 1024, 5);

        assertEquals(split(content), split(chunker, content, new DribblingInputStream(content, granularity)));
    }

    @Test
    @DisplayName("chunks concatenate back to the original bytes in order")
    void reassembles() throws IOException {
        byte[] content = random(300 * 1024 + 17, 6);
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        chunker.chunk(new ByteArrayInputStream(content), (buf, off, len) -> out.write(buf, off, len));

        assertArrayEquals(content, out.toByteArray());
    }

    @Test
    @DisplayName("an empty stream produces no chunks at all, not one empty chunk")
    void emptyStream() throws IOException {
        List<Integer> lengths = new ArrayList<>();

        assertEquals(0, chunker.chunk(InputStream.nullInputStream(), (buf, off, len) -> lengths.add(len)));
        assertEquals(List.of(), lengths);
    }

    @Test
    @DisplayName("a stream shorter than min is one chunk")
    void shortStream() throws IOException {
        assertEquals(List.of(100), split(random(100, 8)).stream().map(Recorded::len).toList());
    }

    /** Repetitive content never matches the mask, so it is cut at max into identical chunks. */
    @Test
    @DisplayName("a run of zeros is cut at max into identical chunks, so it still dedups")
    void zerosDedup() throws IOException {
        List<Recorded> chunks = split(new byte[5 * MAX]);

        assertEquals(5, chunks.size());
        assertEquals(1, chunks.stream().map(Recorded::hash).distinct().count());
    }

    @Test
    @DisplayName("the production bounds derive from the configured chunk size")
    void productionBounds() {
        ContentDefinedChunker production = ContentDefinedChunker.forMaxChunkSize(4 << 20);

        assertEquals(512 << 10, production.min());
        assertEquals(2 << 20, production.avg());
        assertEquals(4 << 20, production.max());
        assertThrows(IllegalArgumentException.class, () -> ContentDefinedChunker.forMaxChunkSize(3_000_000));
    }

    @Test
    @DisplayName("invalid bounds are rejected at construction")
    void rejectsInvalidBounds() {
        assertThrows(IllegalArgumentException.class, () -> new ContentDefinedChunker(0, 2048, 8192));
        assertThrows(IllegalArgumentException.class, () -> new ContentDefinedChunker(4096, 2048, 8192));
        assertThrows(IllegalArgumentException.class, () -> new ContentDefinedChunker(512, 8192, 8192));
        assertThrows(IllegalArgumentException.class, () -> new ContentDefinedChunker(512, 3000, 8192));
    }

    @Test
    @DisplayName("the same buffer is handed to every chunk, so memory stays flat")
    void reusesOneBuffer() throws IOException {
        Set<byte[]> buffers = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());

        chunker.chunk(new ByteArrayInputStream(random(200 * 1024, 9)), (buf, off, len) -> buffers.add(buf));

        assertEquals(1, buffers.size());
    }

    /** Returns at most {@code granularity} bytes per read(), never signalling EOF early. */
    private static final class DribblingInputStream extends InputStream {
        private final byte[] content;
        private final int granularity;
        private int pos;

        DribblingInputStream(byte[] content, int granularity) {
            this.content = content;
            this.granularity = granularity;
        }

        @Override
        public int read() {
            return pos < content.length ? content[pos++] & 0xFF : -1;
        }

        @Override
        public int read(byte[] b, int off, int len) {
            if (pos >= content.length) {
                return -1;
            }
            int n = Math.min(Math.min(len, granularity), content.length - pos);
            System.arraycopy(content, pos, b, off, n);
            pos += n;
            return n;
        }
    }
}
