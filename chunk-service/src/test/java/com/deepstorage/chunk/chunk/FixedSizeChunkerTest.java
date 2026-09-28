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
import java.util.HexFormat;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FixedSizeChunkerTest {

    private static final int CHUNK = 1024;

    /** Records only derived values, never the buffer, so it also proves the reuse contract. */
    private record Recorded(String hash, int len) {
    }

    private static List<Recorded> split(byte[] content, int chunkSize, InputStream in) throws IOException {
        List<Recorded> out = new ArrayList<>();
        long total = new FixedSizeChunker(chunkSize).chunk(in, (buf, off, len) ->
                out.add(new Recorded(sha256(buf, off, len), len)));
        assertEquals(content.length, total, "chunker must report total bytes read");
        assertEquals(content.length, out.stream().mapToInt(Recorded::len).sum(),
                "chunk lengths must sum to the input size");
        return out;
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

    private static byte[] content(int size) {
        byte[] b = new byte[size];
        new Random(42).nextBytes(b);
        return b;
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, CHUNK - 1, CHUNK, CHUNK + 1, 2 * CHUNK, 3 * CHUNK + 7})
    @DisplayName("chunk count and per-chunk lengths follow the fixed size exactly")
    void splitsAtFixedOffsets(int size) throws IOException {
        byte[] content = content(size);
        List<Recorded> chunks = split(content, CHUNK, new ByteArrayInputStream(content));

        int expectedCount = (size + CHUNK - 1) / CHUNK;   // ceil; 0 for an empty stream
        assertEquals(expectedCount, chunks.size());
        for (int i = 0; i < chunks.size(); i++) {
            int expectedLen = (i == chunks.size() - 1) ? size - i * CHUNK : CHUNK;
            assertEquals(expectedLen, chunks.get(i).len(), "length of chunk " + i);
        }
    }

    @Test
    @DisplayName("an empty stream produces no chunks at all, not one empty chunk")
    void emptyStreamProducesNoChunks() throws IOException {
        assertEquals(List.of(), split(new byte[0], CHUNK, new ByteArrayInputStream(new byte[0])));
    }

    /**
     * The regression test for using read() instead of readNBytes(): a stream that dribbles one
     * byte per call stands in for what Tomcat actually does with a chunked request body. With
     * read(), boundaries would follow the dribble and every hash would differ.
     */
    @Test
    @DisplayName("boundaries are identical for a stream that returns 1 byte per read()")
    void boundariesSurviveDribblingStream() throws IOException {
        byte[] content = content(3 * CHUNK + 7);

        List<Recorded> whole = split(content, CHUNK, new ByteArrayInputStream(content));
        List<Recorded> dribbled = split(content, CHUNK, new DribblingInputStream(content, 1));

        assertEquals(whole, dribbled);
        assertEquals(4, whole.size());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 7, 511, 1023, 1025, 4096})
    @DisplayName("boundaries are independent of the read granularity, whatever it is")
    void boundariesAreIndependentOfReadGranularity(int granularity) throws IOException {
        byte[] content = content(5 * CHUNK + 3);
        assertEquals(split(content, CHUNK, new ByteArrayInputStream(content)),
                split(content, CHUNK, new DribblingInputStream(content, granularity)));
    }

    @Test
    @DisplayName("a mid-stream read() returning 0 without EOF does not truncate the object")
    void toleratesZeroLengthReadBeforeEof() throws IOException {
        byte[] content = content(2 * CHUNK + 5);
        // readNBytes loops internally on a 0 return, so this must be indistinguishable.
        assertEquals(split(content, CHUNK, new ByteArrayInputStream(content)),
                split(content, CHUNK, new StallingInputStream(content)));
    }

    @Test
    @DisplayName("identical chunks hash identically, so dedup has something to collapse")
    void repeatedContentYieldsRepeatedHashes() throws IOException {
        List<Recorded> chunks = split(new byte[3 * CHUNK], CHUNK, new ByteArrayInputStream(new byte[3 * CHUNK]));

        assertEquals(3, chunks.size());
        assertEquals(1, chunks.stream().map(Recorded::hash).distinct().count());
    }

    @Test
    @DisplayName("chunks concatenate back to the original bytes in order")
    void chunksReassembleToTheOriginal() throws IOException {
        byte[] content = content(3 * CHUNK + 7);
        ByteArrayOutputStream reassembled = new ByteArrayOutputStream();

        new FixedSizeChunker(CHUNK).chunk(new ByteArrayInputStream(content),
                (buf, off, len) -> reassembled.write(buf, off, len));

        assertArrayEquals(content, reassembled.toByteArray());
    }

    @Test
    @DisplayName("the same buffer instance is handed to every chunk")
    void reusesOneBuffer() throws IOException {
        byte[] content = content(3 * CHUNK);
        List<byte[]> seen = new ArrayList<>();

        new FixedSizeChunker(CHUNK).chunk(new ByteArrayInputStream(content),
                (buf, off, len) -> seen.add(buf));

        assertEquals(3, seen.size());
        assertTrue(seen.get(0) == seen.get(1) && seen.get(1) == seen.get(2),
                "chunker should allocate one buffer, not one per chunk");
    }

    @Test
    @DisplayName("a non-positive chunk size is rejected at construction")
    void rejectsNonPositiveChunkSize() {
        assertThrows(IllegalArgumentException.class, () -> new FixedSizeChunker(0));
        assertThrows(IllegalArgumentException.class, () -> new FixedSizeChunker(-1));
    }

    @Test
    @DisplayName("an IOException from the sink propagates instead of being swallowed")
    void sinkFailurePropagates() {
        byte[] content = content(2 * CHUNK);
        assertThrows(IOException.class, () -> new FixedSizeChunker(CHUNK)
                .chunk(new ByteArrayInputStream(content), (buf, off, len) -> {
                    throw new IOException("sink failed");
                }));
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

    /** Returns 0 once mid-stream before continuing, which read() is permitted to do. */
    private static final class StallingInputStream extends InputStream {
        private final byte[] content;
        private int pos;
        private boolean stalled;

        StallingInputStream(byte[] content) {
            this.content = content;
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
            if (!stalled && pos > 0) {
                stalled = true;
                return 0;
            }
            int n = Math.min(len, content.length - pos);
            System.arraycopy(content, pos, b, off, n);
            pos += n;
            return n;
        }
    }
}
