package com.deepstorage.chunk.chunk;

import java.io.IOException;
import java.io.InputStream;

/**
 * Splits where the content says to: FastCDC (Xia et al., USENIX ATC 2016), a Gear rolling hash
 * with normalized chunking.
 *
 * <h2>Why</h2>
 * {@link FixedSizeChunker} cuts at fixed offsets, so inserting one byte near the start of an
 * object shifts every later boundary and the edited object shares almost no chunks with the
 * original. Here a boundary is wherever the hash of the bytes just before it matches a mask, so
 * an edit moves only the boundaries near it; the chunks after the next unchanged boundary are
 * byte-identical to before and dedup against the original's blobs.
 *
 * <h2>How</h2>
 * The Gear hash is {@code h = (h << 1) + GEAR[byte]}: after 64 steps a byte has shifted out, so
 * {@code h} depends only on the last 64 bytes, at one shift and one add per byte. For each chunk:
 * <ul>
 *   <li>the first {@code min} bytes are not hashed at all (cut-point skipping, which also
 *       guarantees the minimum);</li>
 *   <li>from {@code min} to {@code avg} a cut needs {@code (h & maskS) == 0}, with
 *       {@code maskS} two bits stricter than the average implies;</li>
 *   <li>from {@code avg} to {@code max} a cut needs {@code (h & maskL) == 0}, two bits looser;</li>
 *   <li>at {@code max} the chunk is cut regardless.</li>
 * </ul>
 * The stricter-then-looser masks (normalization level 2 in the paper) pull chunk sizes towards
 * {@code avg} instead of the long exponential tail a single mask gives, which keeps the number of
 * forced cuts at {@code max} small. Masks use the hash's high bits, the ones that have mixed the
 * most bytes.
 *
 * <h2>What must never change</h2>
 * {@link #GEAR}, the masks and the size bounds decide every boundary. Changing any of them does
 * not corrupt anything &mdash; each object records its own chunk list &mdash; but new uploads would stop
 * deduplicating against everything already stored. Treat them like an on-disk format.
 *
 * <h2>Memory and determinism</h2>
 * One buffer of {@code max} bytes per call, as for {@link FixedSizeChunker}, so configuring
 * {@code max} to the fixed chunk size keeps upload memory unchanged. The buffer is refilled with
 * {@code readNBytes}, so a boundary depends only on the bytes, never on how the network happened
 * to deliver them.
 */
public final class ContentDefinedChunker implements Chunker {

    /**
     * 256 pseudo-random 64-bit values from SplitMix64 with a fixed seed. Generated rather than
     * listed so it is reproducible from this one line; see the class notes on why it is frozen.
     */
    private static final long[] GEAR = gearTable(0x6465_6570_5374_6f72L);   // "deepStor"

    private final int min;
    private final int avg;
    private final int max;
    private final long maskS;
    private final long maskL;

    /**
     * @param min minimum chunk length, except for the last chunk of a stream
     * @param avg target average; a power of two, since it sets the mask width
     * @param max maximum chunk length, and the size of the one buffer allocated per call
     */
    public ContentDefinedChunker(int min, int avg, int max) {
        if (min <= 0 || min >= avg || avg >= max) {
            throw new IllegalArgumentException("need 0 < min < avg < max, got " + min + "/" + avg + "/" + max);
        }
        if (Integer.bitCount(avg) != 1) {
            throw new IllegalArgumentException("avg must be a power of two, got " + avg);
        }
        int bits = Integer.numberOfTrailingZeros(avg);
        if (bits < 4) {
            throw new IllegalArgumentException("avg must be at least 16 bytes, got " + avg);
        }
        this.min = min;
        this.avg = avg;
        this.max = max;
        this.maskS = highBits(bits + 2);
        this.maskL = highBits(bits - 2);
    }

    /**
     * The bounds used when {@code deepstorage.storage.chunk-size} is taken as the maximum:
     * min = max/8, avg = max/2. Keeps the upload buffer at {@code maxChunkSize}.
     */
    public static ContentDefinedChunker forMaxChunkSize(int maxChunkSize) {
        if (Integer.bitCount(maxChunkSize) != 1) {
            throw new IllegalArgumentException(
                    "content-defined chunking needs a power-of-two chunk size, got " + maxChunkSize);
        }
        return new ContentDefinedChunker(maxChunkSize / 8, maxChunkSize / 2, maxChunkSize);
    }

    public int min() {
        return min;
    }

    public int avg() {
        return avg;
    }

    public int max() {
        return max;
    }

    @Override
    public long chunk(InputStream in, ChunkSink sink) throws IOException {
        byte[] buf = new byte[max];
        int filled = 0;
        boolean eof = false;
        long total = 0;
        while (true) {
            if (!eof) {
                // Always top the buffer up to max before looking for a cut, so the decision sees
                // the same bytes however the stream delivers them. A short readNBytes means EOF.
                int n = in.readNBytes(buf, filled, max - filled);
                filled += n;
                eof = filled < max;
            }
            if (filled == 0) {
                return total;
            }
            int cut = cutPoint(buf, filled);
            sink.accept(buf, 0, cut);
            total += cut;
            // Slide the unconsumed tail to the front. At most max bytes per chunk, and memmove
            // speed, against a 4 MiB fsync on the write side.
            System.arraycopy(buf, cut, buf, 0, filled - cut);
            filled -= cut;
        }
    }

    /**
     * The length of the chunk starting at {@code buf[0]}, given {@code n} available bytes. {@code n}
     * is {@code max} unless the stream has ended, in which case an uncut remainder is the last
     * chunk.
     */
    int cutPoint(byte[] buf, int n) {
        if (n <= min) {
            return n;
        }
        int limit = Math.min(n, max);
        int normal = Math.min(limit, avg);
        long h = 0;
        int i = min;
        for (; i < normal; i++) {
            h = (h << 1) + GEAR[buf[i] & 0xFF];
            if ((h & maskS) == 0) {
                return i + 1;
            }
        }
        for (; i < limit; i++) {
            h = (h << 1) + GEAR[buf[i] & 0xFF];
            if ((h & maskL) == 0) {
                return i + 1;
            }
        }
        return limit;
    }

    private static long highBits(int count) {
        return count == 0 ? 0 : -1L << (64 - count);
    }

    private static long[] gearTable(long seed) {
        long[] table = new long[256];
        long state = seed;
        for (int i = 0; i < table.length; i++) {
            state += 0x9E37_79B9_7F4A_7C15L;
            long z = state;
            z = (z ^ (z >>> 30)) * 0xBF58_476D_1CE4_E5B9L;
            z = (z ^ (z >>> 27)) * 0x94D0_49BB_1331_11EBL;
            table[i] = z ^ (z >>> 31);
        }
        return table;
    }
}
