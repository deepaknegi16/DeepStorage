package com.deepstorage.chunk.chunk;

import java.io.IOException;
import java.io.InputStream;

/**
 * Splits at fixed byte offsets.
 *
 * <p>Boundaries depend only on the byte offset, so the same content always yields the same
 * chunk hashes and content-addressed dedup works. The trade-off is that inserting bytes near
 * the start of an object shifts every later boundary, so an edited object re-chunks almost
 * entirely; content-defined chunking is the fix when that matters.
 */
public final class FixedSizeChunker implements Chunker {

    private final int chunkSize;

    public FixedSizeChunker(int chunkSize) {
        if (chunkSize <= 0) {
            throw new IllegalArgumentException("chunkSize must be positive, was " + chunkSize);
        }
        this.chunkSize = chunkSize;
    }

    public int chunkSize() {
        return chunkSize;
    }

    @Override
    public long chunk(InputStream in, ChunkSink sink) throws IOException {
        byte[] buf = new byte[chunkSize];
        long total = 0;
        while (true) {
            // readNBytes, never read: read() may legally return fewer bytes than requested
            // while the stream is still open, and over HTTP it routinely does (Tomcat tends to
            // hand back one transfer chunk per call). Sizing chunks by whatever read() happened
            // to return would make boundaries a function of network packetisation, so the same
            // bytes uploaded twice would hash differently and dedup would silently do nothing.
            // readNBytes blocks until the buffer is full or EOF, so a short return means EOF.
            int n = in.readNBytes(buf, 0, chunkSize);
            if (n == 0) {
                return total;
            }
            sink.accept(buf, 0, n);
            total += n;
            if (n < chunkSize) {
                return total;
            }
        }
    }
}
