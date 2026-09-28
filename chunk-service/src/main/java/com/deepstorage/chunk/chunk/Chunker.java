package com.deepstorage.chunk.chunk;

import java.io.IOException;
import java.io.InputStream;

/**
 * Splits a byte stream into chunks. The seam for swapping fixed-size splitting for a
 * content-defined (rolling-hash) strategy without touching the upload path.
 */
public interface Chunker {

    /**
     * Reads {@code in} to EOF, invoking {@code sink} once per chunk in stream order.
     *
     * <p>A zero-length stream produces no chunks at all &mdash; it must not produce one
     * zero-length chunk, which would create a blob for the empty string that nothing ever
     * releases.
     *
     * @return total bytes read
     */
    long chunk(InputStream in, ChunkSink sink) throws IOException;
}
