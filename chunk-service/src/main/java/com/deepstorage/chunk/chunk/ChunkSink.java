package com.deepstorage.chunk.chunk;

import java.io.IOException;

/**
 * Receives chunks as they are produced.
 *
 * <p>Push-based on purpose. A pull-based API returning {@code byte[]} or an
 * {@code Iterator<byte[]>} would force the chunker to allocate a fresh array per chunk, so at
 * 4 MiB a chunk that is the difference between a flat allocation profile and one proportional
 * to object size.
 */
@FunctionalInterface
public interface ChunkSink {

    /**
     * Consumes exactly {@code len} bytes of {@code buf} starting at {@code off}.
     *
     * <p><strong>{@code buf} is reused by the chunker and its contents are invalid as soon as
     * this method returns.</strong> Implementations must finish with the bytes before
     * returning: do not store the reference, wrap it in a stream that outlives the call, or
     * hand it to another thread or a parallel stream.
     */
    void accept(byte[] buf, int off, int len) throws IOException;
}
