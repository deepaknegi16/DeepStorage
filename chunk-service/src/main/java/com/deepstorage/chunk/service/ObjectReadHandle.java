package com.deepstorage.chunk.service;

import com.deepstorage.common.api.ObjectMetadata;

import java.io.IOException;
import java.io.OutputStream;

/**
 * An open read of one object: its metadata, plus the right to stream its chunks.
 *
 * <p>Holding a handle pins every chunk the object references, so a concurrent delete cannot
 * unlink a blob the stream has not reached yet. {@link #close()} drops the pins, so a handle
 * must always be used in try-with-resources &mdash; leaking one leaks blobs.
 *
 * <p>The handle exists so the service never touches the servlet API: the controller decides
 * what to do with headers and where the bytes go.
 */
public interface ObjectReadHandle extends AutoCloseable {

    ObjectMetadata metadata();

    /** Streams the object's chunks in order. Writes exactly {@code metadata().size()} bytes. */
    default void writeTo(OutputStream out) throws IOException {
        writeRange(out, 0, metadata().size());
    }

    /**
     * Streams {@code length} bytes of the object starting at byte {@code offset}.
     *
     * <p>Chunks wholly before {@code offset} are skipped by length alone, without being opened,
     * and the first chunk read is entered by seeking. So a range costs I/O proportional to its
     * own length, plus one {@code stat} per chunk skipped.
     *
     * @throws IllegalArgumentException unless {@code 0 <= offset}, {@code 0 <= length} and
     *                                  {@code offset + length <= metadata().size()}
     */
    void writeRange(OutputStream out, long offset, long length) throws IOException;

    @Override
    void close();
}
