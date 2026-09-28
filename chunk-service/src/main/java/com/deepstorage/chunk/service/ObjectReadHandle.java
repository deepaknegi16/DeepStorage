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
    void writeTo(OutputStream out) throws IOException;

    @Override
    void close();
}
