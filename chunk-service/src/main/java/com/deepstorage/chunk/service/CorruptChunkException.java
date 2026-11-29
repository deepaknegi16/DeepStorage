package com.deepstorage.chunk.service;

import java.io.IOException;

/**
 * A chunk's stored bytes do not hash to the hash it is stored under.
 *
 * <p>Thrown mid-response, after headers and possibly some of the bad chunk have been sent, so it
 * cannot become an error status. It aborts the response instead: {@code Content-Length} has
 * already been declared, so the client sees a body that ends early and treats the download as
 * failed rather than accepting corrupt bytes as complete.
 */
public class CorruptChunkException extends IOException {

    private final String hash;

    public CorruptChunkException(String key, String hash, String actual) {
        super("chunk " + hash + " of " + key + " is corrupt: its bytes hash to " + actual);
        this.hash = hash;
    }

    public String hash() {
        return hash;
    }
}
