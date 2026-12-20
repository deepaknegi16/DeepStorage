package com.deepstorage.chunk.service;

/**
 * A completion that names parts the upload cannot supply: one never uploaded, one whose ETag
 * does not match what is stored, or a list out of order.
 */
public class InvalidPartException extends IllegalArgumentException {

    private final int partNumber;

    InvalidPartException(int partNumber, String message) {
        super(message);
        this.partNumber = partNumber;
    }

    /** The offending part, or 0 when the problem is with the list as a whole. */
    public int partNumber() {
        return partNumber;
    }
}
