package com.deepstorage.chunk.service;

/**
 * An upload whose bytes do not hash to the digest the client declared for them. Raised after the
 * last byte and before the commit, so the upload is unwound and nothing becomes visible.
 */
public class DigestMismatchException extends RuntimeException {

    /** Which digest disagreed: {@code "md5"} or {@code "sha256"}. */
    private final String algorithm;

    DigestMismatchException(String algorithm, String expected, String actual) {
        super("The uploaded bytes have " + algorithm + " " + actual + ", but " + expected + " was declared");
        this.algorithm = algorithm;
    }

    public String algorithm() {
        return algorithm;
    }
}
