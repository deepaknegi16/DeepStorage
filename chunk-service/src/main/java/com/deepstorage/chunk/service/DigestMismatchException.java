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

    /**
     * Throws unless the stored digests are the declared ones.
     *
     * @param expectedSha256 hex, or null for no check
     * @param expectedMd5    hex, or null for no check
     */
    static void check(String expectedSha256, String sha256, String expectedMd5, String md5) {
        if (expectedSha256 != null && !expectedSha256.equalsIgnoreCase(sha256)) {
            throw new DigestMismatchException("sha256", expectedSha256, sha256);
        }
        if (expectedMd5 != null && !expectedMd5.equalsIgnoreCase(md5)) {
            throw new DigestMismatchException("md5", expectedMd5, md5);
        }
    }

    public String algorithm() {
        return algorithm;
    }
}
