package com.deepstorage.common.api;

import java.nio.charset.StandardCharsets;

/**
 * Normalisation and validation of object keys. Pure functions, no Spring, no I/O.
 *
 * <p>Keys are slash-separated and may nest arbitrarily ({@code docs/2026/report.bin}). The
 * public routes capture them with {@code {*key}}, which under Spring's {@code PathPattern}
 * yields a <em>leading slash</em> ({@code /objects/docs/a.bin} &rarr; {@code "/docs/a.bin"}),
 * so every inbound key goes through {@link #normalize(String)} before anything else touches it.
 *
 * <p>Rejected: empty keys, {@code .} and {@code ..} segments, empty segments (a {@code //} run,
 * a leading slash after normalisation, or more than one trailing slash), control characters, and
 * keys over {@value #MAX_KEY_BYTES} UTF-8 bytes. A single trailing slash is allowed: it is how S3
 * clients represent a folder.
 * Path traversal cannot reach the filesystem in any case &mdash; blobs are addressed by hash,
 * never by key &mdash; but a key that normalises to something other than itself would break the
 * KV store's identity, so it is refused rather than silently rewritten.
 *
 * <p>Keys containing a percent-encoded slash ({@code %2F}) are not supported: Tomcat rejects
 * those paths with 400 before the request reaches a handler, and relaxing that setting is not
 * worth the request-smuggling surface.
 */
public final class ObjectKeys {

    /** Matches S3's key length limit. */
    public static final int MAX_KEY_BYTES = 1024;

    private ObjectKeys() {
    }

    /**
     * Strips the leading slash a {@code {*key}} capture adds and validates the result.
     *
     * @param captured the raw path-variable value, with or without a leading slash
     * @return the canonical key
     * @throws InvalidObjectKeyException if the key is unusable
     */
    public static String normalize(String captured) {
        if (captured == null) {
            throw new InvalidObjectKeyException("key is required");
        }
        String key = captured.startsWith("/") ? captured.substring(1) : captured;
        validate(key);
        return key;
    }

    /** Validates an already-normalised key. */
    public static void validate(String key) {
        if (key == null || key.isEmpty()) {
            throw new InvalidObjectKeyException("key must not be empty");
        }
        int bytes = key.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > MAX_KEY_BYTES) {
            throw new InvalidObjectKeyException(
                    "key must be at most " + MAX_KEY_BYTES + " UTF-8 bytes, was " + bytes);
        }
        for (int i = 0; i < key.length(); i++) {
            char c = key.charAt(i);
            // Covers NUL, newlines, and the DEL/C1 range: these would corrupt header and log
            // framing long before they became a storage problem.
            if (c < 0x20 || (c >= 0x7F && c <= 0x9F)) {
                throw new InvalidObjectKeyException(
                        "key must not contain control characters (found U+%04X at index %d)"
                                .formatted((int) c, i));
            }
        }
        // One trailing slash is allowed: "photos/" is a folder marker, the zero-byte object S3
        // clients create for an empty folder. Any other empty segment is refused; -1 keeps
        // trailing empty segments, so "a//" and "a//b" are both caught here.
        String body = key.endsWith("/") ? key.substring(0, key.length() - 1) : key;
        for (String segment : body.split("/", -1)) {
            if (segment.isEmpty()) {
                throw new InvalidObjectKeyException("key must not contain an empty path segment: " + key);
            }
            if (segment.equals(".") || segment.equals("..")) {
                throw new InvalidObjectKeyException("key must not contain '.' or '..' segments: " + key);
            }
        }
    }

    /** Thrown for a syntactically unusable key; mapped to 400 by each service's handler. */
    public static class InvalidObjectKeyException extends RuntimeException {
        public InvalidObjectKeyException(String message) {
            super(message);
        }
    }
}
