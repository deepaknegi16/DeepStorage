package com.deepstorage.chunk.web;

/**
 * What a {@code Range} request asks of an object, decided per RFC 9110 §14.
 *
 * <p>Only a single byte range is served as {@code 206}. Anything else that is not unsatisfiable
 * is answered with the whole object, which the RFC permits: a server may ignore {@code Range},
 * and must ignore one it cannot parse. In particular, multiple ranges are not served as
 * {@code multipart/byteranges}; that format exists mostly for clients that could equally make
 * several requests, and it would complicate the streaming path for little gain.
 */
sealed interface RangeRequest {

    /** Serve the whole object with {@code 200}. */
    record Full() implements RangeRequest {
    }

    /** Serve bytes {@code first..last} inclusive with {@code 206}. */
    record Partial(long first, long last) implements RangeRequest {
        long length() {
            return last - first + 1;
        }

        String contentRange(long size) {
            return "bytes " + first + "-" + last + "/" + size;
        }
    }

    /** Answer {@code 416} with {@code Content-Range: bytes *}{@code /size}. */
    record Unsatisfiable() implements RangeRequest {
        static String contentRange(long size) {
            return "bytes */" + size;
        }
    }

    RangeRequest FULL = new Full();

    /**
     * @param range   the {@code Range} header, or null
     * @param ifRange the {@code If-Range} header, or null
     * @param etag    the object's current ETag header value, quotes included
     * @param size    the object's length in bytes
     */
    static RangeRequest decide(String range, String ifRange, String etag, long size) {
        if (range == null) {
            return FULL;
        }
        // If-Range: serve the range only if the client's copy is still current. Compared as a
        // strong validator, so a weak tag or an HTTP-date (Last-Modified has one-second
        // resolution, too coarse to be strong) means "send the whole thing".
        if (ifRange != null && !ifRange.strip().equals(etag)) {
            return FULL;
        }
        String spec = range.strip();
        int eq = spec.indexOf('=');
        if (eq < 0 || !spec.substring(0, eq).strip().equalsIgnoreCase("bytes")) {
            return FULL;   // a unit we do not support
        }
        String set = spec.substring(eq + 1).strip();
        if (set.isEmpty() || set.indexOf(',') >= 0) {
            return FULL;   // malformed, or several ranges
        }
        int dash = set.indexOf('-');
        if (dash < 0) {
            return FULL;
        }
        String firstText = set.substring(0, dash).strip();
        String lastText = set.substring(dash + 1).strip();

        if (firstText.isEmpty()) {
            // Suffix range "-n": the last n bytes.
            long suffix = parse(lastText);
            if (suffix < 0) {
                return FULL;
            }
            if (suffix == 0 || size == 0) {
                return new Unsatisfiable();
            }
            return new Partial(Math.max(0, size - suffix), size - 1);
        }

        long first = parse(firstText);
        if (first < 0) {
            return FULL;
        }
        long last;
        if (lastText.isEmpty()) {
            last = size - 1;   // "a-": to the end
        } else {
            last = parse(lastText);
            if (last < 0 || last < first) {
                return FULL;   // invalid, so ignored rather than refused
            }
        }
        if (first >= size) {
            return new Unsatisfiable();
        }
        return new Partial(first, Math.min(last, size - 1));
    }

    /**
     * A non-negative decimal, saturating at {@link Long#MAX_VALUE} so that an absurd position is
     * still compared correctly; -1 if the text is not digits.
     */
    private static long parse(String digits) {
        if (digits.isEmpty()) {
            return -1;
        }
        long value = 0;
        for (int i = 0; i < digits.length(); i++) {
            char c = digits.charAt(i);
            if (c < '0' || c > '9') {
                return -1;
            }
            int d = c - '0';
            value = value > (Long.MAX_VALUE - d) / 10 ? Long.MAX_VALUE : value * 10 + d;
        }
        return value;
    }
}
