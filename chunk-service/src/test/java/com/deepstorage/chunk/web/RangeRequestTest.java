package com.deepstorage.chunk.web;

import com.deepstorage.chunk.web.RangeRequest.Full;
import com.deepstorage.chunk.web.RangeRequest.Partial;
import com.deepstorage.chunk.web.RangeRequest.Unsatisfiable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/** RFC 9110 §14 byte-range decisions, for a 1000-byte object unless a test says otherwise. */
class RangeRequestTest {

    private static final String ETAG = "\"sha256:abc\"";
    private static final long SIZE = 1000;

    private static RangeRequest decide(String range) {
        return RangeRequest.decide(range, null, ETAG, SIZE);
    }

    @ParameterizedTest(name = "{0} -> {1}-{2}")
    @CsvSource(delimiter = '|', value = {
            "bytes=0-0       | 0   | 0",
            "bytes=0-499     | 0   | 499",
            "bytes=500-999   | 500 | 999",
            "bytes=500-      | 500 | 999",
            "bytes=-1        | 999 | 999",
            "bytes=-500      | 500 | 999",
            "bytes=900-5000  | 900 | 999",      // a last position past the end is clamped
            "bytes=-5000     | 0   | 999",      // a suffix longer than the object is the whole of it
            "bytes=999-999   | 999 | 999",
            "BYTES=10-20     | 10  | 20",       // the unit is case-insensitive
            "bytes = 10 - 20 | 10  | 20",       // optional whitespace
            "bytes=0-99999999999999999999999 | 0 | 999",   // saturates rather than overflowing
    })
    void satisfiableSingleRanges(String range, long first, long last) {
        assertEquals(new Partial(first, last), decide(range.strip()));
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"bytes=1000-", "bytes=1000-2000", "bytes=-0", "bytes=99999999999999999999-"})
    @DisplayName("a range starting at or past the end, or an empty suffix, is unsatisfiable")
    void unsatisfiable(String range) {
        assertInstanceOf(Unsatisfiable.class, decide(range));
    }

    @ParameterizedTest(name = "\"{0}\"")
    @ValueSource(strings = {
            "bytes=0-1,5-9",     // several ranges: served whole, not as multipart
            "bytes=500-100",     // last before first is invalid, so ignored
            "items=0-10",        // an unknown unit
            "bytes=",            // empty set
            "bytes=abc",
            "bytes=1-x",
            "bytes=-",
            "0-10",              // no unit at all
            "bytes=+1-5",
    })
    @DisplayName("a range that cannot be served as a single part is ignored, so the whole object is sent")
    void ignoredRanges(String range) {
        assertInstanceOf(Full.class, decide(range));
    }

    @Test
    @DisplayName("no Range header means the whole object")
    void noRange() {
        assertInstanceOf(Full.class, decide(null));
    }

    @Test
    @DisplayName("an empty object can satisfy no range")
    void emptyObject() {
        assertInstanceOf(Unsatisfiable.class, RangeRequest.decide("bytes=0-", null, ETAG, 0));
        assertInstanceOf(Unsatisfiable.class, RangeRequest.decide("bytes=-5", null, ETAG, 0));
    }

    @Test
    @DisplayName("If-Range with the current ETag serves the range")
    void ifRangeMatches() {
        assertEquals(new Partial(0, 9), RangeRequest.decide("bytes=0-9", ETAG, ETAG, SIZE));
    }

    /**
     * The point of If-Range: a client resuming a download of a version that has since been
     * overwritten must get the new version whole, not a range of it spliced onto the old bytes.
     */
    @ParameterizedTest(name = "If-Range: {0}")
    @ValueSource(strings = {"\"sha256:old\"", "W/\"sha256:abc\"", "Sat, 28 Nov 2026 10:00:00 GMT"})
    @DisplayName("If-Range with a stale tag, a weak tag or a date serves the whole object")
    void ifRangeStale(String ifRange) {
        assertInstanceOf(Full.class, RangeRequest.decide("bytes=0-9", ifRange, ETAG, SIZE));
    }

    @Test
    @DisplayName("Content-Range values are formatted per the RFC")
    void contentRangeFormat() {
        assertEquals("bytes 10-19/1000", new Partial(10, 19).contentRange(1000));
        assertEquals(10, new Partial(10, 19).length());
        assertEquals("bytes */1000", Unsatisfiable.contentRange(1000));
    }
}
