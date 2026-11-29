package com.deepstorage.chunk.service;

import java.time.Instant;
import java.util.List;

/**
 * The outcome of one integrity scrub.
 *
 * <p>The hash and key lists are capped at {@link IntegrityScrubber#REPORT_LIMIT} entries each so
 * the report stays a reasonable size on a badly damaged store; the counts are always exact.
 *
 * @param chunksChecked    distinct committed chunks examined
 * @param bytesVerified    bytes read and hashed
 * @param missing          committed chunks whose blob does not exist (dangling references)
 * @param corrupt          committed chunks whose blob failed its hash, now quarantined
 * @param affectedObjects  objects referencing at least one missing or corrupt chunk; these fail
 *                         to read until the chunk's content is uploaded again
 * @param failures         chunks that could not be checked; logged individually
 */
public record ScrubReport(
        Status status,
        String reason,
        long chunksChecked,
        long bytesVerified,
        long missingCount,
        List<String> missing,
        long corruptCount,
        List<String> corrupt,
        long affectedObjectCount,
        List<String> affectedObjects,
        long failures,
        Instant startedAt,
        long tookMillis) {

    public enum Status { COMPLETED, SKIPPED }

    public ScrubReport {
        missing = List.copyOf(missing);
        corrupt = List.copyOf(corrupt);
        affectedObjects = List.copyOf(affectedObjects);
    }

    static ScrubReport skipped(String reason, Instant at) {
        return new ScrubReport(Status.SKIPPED, reason, 0, 0, 0, List.of(), 0, List.of(), 0, List.of(), 0, at, 0);
    }

    public boolean healthy() {
        return missingCount == 0 && corruptCount == 0;
    }
}
