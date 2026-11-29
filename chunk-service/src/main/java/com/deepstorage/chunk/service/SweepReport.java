package com.deepstorage.chunk.service;

import java.time.Instant;

/**
 * The outcome of one orphan sweep.
 *
 * @param status          whether the sweep ran
 * @param reason          why it was skipped; null when it completed
 * @param blobsScanned    blobs found on disk
 * @param blobsReclaimed  blobs that nothing referenced, now unlinked
 * @param blobsKept       blobs still referenced by a committed object or an in-flight pin
 * @param failures        blobs that could not be checked or unlinked; logged individually
 * @param stagingRemoved  stale staging files removed
 */
public record SweepReport(
        Status status,
        String reason,
        long blobsScanned,
        long blobsReclaimed,
        long blobsKept,
        long failures,
        int stagingRemoved,
        Instant startedAt,
        long tookMillis) {

    public enum Status { COMPLETED, SKIPPED }

    static SweepReport skipped(String reason, Instant at) {
        return new SweepReport(Status.SKIPPED, reason, 0, 0, 0, 0, 0, at, 0);
    }
}
