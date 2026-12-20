package com.deepstorage.chunk.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * @param expireAfter  how long an upload may go without a part being stored before it is aborted
 *                     and its parts reclaimed. Measured from the last activity, not from creation,
 *                     so a slow upload that keeps making progress is never cut off
 * @param reapInterval delay between the end of one expiry pass and the start of the next
 * @param reapInitialDelay delay before the first expiry pass after startup
 */
@ConfigurationProperties(prefix = "deepstorage.multipart")
public record MultipartProperties(Duration expireAfter, Duration reapInterval, Duration reapInitialDelay) {

    public MultipartProperties {
        if (expireAfter == null) {
            expireAfter = Duration.ofDays(7);
        }
        if (reapInterval == null) {
            reapInterval = Duration.ofHours(1);
        }
        if (reapInitialDelay == null) {
            reapInitialDelay = Duration.ofMinutes(10);
        }
        if (expireAfter.isNegative() || expireAfter.isZero()) {
            throw new IllegalArgumentException("deepstorage.multipart.expire-after must be positive");
        }
    }
}
