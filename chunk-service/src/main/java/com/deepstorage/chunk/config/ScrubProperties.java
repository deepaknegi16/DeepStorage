package com.deepstorage.chunk.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.unit.DataSize;

import java.time.Duration;

/**
 * @param enabled      run the integrity scrub on its schedule
 * @param initialDelay delay before the first scheduled scrub after startup
 * @param interval     delay between the end of one scheduled scrub and the start of the next
 * @param maxReadRate  ceiling on how fast the scrub reads blobs, per second, so that re-reading
 *                     every blob on disk does not starve foreground reads and writes of I/O.
 *                     Zero removes the ceiling
 */
@ConfigurationProperties(prefix = "deepstorage.scrub")
public record ScrubProperties(Boolean enabled, Duration initialDelay, Duration interval, DataSize maxReadRate) {

    public ScrubProperties {
        if (enabled == null) {
            enabled = true;
        }
        if (initialDelay == null) {
            initialDelay = Duration.ofHours(1);
        }
        if (interval == null) {
            interval = Duration.ofHours(24);
        }
        if (maxReadRate == null) {
            maxReadRate = DataSize.ofMegabytes(64);
        }
        if (maxReadRate.isNegative()) {
            throw new IllegalArgumentException("deepstorage.scrub.max-read-rate must not be negative");
        }
    }
}
