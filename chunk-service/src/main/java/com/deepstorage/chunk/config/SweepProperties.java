package com.deepstorage.chunk.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * @param enabled      run the orphan sweep at all. Even when true it never runs against the
 *                     in-memory metadata engine, where every blob is unreferenced after a restart
 * @param interval     delay between the end of one scheduled sweep and the start of the next
 * @param initialDelay delay before the first scheduled sweep after startup
 * @param stagingGrace how old a staging file must be before the sweep removes it. A younger one
 *                     may belong to a write in progress; removing it would fail that upload
 */
@ConfigurationProperties(prefix = "deepstorage.sweep")
public record SweepProperties(Boolean enabled, Duration interval, Duration initialDelay, Duration stagingGrace) {

    public SweepProperties {
        if (enabled == null) {
            enabled = true;
        }
        if (interval == null) {
            interval = Duration.ofHours(1);
        }
        if (initialDelay == null) {
            initialDelay = Duration.ofMinutes(5);
        }
        if (stagingGrace == null) {
            stagingGrace = Duration.ofMinutes(15);
        }
        if (stagingGrace.isNegative()) {
            throw new IllegalArgumentException("deepstorage.sweep.staging-grace must not be negative");
        }
    }
}
