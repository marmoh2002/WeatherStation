package com.weather.config;

import java.nio.file.Path;
import java.util.Objects;

/**
 * Immutable configuration for {@code BitCaskStore} and {@code SegmentFile}.
 * Injecting this record lets tests and JMH benchmarks configure storage behavior without mutating env vars.
 */
public record BitCaskConfig(
        Path storeDirectory,
        long maxSegmentSizeBytes,
        int diskFlushThreshold,
        int hintFlushThreshold,
        long compactionIntervalMins,
        FsyncMode fsyncMode) {

    public BitCaskConfig {
        Objects.requireNonNull(storeDirectory, "storeDirectory must not be null");
        if (maxSegmentSizeBytes <= 0) {
            throw new IllegalArgumentException("maxSegmentSizeBytes must be positive");
        }
        if (diskFlushThreshold <= 0) {
            throw new IllegalArgumentException("diskFlushThreshold must be positive");
        }
        if (hintFlushThreshold <= 0) {
            throw new IllegalArgumentException("hintFlushThreshold must be positive");
        }
        if (compactionIntervalMins <= 0) {
            throw new IllegalArgumentException("compactionIntervalMins must be positive");
        }
        fsyncMode = fsyncMode != null ? fsyncMode : FsyncMode.BUFFERED;
    }
}

