package com.weather.config;

import java.util.Objects;

/**
 * Immutable configuration for {@code ParquetArchiver}.
 */
public record ParquetArchiverConfig(
        String baseOutputPath,
        int batchSize,
        int flushIntervalSecs,
        int flushWorkers,
        int flushQueueCapacity,
        int rowGroupSizeBytes,
        int pageSizeBytes) {

    public ParquetArchiverConfig {
        Objects.requireNonNull(baseOutputPath, "baseOutputPath must not be null");
        if (baseOutputPath.isBlank()) {
            throw new IllegalArgumentException("baseOutputPath must not be blank");
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        if (flushIntervalSecs <= 0) {
            throw new IllegalArgumentException("flushIntervalSecs must be positive");
        }
        if (flushWorkers <= 0) {
            throw new IllegalArgumentException("flushWorkers must be positive");
        }
        if (flushQueueCapacity <= 0) {
            throw new IllegalArgumentException("flushQueueCapacity must be positive");
        }
        if (rowGroupSizeBytes <= 0) {
            throw new IllegalArgumentException("rowGroupSizeBytes must be positive");
        }
        if (pageSizeBytes <= 0) {
            throw new IllegalArgumentException("pageSizeBytes must be positive");
        }
    }
}

