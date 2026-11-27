package com.weather.config;

/**
 * Immutable configuration for {@code ProducerLoop}, supporting both the default 1 Hz demo and burst benchmarking.
 */
public record ProducerBurstConfig(
        String mode,
        int ratePerSec,
        int stationCount,
        int durationSecs,
        double dropRate,
        long stationIdStart) {

    public ProducerBurstConfig {
        mode = (mode == null || mode.isBlank()) ? "demo" : mode.trim().toLowerCase();
        if (ratePerSec <= 0) {
            throw new IllegalArgumentException("ratePerSec must be positive");
        }
        if (stationCount <= 0) {
            throw new IllegalArgumentException("stationCount must be positive");
        }
        if (durationSecs <= 0) {
            throw new IllegalArgumentException("durationSecs must be positive");
        }
        if (dropRate < 0.0 || dropRate > 1.0) {
            throw new IllegalArgumentException("dropRate must be between 0.0 and 1.0");
        }
        if (stationIdStart < 0) {
            throw new IllegalArgumentException("stationIdStart must be non-negative");
        }
    }

    public boolean isBurstMode() {
        return "burst".equals(mode);
    }
}

