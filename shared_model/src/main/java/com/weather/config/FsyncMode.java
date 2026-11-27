package com.weather.config;

/**
 * Durability policy for BitCask segment writes.
 *
 * <ul>
 *   <li>{@link #BUFFERED}: writes go to a buffered user-space buffer and OS page cache without calling {@code fsync}.</li>
 *   <li>{@link #BATCHED_FSYNC}: flushes and calls {@code FileChannel.force(false)} when the flush threshold is reached or on close.</li>
 *   <li>{@link #PER_RECORD_FSYNC}: flushes and calls {@code FileChannel.force(false)} after every appended record.</li>
 * </ul>
 */
public enum FsyncMode {
    BUFFERED,
    BATCHED_FSYNC,
    PER_RECORD_FSYNC;

    /**
     * Parses a durability mode string case-insensitively, falling back to {@link #BUFFERED} when blank or invalid.
     */
    public static FsyncMode fromString(String raw) {
        if (raw == null || raw.isBlank()) {
            return BUFFERED;
        }
        String normalized = raw.trim().toUpperCase();
        for (FsyncMode mode : values()) {
            if (mode.name().equals(normalized)) {
                return mode;
            }
        }
        System.err.println("Invalid BITCASK_FSYNC_MODE value '" + raw + "', using default: BUFFERED");
        return BUFFERED;
    }
}

