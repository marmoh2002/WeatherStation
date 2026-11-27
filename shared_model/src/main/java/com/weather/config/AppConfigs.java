package com.weather.config;

import java.nio.file.Paths;

public class AppConfigs {

    // producer
    public static final String producerApplicationID = "ProducerApp";
    public static final String producerTopicName = "weather-stations";
    public static final String stationIdTopicName = "weather-station-ids";

    public static String getSchemaRegistryUrl() {
        return System.getenv("SCHEMA_REGISTRY_URL") != null ? System.getenv("SCHEMA_REGISTRY_URL")
                : "http://schema-registry:8081";
    }

    public static String getTopicName() {
        String topic = System.getenv("KAFKA_PRODUCER_TOPIC");
        if (topic == null || topic.isEmpty()) {
            return producerTopicName;
        }
        return topic;
    }

    public static String getStationIdTopicName() {
        String topic = System.getenv("STATION_ID_TOPIC");
        if (topic == null || topic.isBlank()) {
            return stationIdTopicName;
        }
        return topic.trim();
    }

    public static Long getStationIdOverride() {
        return parseStationIdOverride(System.getenv("STATION_ID"));
    }

    public static Long parseStationIdOverride(String rawStationId) {
        if (rawStationId == null || rawStationId.isBlank()) {
            return null;
        }
        try {
            long parsed = Long.parseLong(rawStationId.trim());
            if (parsed < 0) {
                System.err.println("Invalid negative STATION_ID value '" + rawStationId + "', ignoring override.");
                return null;
            }
            return parsed;
        } catch (NumberFormatException e) {
            System.err.println("Invalid STATION_ID value '" + rawStationId + "', ignoring override.");
            return null;
        }
    }

    public static String getProducerApplicationID() {
        String appId = System.getenv("KAFKA_PRODUCER_APPLICATION_ID");
        if (appId == null || appId.isEmpty()) {
            return producerApplicationID;
        }
        return appId;
    }

    // consumer
    public static final Boolean SPECIFIC_AVRO_READER = true;

    public static final String KAFKA_CONSUMER_GROUP_ID = "base-station-group";
    public static final String consumerTopicName = "weather-stations";
    public static final String deadLetterTopicName = "weather-dead-letter";

    public static boolean isSpecificAvroReader() {
        String specificReader = System.getenv("SPECIFIC_AVRO_READER");
        return specificReader != null ? Boolean.parseBoolean(specificReader) : true;
    }

    public static String getConsumerGroupID() {
        String groupId = System.getenv("KAFKA_CONSUMER_GROUP_ID");
        if (groupId == null || groupId.isEmpty()) {
            return "base-station-group";
        }
        return groupId;
    }

    public static String getConsumerTopicName() {
        String topic = System.getenv("KAFKA_CONSUMER_TOPIC");
        if (topic == null || topic.isEmpty()) {
            return consumerTopicName;
        }
        return topic;
    }

    public static String getDeadLetterTopicName() {
        String topic = System.getenv("KAFKA_DEAD_LETTER_TOPIC");
        if (topic == null || topic.isEmpty()) {
            return deadLetterTopicName;
        }
        return topic;
    }

    // streams
    public static final String warningApplicationID = "weather-streams";
    public static final String warningOutputTopic = "rain-alerts"; // rainy messages go here
    public static final int humidityThreshold = 70;

    public static String getBootstrapServers() {
        // reads from env variable set in docker-compose, falls back to localhost
        String brokers = System.getenv("KAFKA_BROKER");
        return brokers != null ? brokers : "localhost:9092";
    }

    public static int getHumidityThreshold() {
        // allows overriding the rain threshold via env variable, defaults to 70%
        String threshold = System.getenv("KAFKA_HUMIDITY_THRESHOLD");
        try {
            return threshold != null ? Integer.parseInt(threshold) : humidityThreshold;
        } catch (NumberFormatException e) {
            System.err.println("Invalid KAFKA_HUMIDITY_THRESHOLD value, using default: " + humidityThreshold);
            return humidityThreshold;
        }
    }

    public static String getWarningInputTopic() {
        String topic = System.getenv("KAFKA_WARNING_INPUT_TOPIC");
        if (topic == null || topic.isEmpty()) {
            return consumerTopicName;
        }
        return topic;
    }

    public static String getWarningOutputTopic() {
        String topic = System.getenv("KAFKA_WARNING_OUTPUT_TOPIC");
        if (topic == null || topic.isEmpty()) {
            return warningOutputTopic;
        }
        return topic;
    }

    // Parquet Archiver

    public static int getParquetBatchSize() {
        String batchSize = System.getenv("PARQUET_BATCH_SIZE");
        try {
            return batchSize != null ? Integer.parseInt(batchSize) : 1000;
        } catch (NumberFormatException e) {
            System.err.println("Invalid PARQUET_BATCH_SIZE value, using default: 1000");
            return 1000;
        }
    }

    public static String getParquetOutputBasePath() {
        String path = System.getenv("PARQUET_OUTPUT_BASE_PATH");
        if (path == null || path.isEmpty()) {
            return "/data/parquet_output";
        }
        return path;
    }

    /**
     * @deprecated Unused in runtime wiring; use {@link #getParquetFlushIntervalSecs()} instead.
     */
    @Deprecated
    public static int getParquetFlushIntervalMins() {
        String interval = System.getenv("PARQUET_FLUSH_INTERVAL_MINS");
        try {
            return interval != null ? Integer.parseInt(interval) : 60;
        } catch (NumberFormatException e) {
            System.err.println("Invalid PARQUET_FLUSH_INTERVAL_MINS value, using default: 60");
            return 60;
        }
    }

    public static int getParquetFlushIntervalSecs() {
        String interval = System.getenv("PARQUET_FLUSH_INTERVAL_SECS");
        try {
            return interval != null ? Integer.parseInt(interval) : 30;
        } catch (NumberFormatException e) {
            System.err.println("Invalid PARQUET_FLUSH_INTERVAL_SECS value, using default: 30");
            return 30;
        }
    }

    public static int getDiskFlushThreshold() {
        String threshold = System.getenv("DISK_FLUSH_THRESHOLD");
        try {
            return threshold != null ? Integer.parseInt(threshold) : 1000;
        } catch (NumberFormatException e) {
            System.err.println("Invalid DISK_FLUSH_THRESHOLD value, using default: 1000");
            return 1000;
        }
    }

    public static long getMaxSegmentSize() {
        String maxSize = System.getenv("MAX_SEGMENT_SIZE_KB");
        long defaultBytes = 50L * 1024L * 1024L; // default 50 MB
        try {
            return maxSize != null ? Long.parseLong(maxSize) * 1024L : defaultBytes;
        } catch (NumberFormatException e) {
            System.err.println("Invalid MAX_SEGMENT_SIZE_KB value, using default: 50MB");
            return defaultBytes;
        }
    }

    public static int getHintFlushThreshold() {
        String threshold = System.getenv("HINT_FLUSH_THRESHOLD");
        try {
            return threshold != null ? Integer.parseInt(threshold) : 100; // default to flush after every 100 hints
        } catch (NumberFormatException e) {
            System.err.println("Invalid HINT_FLUSH_THRESHOLD value, using default: 100");
            return 100;
        }
    }

    public static int getCompactionFlushThreshold() {
        String threshold = System.getenv("COMPACTION_FLUSH_THRESHOLD");
        try {
            return threshold != null ? Integer.parseInt(threshold) : 1000; // default to compact after every 1000 writes
        } catch (NumberFormatException e) {
            System.err.println("Invalid COMPACTION_FLUSH_THRESHOLD value, using default: 1000");
            return 1000;
        }
    }

    public static String getStoreDirectory() {
        String dir = System.getenv("BITCASK_STORE_DIRECTORY");
        if (dir == null || dir.isEmpty()) {
            return "bitcask_data";
        }
        return dir;
    }

    public static long getCompactionInterval() {
        long def = 3;
        String interval = System.getenv("COMPACTION_INTERVAL_MINS");
        try {
            return interval != null ? Long.parseLong(interval) : def; // default to compact every 3 minutes
        } catch (NumberFormatException e) {
            System.err.println("Invalid COMPACTION_INTERVAL_MINS value, using default: 3");
            return def;
        }
    }

    // Benchmark, durability, and observability configuration

    public static String getProducerMode() {
        String mode = System.getenv("PRODUCER_MODE");
        return (mode == null || mode.isBlank()) ? "demo" : mode.trim().toLowerCase();
    }

    public static int getBurstRatePerSec() {
        return parseIntEnv(System.getenv("BURST_RATE_PER_SEC"), "BURST_RATE_PER_SEC", 1000, 1);
    }

    public static int getBurstStationCount() {
        return parseIntEnv(System.getenv("BURST_STATION_COUNT"), "BURST_STATION_COUNT", 1000, 1);
    }

    public static int getBurstDurationSecs() {
        return parseIntEnv(System.getenv("BURST_DURATION_SECS"), "BURST_DURATION_SECS", 60, 1);
    }

    public static double getBurstDropRate() {
        return parseDoubleEnv(System.getenv("BURST_DROP_RATE"), "BURST_DROP_RATE", 0.0, 0.0, 1.0);
    }

    public static long getBurstStationIdStart() {
        return parseLongEnv(System.getenv("BURST_STATION_ID_START"), "BURST_STATION_ID_START", 1L, 0L);
    }

    public static int getStreamThreads() {
        return parseIntEnv(System.getenv("KAFKA_STREAM_THREADS"), "KAFKA_STREAM_THREADS", 1, 1);
    }

    public static int getKafkaMaxPollRecords() {
        return parseIntEnv(System.getenv("KAFKA_MAX_POLL_RECORDS"), "KAFKA_MAX_POLL_RECORDS", 250, 1);
    }

    public static FsyncMode getBitCaskFsyncMode() {
        return FsyncMode.fromString(System.getenv("BITCASK_FSYNC_MODE"));
    }

    public static int getParquetFlushWorkers() {
        return parseIntEnv(System.getenv("PARQUET_FLUSH_WORKERS"), "PARQUET_FLUSH_WORKERS", 2, 1);
    }

    public static int getParquetFlushQueueCapacity() {
        return parseIntEnv(System.getenv("PARQUET_FLUSH_QUEUE_CAPACITY"), "PARQUET_FLUSH_QUEUE_CAPACITY", 4, 1);
    }

    public static int getParquetRowGroupSizeBytes() {
        return parseIntEnv(System.getenv("PARQUET_ROW_GROUP_SIZE_BYTES"), "PARQUET_ROW_GROUP_SIZE_BYTES", 1048576, 1024);
    }

    public static int getParquetPageSizeBytes() {
        return parseIntEnv(System.getenv("PARQUET_PAGE_SIZE_BYTES"), "PARQUET_PAGE_SIZE_BYTES", 65536, 1024);
    }

    public static boolean isMetricsEnabled() {
        return Boolean.parseBoolean(System.getenv("METRICS_ENABLED"));
    }

    public static int getMetricsPort() {
        return parseIntEnv(System.getenv("METRICS_PORT"), "METRICS_PORT", 9090, 1);
    }

    public static BitCaskConfig toBitCaskConfig() {
        return new BitCaskConfig(
                Paths.get(getStoreDirectory()),
                getMaxSegmentSize(),
                getDiskFlushThreshold(),
                getHintFlushThreshold(),
                getCompactionInterval(),
                getBitCaskFsyncMode());
    }

    public static ParquetArchiverConfig toParquetArchiverConfig() {
        return new ParquetArchiverConfig(
                getParquetOutputBasePath(),
                getParquetBatchSize(),
                getParquetFlushIntervalSecs(),
                getParquetFlushWorkers(),
                getParquetFlushQueueCapacity(),
                getParquetRowGroupSizeBytes(),
                getParquetPageSizeBytes());
    }

    public static ProducerBurstConfig toProducerBurstConfig() {
        return new ProducerBurstConfig(
                getProducerMode(),
                getBurstRatePerSec(),
                getBurstStationCount(),
                getBurstDurationSecs(),
                getBurstDropRate(),
                getBurstStationIdStart());
    }

    public static int parseIntEnv(String raw, String name, int defaultValue, int minValue) {
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            int parsed = Integer.parseInt(raw.trim());
            if (parsed < minValue) {
                System.err.println("Invalid " + name + " value '" + raw + "' (< " + minValue + "), using default: " + defaultValue);
                return defaultValue;
            }
            return parsed;
        } catch (NumberFormatException e) {
            System.err.println("Invalid " + name + " value '" + raw + "', using default: " + defaultValue);
            return defaultValue;
        }
    }

    public static long parseLongEnv(String raw, String name, long defaultValue, long minValue) {
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            long parsed = Long.parseLong(raw.trim());
            if (parsed < minValue) {
                System.err.println("Invalid " + name + " value '" + raw + "' (< " + minValue + "), using default: " + defaultValue);
                return defaultValue;
            }
            return parsed;
        } catch (NumberFormatException e) {
            System.err.println("Invalid " + name + " value '" + raw + "', using default: " + defaultValue);
            return defaultValue;
        }
    }

    public static double parseDoubleEnv(String raw, String name, double defaultValue, double minValue, double maxValue) {
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            double parsed = Double.parseDouble(raw.trim());
            if (Double.isNaN(parsed) || parsed < minValue || parsed > maxValue) {
                System.err.println("Invalid " + name + " value '" + raw + "' (outside [" + minValue + ", " + maxValue + "]), using default: " + defaultValue);
                return defaultValue;
            }
            return parsed;
        } catch (NumberFormatException e) {
            System.err.println("Invalid " + name + " value '" + raw + "', using default: " + defaultValue);
            return defaultValue;
        }
    }

}
