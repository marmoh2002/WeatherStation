package com.shared_model;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.weather.config.AppConfigs;
import com.weather.config.BitCaskConfig;
import com.weather.config.FsyncMode;
import com.weather.config.ParquetArchiverConfig;
import com.weather.config.ProducerBurstConfig;
import java.nio.file.Paths;
import org.junit.Test;

public class AppConfigsTest {

    @Test
    public void defaultBenchmarkAndDurabilityAccessorsMatchExpectedDefaults() {
        assertEquals("demo", AppConfigs.getProducerMode());
        assertEquals(1000, AppConfigs.getBurstRatePerSec());
        assertEquals(1000, AppConfigs.getBurstStationCount());
        assertEquals(60, AppConfigs.getBurstDurationSecs());
        assertEquals(0.0, AppConfigs.getBurstDropRate(), 1e-9);
        assertEquals(1L, AppConfigs.getBurstStationIdStart());
        assertEquals(1, AppConfigs.getStreamThreads());
        assertEquals(250, AppConfigs.getKafkaMaxPollRecords());
        assertEquals(FsyncMode.BUFFERED, AppConfigs.getBitCaskFsyncMode());
        assertEquals(2, AppConfigs.getParquetFlushWorkers());
        assertEquals(4, AppConfigs.getParquetFlushQueueCapacity());
        assertEquals(1048576, AppConfigs.getParquetRowGroupSizeBytes());
        assertEquals(65536, AppConfigs.getParquetPageSizeBytes());
        assertFalse(AppConfigs.isMetricsEnabled());
        assertEquals(9090, AppConfigs.getMetricsPort());
        assertEquals(3L, AppConfigs.getCompactionInterval());
    }

    @Test
    public void factoryBuildersReflectDefaultConfiguration() {
        BitCaskConfig bitCask = AppConfigs.toBitCaskConfig();
        assertEquals(Paths.get("bitcask_data"), bitCask.storeDirectory());
        assertEquals(50L * 1024L * 1024L, bitCask.maxSegmentSizeBytes());
        assertEquals(1000, bitCask.diskFlushThreshold());
        assertEquals(100, bitCask.hintFlushThreshold());
        assertEquals(3L, bitCask.compactionIntervalMins());
        assertEquals(FsyncMode.BUFFERED, bitCask.fsyncMode());

        ParquetArchiverConfig parquet = AppConfigs.toParquetArchiverConfig();
        assertEquals("/data/parquet_output", parquet.baseOutputPath());
        assertEquals(1000, parquet.batchSize());
        assertEquals(30, parquet.flushIntervalSecs());
        assertEquals(2, parquet.flushWorkers());
        assertEquals(4, parquet.flushQueueCapacity());
        assertEquals(1048576, parquet.rowGroupSizeBytes());
        assertEquals(65536, parquet.pageSizeBytes());

        ProducerBurstConfig burst = AppConfigs.toProducerBurstConfig();
        assertEquals("demo", burst.mode());
        assertFalse(burst.isBurstMode());
        assertEquals(1000, burst.ratePerSec());
        assertEquals(1000, burst.stationCount());
        assertEquals(60, burst.durationSecs());
        assertEquals(0.0, burst.dropRate(), 1e-9);
        assertEquals(1L, burst.stationIdStart());
    }

    @Test
    public void fsyncModeParsesCaseInsensitivelyAndFallsBackToBuffered() {
        assertEquals(FsyncMode.BUFFERED, FsyncMode.fromString(null));
        assertEquals(FsyncMode.BUFFERED, FsyncMode.fromString("  "));
        assertEquals(FsyncMode.BATCHED_FSYNC, FsyncMode.fromString("batched_fsync"));
        assertEquals(FsyncMode.PER_RECORD_FSYNC, FsyncMode.fromString(" PER_RECORD_FSYNC "));
        assertEquals(FsyncMode.BUFFERED, FsyncMode.fromString("unknown_mode"));
    }

    @Test
    public void numericParsersFallbackOnInvalidOrOutOfRangeValues() {
        assertEquals(250, AppConfigs.parseIntEnv("abc", "KAFKA_MAX_POLL_RECORDS", 250, 1));
        assertEquals(250, AppConfigs.parseIntEnv("0", "KAFKA_MAX_POLL_RECORDS", 250, 1));
        assertEquals(500, AppConfigs.parseIntEnv(" 500 ", "KAFKA_MAX_POLL_RECORDS", 250, 1));

        assertEquals(1L, AppConfigs.parseLongEnv("not-a-number", "BURST_STATION_ID_START", 1L, 0L));
        assertEquals(1L, AppConfigs.parseLongEnv("-5", "BURST_STATION_ID_START", 1L, 0L));
        assertEquals(0L, AppConfigs.parseLongEnv("0", "BURST_STATION_ID_START", 1L, 0L));

        assertEquals(0.0, AppConfigs.parseDoubleEnv("NaN", "BURST_DROP_RATE", 0.0, 0.0, 1.0), 1e-9);
        assertEquals(0.0, AppConfigs.parseDoubleEnv("1.5", "BURST_DROP_RATE", 0.0, 0.0, 1.0), 1e-9);
        assertEquals(0.1, AppConfigs.parseDoubleEnv("0.1", "BURST_DROP_RATE", 0.0, 0.0, 1.0), 1e-9);

        ProducerBurstConfig burst = new ProducerBurstConfig(" BURST ", 5000, 1000, 30, 0.1, 1L);
        assertTrue(burst.isBurstMode());
        assertEquals("burst", burst.mode());
    }
}

