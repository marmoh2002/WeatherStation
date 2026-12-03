package com.weather.my_prod;

import com.weather.config.AppConfigs;
import com.weather.config.ProducerBurstConfig;
import com.weather.model.StatusMessage;
import com.weather.model.WeatherReading;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class ProducerLoop implements Runnable {
    public static final String HEADER_PRODUCE_MS = "x-produce-ms";

    private static final Logger logger = LogManager.getLogger(ProducerLoop.class);
    private static final double DEMO_DROP_RATE = 0.10;
    private static final long MAX_CATCHUP_LAG_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final AtomicLong sequenceNumber = new AtomicLong(0);
    private final Producer<Long, StatusMessage> producer;
    private final LongSupplier stationIdSupplier;
    private final ProducerBurstConfig burstConfig;

    private ScheduledExecutorService scheduler;
    private volatile long stationId = -1L;
    private volatile boolean stopped = false;
    private volatile boolean closed = false;
    private volatile BurstSummary lastSummary;

    public record BurstSummary(
            long attempted,
            long simulatedDrops,
            long sent,
            long acked,
            long errors,
            long durationMs,
            double achievedRps) {
    }

    public ProducerLoop(Producer<Long, StatusMessage> producer) {
        this(producer, StationIdAllocator::allocateStationId,
                new ProducerBurstConfig("demo", 1, 1, 60, DEMO_DROP_RATE, 1L));
    }

    public ProducerLoop(Producer<Long, StatusMessage> producer, ProducerBurstConfig burstConfig) {
        this(producer, StationIdAllocator::allocateStationId, burstConfig);
    }

    ProducerLoop(Producer<Long, StatusMessage> producer, LongSupplier stationIdSupplier) {
        this(producer, stationIdSupplier,
                new ProducerBurstConfig("demo", 1, 1, 60, DEMO_DROP_RATE, 1L));
    }

    ProducerLoop(
            Producer<Long, StatusMessage> producer,
            LongSupplier stationIdSupplier,
            ProducerBurstConfig burstConfig) {
        this.producer = producer;
        this.stationIdSupplier = stationIdSupplier;
        this.burstConfig = burstConfig;
    }

    long getStationId() {
        return stationId;
    }

    public BurstSummary getLastSummary() {
        return lastSummary;
    }

    @Override
    public void run() {
        if (burstConfig.isBurstMode()) {
            runBurst();
            return;
        }
        runDemo();
    }

    private void runDemo() {
        long assignedStationId = stationIdSupplier.getAsLong();
        this.stationId = assignedStationId;
        String producerId = UUID.randomUUID().toString().substring(0, 8);
        String clientId = AppConfigs.getProducerApplicationID() + "-" + producerId;
        logger.info("Producer {} started in demo (1 Hz) mode — station ID: {}", clientId, assignedStationId);
        synchronized (this) {
            if (stopped) {
                return;
            }
            scheduler = Executors.newSingleThreadScheduledExecutor();
            scheduler.scheduleAtFixedRate(() -> emitOnce(assignedStationId), 0, 1, TimeUnit.SECONDS);
        }
    }

    private void runBurst() {
        int stationCount = burstConfig.stationCount();
        long stationIdStart = burstConfig.stationIdStart();
        int ratePerSec = burstConfig.ratePerSec();
        int durationSecs = burstConfig.durationSecs();
        double dropRate = burstConfig.dropRate();
        String topic = AppConfigs.getTopicName();

        AtomicLong[] stationSequences = new AtomicLong[stationCount];
        for (int i = 0; i < stationCount; i++) {
            stationSequences[i] = new AtomicLong(0);
        }

        AtomicLong attempted = new AtomicLong(0);
        AtomicLong simulatedDrops = new AtomicLong(0);
        AtomicLong sent = new AtomicLong(0);
        AtomicLong acked = new AtomicLong(0);
        AtomicLong errors = new AtomicLong(0);

        logger.info("Producer starting BURST mode: target_rps={}, stations={} ({}..{}), duration_s={}, drop_rate={}",
                ratePerSec, stationCount, stationIdStart, stationIdStart + stationCount - 1, durationSecs, dropRate);

        long startNanos = System.nanoTime();
        long endNanos = startNanos + TimeUnit.SECONDS.toNanos(durationSecs);
        long intervalNanos = Math.max(1L, 1_000_000_000L / ratePerSec);
        long nextEmitNanos = startNanos;
        int stationIdx = 0;

        while (!stopped) {
            long nowNanos = System.nanoTime();
            if (nowNanos >= endNanos) {
                break;
            }
            if (nowNanos < nextEmitNanos) {
                long sleepNanos = nextEmitNanos - nowNanos;
                if (sleepNanos > 50_000L) {
                    LockSupport.parkNanos(sleepNanos - 25_000L);
                } else {
                    Thread.onSpinWait();
                }
                continue;
            }

            long currentStationId = stationIdStart + stationIdx;
            long sNo = stationSequences[stationIdx].incrementAndGet();
            stationIdx = (stationIdx + 1) % stationCount;
            attempted.incrementAndGet();

            long nowMs = System.currentTimeMillis();
            StatusMessage message = synthesizeMessage(currentStationId, sNo, dropRate, nowMs / 1000L);
            if (message == null) {
                simulatedDrops.incrementAndGet();
            } else {
                ProducerRecord<Long, StatusMessage> record = new ProducerRecord<>(
                        topic, null, nowMs, currentStationId, message);
                record.headers().add(HEADER_PRODUCE_MS, Long.toString(nowMs).getBytes(StandardCharsets.UTF_8));
                sent.incrementAndGet();
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        errors.incrementAndGet();
                        logger.warn("Burst send error for station {}: {}", currentStationId, exception.getMessage());
                    } else {
                        acked.incrementAndGet();
                    }
                });
            }

            nextEmitNanos += intervalNanos;
            if (nowNanos - nextEmitNanos > MAX_CATCHUP_LAG_NANOS) {
                nextEmitNanos = nowNanos;
            }
        }

        producer.flush();
        long elapsedMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
        double achievedRps = (sent.get() * 1000.0) / elapsedMs;
        this.lastSummary = new BurstSummary(
                attempted.get(),
                simulatedDrops.get(),
                sent.get(),
                acked.get(),
                errors.get(),
                elapsedMs,
                achievedRps);

        logger.info("Burst summary: attempted={} simulated_drops={} sent={} acked={} errors={} duration_ms={} achieved_rps={}",
                lastSummary.attempted(),
                lastSummary.simulatedDrops(),
                lastSummary.sent(),
                lastSummary.acked(),
                lastSummary.errors(),
                lastSummary.durationMs(),
                String.format("%.2f", lastSummary.achievedRps()));
    }

    void emitOnce(long assignedStationId) {
        long sNo = sequenceNumber.incrementAndGet();
        long nowMs = System.currentTimeMillis();
        StatusMessage message = synthesizeMessage(assignedStationId, sNo, DEMO_DROP_RATE, Instant.now().getEpochSecond());

        if (message == null) {
            logger.debug("Message dropped (simulated) for station {} s_no {}", assignedStationId, sNo);
            return;
        }

        ProducerRecord<Long, StatusMessage> record = new ProducerRecord<>(
                AppConfigs.getTopicName(), null, nowMs, assignedStationId, message);

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                logger.error("Failed to send message: {}", exception.getMessage());
            } else {
                logger.debug("Sent to partition {} offset {}", metadata.partition(), metadata.offset());
            }
        });
    }

    public synchronized void stop() {
        if (closed) {
            return;
        }
        closed = true;
        stopped = true;
        logger.info("Stopping the scheduler and closing producer...");
        if (scheduler != null) {
            scheduler.shutdown();
        }
        producer.flush();
        producer.close();
        logger.info("Producer closed cleanly.");
    }

    private StatusMessage synthesizeMessage(long assignedStationId, long sNo, double dropRate, long epochSecond) {
        ThreadLocalRandom rng = ThreadLocalRandom.current();
        if (dropRate > 0.0 && rng.nextDouble() < dropRate) {
            logger.debug("Station {} dropped packet with sequence no: {}", assignedStationId, sNo);
            return null;
        }
        WeatherReading weather = WeatherReading.newBuilder()
                .setHumidity(20 + rng.nextInt(81))
                .setTemperature(30 + rng.nextInt(81))
                .setWindSpeed(rng.nextInt(51))
                .build();
        return StatusMessage.newBuilder()
                .setStationId(assignedStationId)
                .setSNo(sNo)
                .setBatteryStatus(randomBatteryStatus(rng))
                .setStatusTimestamp(epochSecond)
                .setWeather(weather)
                .build();
    }

    private static String randomBatteryStatus(ThreadLocalRandom rng) {
        double roll = rng.nextDouble();
        if (roll < 0.30) {
            return "low";
        }
        if (roll < 0.70) {
            return "medium";
        }
        return "high";
    }
}
