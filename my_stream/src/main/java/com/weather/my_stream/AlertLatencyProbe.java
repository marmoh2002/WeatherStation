package com.weather.my_stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.weather.config.AppConfigs;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * Stage 1 CLI probe that consumes {@code rain-alerts} and computes sub-second alert latency percentiles
 * using {@code x-source-create-ms} and {@code x-alert-emit-ms} headers (falling back to record timestamp).
 */
public class AlertLatencyProbe {

    public record LatencySummary(int count, long p50Ms, long p95Ms, long p99Ms, long maxMs) {
    }

    public static void main(String[] args) throws Exception {
        String bootstrapServers = AppConfigs.getBootstrapServers();
        String topic = AppConfigs.getWarningOutputTopic();
        int durationSecs = 30;
        int maxRecords = 0;
        String jsonOut = null;
        String offsetReset = "earliest";

        for (String arg : args) {
            if (arg.startsWith("--bootstrap-servers=")) {
                bootstrapServers = arg.substring("--bootstrap-servers=".length());
            } else if (arg.startsWith("--topic=")) {
                topic = arg.substring("--topic=".length());
            } else if (arg.startsWith("--duration-secs=")) {
                durationSecs = Integer.parseInt(arg.substring("--duration-secs=".length()));
            } else if (arg.startsWith("--max-records=")) {
                maxRecords = Integer.parseInt(arg.substring("--max-records=".length()));
            } else if (arg.startsWith("--json=")) {
                jsonOut = arg.substring("--json=".length());
            } else if (arg.startsWith("--offset-reset=")) {
                offsetReset = arg.substring("--offset-reset=".length());
            }
        }

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "alert-latency-probe-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetReset);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        List<Long> e2eLatencies = new ArrayList<>();
        List<Long> streamLatencies = new ArrayList<>();

        long deadlineNanos = System.nanoTime() + Duration.ofSeconds(durationSecs).toNanos();
        try (KafkaConsumer<Long, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(topic));
            while (System.nanoTime() < deadlineNanos) {
                ConsumerRecords<Long, String> records = consumer.poll(Duration.ofMillis(250));
                long receiveMs = System.currentTimeMillis();
                for (ConsumerRecord<Long, String> record : records) {
                    long sourceCreateMs = parseHeaderLong(
                            record.headers().lastHeader(WarningApp.HEADER_SOURCE_CREATE_MS),
                            record.timestamp());
                    long alertEmitMs = parseHeaderLong(
                            record.headers().lastHeader(WarningApp.HEADER_ALERT_EMIT_MS),
                            -1L);

                    if (sourceCreateMs > 0) {
                        e2eLatencies.add(Math.max(0L, receiveMs - sourceCreateMs));
                        if (alertEmitMs > 0) {
                            streamLatencies.add(Math.max(0L, alertEmitMs - sourceCreateMs));
                        }
                    }

                    if (maxRecords > 0 && e2eLatencies.size() >= maxRecords) {
                        break;
                    }
                }
                if (maxRecords > 0 && e2eLatencies.size() >= maxRecords) {
                    break;
                }
            }
        }

        LatencySummary e2eSummary = summarize(e2eLatencies);
        LatencySummary streamSummary = summarize(streamLatencies);

        System.out.printf(
                "AlertLatencyProbe topic=%s e2e(count=%d p50=%dms p95=%dms p99=%dms max=%dms) "
                        + "stream_only(count=%d p50=%dms p95=%dms p99=%dms max=%dms)%n",
                topic,
                e2eSummary.count(), e2eSummary.p50Ms(), e2eSummary.p95Ms(), e2eSummary.p99Ms(), e2eSummary.maxMs(),
                streamSummary.count(), streamSummary.p50Ms(), streamSummary.p95Ms(), streamSummary.p99Ms(),
                streamSummary.maxMs());

        if (jsonOut != null && !jsonOut.isBlank()) {
            ObjectMapper mapper = new ObjectMapper();
            ObjectNode root = mapper.createObjectNode();
            root.put("topic", topic);
            root.set("e2e_ms", toJson(mapper, e2eSummary));
            root.set("stream_only_ms", toJson(mapper, streamSummary));
            Path outPath = Path.of(jsonOut);
            if (outPath.getParent() != null) {
                Files.createDirectories(outPath.getParent());
            }
            mapper.writerWithDefaultPrettyPrinter().writeValue(outPath.toFile(), root);
        }
    }

    static LatencySummary summarize(List<Long> rawSamples) {
        if (rawSamples == null || rawSamples.isEmpty()) {
            return new LatencySummary(0, 0L, 0L, 0L, 0L);
        }
        List<Long> sorted = new ArrayList<>(rawSamples);
        Collections.sort(sorted);
        return new LatencySummary(
                sorted.size(),
                percentile(sorted, 0.50),
                percentile(sorted, 0.95),
                percentile(sorted, 0.99),
                sorted.get(sorted.size() - 1));
    }

    private static long percentile(List<Long> sorted, double q) {
        int idx = (int) Math.ceil(q * sorted.size()) - 1;
        idx = Math.max(0, Math.min(sorted.size() - 1, idx));
        return sorted.get(idx);
    }

    private static long parseHeaderLong(Header header, long fallback) {
        if (header == null || header.value() == null) {
            return fallback;
        }
        try {
            return Long.parseLong(new String(header.value(), StandardCharsets.UTF_8));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private static ObjectNode toJson(ObjectMapper mapper, LatencySummary summary) {
        ObjectNode node = mapper.createObjectNode();
        node.put("count", summary.count());
        node.put("p50_ms", summary.p50Ms());
        node.put("p95_ms", summary.p95Ms());
        node.put("p99_ms", summary.p99Ms());
        node.put("max_ms", summary.maxMs());
        return node;
    }
}

