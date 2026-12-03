package com.weather.my_stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.weather.config.AppConfigs;
import com.weather.model.StatusMessage;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class WarningApp {

    public static final String HEADER_SOURCE_CREATE_MS = "x-source-create-ms";
    public static final String HEADER_ALERT_EMIT_MS = "x-alert-emit-ms";

    private static final Logger logger = LogManager.getLogger(WarningApp.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    public static void main(String[] args) throws InterruptedException {
        Properties props = createStreamProperties();
        Topology topology = buildTopology(
                AppConfigs.getWarningInputTopic(),
                AppConfigs.getWarningOutputTopic(),
                AppConfigs.getHumidityThreshold());

        KafkaStreams streams = new KafkaStreams(topology, props);
        CountDownLatch shutdownLatch = new CountDownLatch(1);
        AtomicBoolean fatalError = new AtomicBoolean(false);

        streams.setUncaughtExceptionHandler(exception -> {
            logger.fatal("Uncaught exception in Kafka Streams thread", exception);
            fatalError.set(true);
            shutdownLatch.countDown();
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });

        streams.setStateListener((newState, oldState) -> {
            logger.info("Kafka Streams state transition: {} -> {}", oldState, newState);
            if (newState == KafkaStreams.State.ERROR) {
                fatalError.set(true);
                shutdownLatch.countDown();
            }
        });

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down streams app...");
            streams.close(Duration.ofSeconds(10));
            shutdownLatch.countDown();
        }));

        logger.info("Starting streams app — listening on: {}, threads: {}",
                AppConfigs.getWarningInputTopic(), AppConfigs.getStreamThreads());
        streams.start();

        shutdownLatch.await();
        streams.close(Duration.ofSeconds(10));

        if (fatalError.get()) {
            logger.fatal("Exiting WarningApp with non-zero status due to fatal stream failure");
            System.exit(1);
        }
    }

    static Properties createStreamProperties() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, AppConfigs.warningApplicationID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, AppConfigs.getBootstrapServers());
        props.put("schema.registry.url", AppConfigs.getSchemaRegistryUrl());
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.Long().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, SpecificAvroSerde.class.getName());
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, AppConfigs.getStreamThreads());
        props.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueExceptionHandler.class.getName());
        return props;
    }

    static Topology buildTopology(String inputTopic, String outputTopic, int humidityThreshold) {
        return buildTopology(inputTopic, outputTopic, humidityThreshold, null);
    }

    static Topology buildTopology(
            String inputTopic,
            String outputTopic,
            int humidityThreshold,
            Serde<StatusMessage> valueSerdeOverride) {
        StreamsBuilder builder = new StreamsBuilder();
        KStream<Long, StatusMessage> weatherStream = valueSerdeOverride != null
                ? builder.stream(inputTopic, Consumed.with(Serdes.Long(), valueSerdeOverride))
                : builder.stream(inputTopic);

        KStream<Long, StatusMessage> rainingStream = weatherStream.filter((stationId, message) -> {
            try {
                if (message == null || message.getWeather() == null) {
                    return false;
                }
                return message.getWeather().getHumidity() > humidityThreshold;
            } catch (Exception e) {
                logger.error("Failed to filter message: {}", e.getMessage());
                return false;
            }
        });

        rainingStream
                .processValues(() -> new AlertProcessor(humidityThreshold))
                .to(outputTopic, Produced.with(Serdes.Long(), Serdes.String()));

        return builder.build();
    }

    private static final class AlertProcessor implements FixedKeyProcessor<Long, StatusMessage, String> {
        private final int humidityThreshold;
        private FixedKeyProcessorContext<Long, String> context;

        private AlertProcessor(int humidityThreshold) {
            this.humidityThreshold = humidityThreshold;
        }

        @Override
        public void init(FixedKeyProcessorContext<Long, String> context) {
            this.context = context;
        }

        @Override
        public void process(FixedKeyRecord<Long, StatusMessage> record) {
            StatusMessage message = record.value();
            if (message == null || message.getWeather() == null) {
                return;
            }

            long sourceCreateMs = record.timestamp() > 0
                    ? record.timestamp()
                    : context.currentSystemTimeMs();
            long alertEmitMs = System.currentTimeMillis();

            String payloadJson;
            try {
                ObjectNode alert = objectMapper.createObjectNode();
                alert.put("station_id", message.getStationId());
                alert.put("s_no", message.getSNo());
                alert.put("status_timestamp", message.getStatusTimestamp());
                alert.put("humidity", message.getWeather().getHumidity());
                alert.put("alert_type", "RAIN_TRIGGER");
                alert.put("message",
                        "Heavy precipitation alert: humidity exceeds " + humidityThreshold + "%");
                payloadJson = objectMapper.writeValueAsString(alert);
            } catch (Exception e) {
                logger.error("Failed to serialize rain alert for station {}: {}",
                        message.getStationId(), e.getMessage());
                return;
            }

            Headers headers = new RecordHeaders(record.headers());
            headers.remove(HEADER_SOURCE_CREATE_MS);
            headers.remove(HEADER_ALERT_EMIT_MS);
            headers.add(HEADER_SOURCE_CREATE_MS,
                    Long.toString(sourceCreateMs).getBytes(StandardCharsets.UTF_8));
            headers.add(HEADER_ALERT_EMIT_MS,
                    Long.toString(alertEmitMs).getBytes(StandardCharsets.UTF_8));

            context.forward(record.withValue(payloadJson).withHeaders(headers));
        }
    }
}
