package com.weather.my_stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.weather.model.StatusMessage;
import com.weather.model.WeatherReading;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.After;
import org.junit.Test;

public class WarningAppTest {

    private static final String REGISTRY_SCOPE = "warning-app-test";
    private static final String MOCK_REGISTRY_URL = "mock://" + REGISTRY_SCOPE;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @After
    public void cleanupMockRegistry() {
        MockSchemaRegistry.dropScope(REGISTRY_SCOPE);
    }

    @Test
    public void filtersByHumidityAndEmitsAlertWithSNoAndTimingHeaders() throws Exception {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "warning-app-unit-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.Long().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, SpecificAvroSerde.class.getName());
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, MOCK_REGISTRY_URL);
        props.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueExceptionHandler.class.getName());

        SpecificAvroSerde<StatusMessage> valueSerde = new SpecificAvroSerde<>();
        valueSerde.configure(Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, MOCK_REGISTRY_URL,
                "specific.avro.reader", true), false);

        Topology topology = WarningApp.buildTopology("weather-stations", "rain-alerts", 70, valueSerde);

        try (TopologyTestDriver driver = new TopologyTestDriver(topology, props)) {
            TestInputTopic<Long, StatusMessage> inputTopic = driver.createInputTopic(
                    "weather-stations", new LongSerializer(), valueSerde.serializer());
            TestOutputTopic<Long, String> outputTopic = driver.createOutputTopic(
                    "rain-alerts", new LongDeserializer(), new StringDeserializer());

            long dryCreateMs = 1_700_000_000_123L;
            long wetCreateMs = 1_700_000_001_456L;

            inputTopic.pipeInput(new TestRecord<>(10L, buildMessage(10L, 1L, 65, 1700000000L), Instant.ofEpochMilli(dryCreateMs)));
            inputTopic.pipeInput(new TestRecord<>(20L, buildMessage(20L, 42L, 88, 1700000001L), Instant.ofEpochMilli(wetCreateMs)));

            List<TestRecord<Long, String>> outputs = outputTopic.readRecordsToList();
            assertEquals(1, outputs.size());

            TestRecord<Long, String> alertRecord = outputs.get(0);
            assertEquals(Long.valueOf(20L), alertRecord.key());

            JsonNode json = MAPPER.readTree(alertRecord.value());
            assertEquals(20L, json.get("station_id").asLong());
            assertEquals(42L, json.get("s_no").asLong());
            assertEquals(1700000001L, json.get("status_timestamp").asLong());
            assertEquals(88, json.get("humidity").asInt());
            assertEquals("RAIN_TRIGGER", json.get("alert_type").asText());

            Header sourceCreateHeader = alertRecord.headers().lastHeader(WarningApp.HEADER_SOURCE_CREATE_MS);
            Header alertEmitHeader = alertRecord.headers().lastHeader(WarningApp.HEADER_ALERT_EMIT_MS);
            assertNotNull(sourceCreateHeader);
            assertNotNull(alertEmitHeader);

            long emittedSourceMs = Long.parseLong(new String(sourceCreateHeader.value(), StandardCharsets.UTF_8));
            long emittedAlertMs = Long.parseLong(new String(alertEmitHeader.value(), StandardCharsets.UTF_8));
            assertEquals(wetCreateMs, emittedSourceMs);
            assertTrue(emittedAlertMs > 0L);
        }
    }

    @Test
    public void alertLatencyProbeSummarizesPercentilesAccurately() {
        AlertLatencyProbe.LatencySummary empty = AlertLatencyProbe.summarize(List.of());
        assertEquals(0, empty.count());
        assertEquals(0L, empty.p99Ms());

        AlertLatencyProbe.LatencySummary summary = AlertLatencyProbe.summarize(
                List.of(100L, 10L, 20L, 30L, 40L, 50L, 60L, 70L, 80L, 90L));
        assertEquals(10, summary.count());
        assertEquals(50L, summary.p50Ms());
        assertEquals(100L, summary.p95Ms());
        assertEquals(100L, summary.p99Ms());
        assertEquals(100L, summary.maxMs());
    }

    private static StatusMessage buildMessage(long stationId, long sNo, int humidity, long statusTs) {
        return StatusMessage.newBuilder()
                .setStationId(stationId)
                .setSNo(sNo)
                .setBatteryStatus("high")
                .setStatusTimestamp(statusTs)
                .setWeather(WeatherReading.newBuilder()
                        .setHumidity(humidity)
                        .setTemperature(72)
                        .setWindSpeed(12)
                        .build())
                .build();
    }
}
