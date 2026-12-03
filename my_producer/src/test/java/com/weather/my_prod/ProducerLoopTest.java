package com.weather.my_prod;

import com.weather.config.AppConfigs;
import com.weather.config.ProducerBurstConfig;
import com.weather.model.StatusMessage;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class ProducerLoopTest {

    private static Serializer<StatusMessage> noopValueSerializer() {
        return (topic, data) -> new byte[0];
    }

    @Test
    public void testEmittedRecordsUseMonotonicAllocatedStationId() {
        MockProducer<Long, StatusMessage> mockProducer = new MockProducer<>(
                true, new LongSerializer(), noopValueSerializer());
        AtomicLong nextId = new AtomicLong(0);

        ProducerLoop loop = new ProducerLoop(mockProducer, nextId::incrementAndGet);
        loop.run();
        try {
            assertEquals(1L, loop.getStationId());

            for (int i = 0; i < 30 && mockProducer.history().size() < 3; i++) {
                loop.emitOnce(loop.getStationId());
            }

            List<ProducerRecord<Long, StatusMessage>> sent = mockProducer.history();
            assertTrue("Expected at least 3 emitted messages", sent.size() >= 3);
            for (ProducerRecord<Long, StatusMessage> record : sent) {
                assertEquals(AppConfigs.getTopicName(), record.topic());
                assertEquals(Long.valueOf(1L), record.key());
                assertEquals(1L, record.value().getStationId());
            }
        } finally {
            loop.stop();
        }
        assertTrue(mockProducer.closed());
    }

    @Test
    public void testTwoProducerLoopsReceiveMonotonicStationIds() {
        MockProducer<Long, StatusMessage> producer1 = new MockProducer<>(
                true, new LongSerializer(), noopValueSerializer());
        MockProducer<Long, StatusMessage> producer2 = new MockProducer<>(
                true, new LongSerializer(), noopValueSerializer());
        AtomicLong sharedSequence = new AtomicLong(0);

        ProducerLoop loop1 = new ProducerLoop(producer1, sharedSequence::incrementAndGet);
        ProducerLoop loop2 = new ProducerLoop(producer2, sharedSequence::incrementAndGet);
        try {
            loop1.run();
            loop2.run();
            assertEquals(1L, loop1.getStationId());
            assertEquals(2L, loop2.getStationId());
        } finally {
            loop1.stop();
            loop2.stop();
        }
    }

    @Test
    public void testBurstModeDistributesKeysMonotonicallyAndSetsProduceHeaders() {
        MockProducer<Long, StatusMessage> mockProducer = new MockProducer<>(
                true, new LongSerializer(), noopValueSerializer());
        AtomicLong allocatorInvocations = new AtomicLong(0);

        ProducerBurstConfig config = new ProducerBurstConfig("burst", 2000, 10, 1, 0.0, 100L);
        ProducerLoop loop = new ProducerLoop(mockProducer, allocatorInvocations::incrementAndGet, config);
        try {
            loop.run();
        } finally {
            loop.stop();
        }

        assertEquals(0L, allocatorInvocations.get());
        ProducerLoop.BurstSummary summary = loop.getLastSummary();
        assertNotNull(summary);
        assertTrue("Expected burst run to attempt records", summary.attempted() > 0);
        assertEquals(0L, summary.simulatedDrops());
        assertEquals(summary.attempted(), summary.sent());
        assertEquals(summary.sent(), summary.acked());
        assertEquals(0L, summary.errors());

        List<ProducerRecord<Long, StatusMessage>> history = mockProducer.history();
        assertEquals(summary.sent(), history.size());

        Set<Long> seenStations = new HashSet<>();
        Map<Long, Long> lastSNoByStation = new HashMap<>();
        for (ProducerRecord<Long, StatusMessage> record : history) {
            long stationId = record.key();
            assertTrue(stationId >= 100L && stationId < 110L);
            assertEquals(stationId, record.value().getStationId());
            seenStations.add(stationId);

            long expectedSNo = lastSNoByStation.getOrDefault(stationId, 0L) + 1L;
            assertEquals("Per-station s_no must remain contiguous", expectedSNo, record.value().getSNo());
            lastSNoByStation.put(stationId, expectedSNo);

            assertNotNull(record.timestamp());
            assertTrue(record.timestamp() > 0L);
            Header header = record.headers().lastHeader(ProducerLoop.HEADER_PRODUCE_MS);
            assertNotNull(header);
            assertTrue(Long.parseLong(new String(header.value(), StandardCharsets.UTF_8)) > 0L);
        }
        assertEquals(10, seenStations.size());
    }

    @Test
    public void testBurstModeAccountsForSimulatedDrops() {
        MockProducer<Long, StatusMessage> mockProducer = new MockProducer<>(
                true, new LongSerializer(), noopValueSerializer());

        ProducerBurstConfig config = new ProducerBurstConfig("burst", 1000, 5, 1, 0.50, 1L);
        ProducerLoop loop = new ProducerLoop(mockProducer, () -> -1L, config);
        try {
            loop.run();
        } finally {
            loop.stop();
        }

        ProducerLoop.BurstSummary summary = loop.getLastSummary();
        assertNotNull(summary);
        assertTrue(summary.attempted() >= 100);
        assertEquals(summary.attempted(), summary.simulatedDrops() + summary.sent());
        assertTrue("Expected simulated drops at 50% rate", summary.simulatedDrops() > 0);
        assertTrue("Expected sent records at 50% rate", summary.sent() > 0);
        assertEquals(summary.sent(), mockProducer.history().size());
    }
}
