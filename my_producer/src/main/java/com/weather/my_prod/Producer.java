package com.weather.my_prod;

import com.weather.config.AppConfigs;
import com.weather.model.StatusMessage;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.LongSerializer;

public class Producer {

    public static KafkaProducer<Long, StatusMessage> createProducer() {
        return createProducer(AppConfigs.getProducerApplicationID(), false);
    }

    /**
     * Creates a Kafka Avro producer with a specific {@code client.id} and optional burst batching tuning.
     */
    public static KafkaProducer<Long, StatusMessage> createProducer(String clientId, boolean burstTuning) {
        String effectiveClientId = (clientId == null || clientId.isBlank())
                ? AppConfigs.getProducerApplicationID()
                : clientId.trim();

        Properties props = new Properties();
        props.put(ProducerConfig.CLIENT_ID_CONFIG, effectiveClientId);
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, AppConfigs.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, LongSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, AppConfigs.getSchemaRegistryUrl());

        if (burstTuning) {
            props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
            props.put(ProducerConfig.BATCH_SIZE_CONFIG, 65536);
            props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
            props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 67108864L);
        }

        return new KafkaProducer<>(props);
    }
}
