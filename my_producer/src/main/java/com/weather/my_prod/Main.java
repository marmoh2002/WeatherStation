package com.weather.my_prod;

import com.weather.config.AppConfigs;
import com.weather.config.ProducerBurstConfig;
import com.weather.model.StatusMessage;
import java.util.UUID;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class Main {
    private static final Logger logger = LogManager.getLogger(Main.class);

    public static void main(String[] args) {
        ProducerBurstConfig burstConfig = AppConfigs.toProducerBurstConfig();
        String clientId = burstConfig.isBurstMode()
                ? AppConfigs.getProducerApplicationID() + "-burst-" + UUID.randomUUID().toString().substring(0, 8)
                : AppConfigs.getProducerApplicationID();

        KafkaProducer<Long, StatusMessage> producer = Producer.createProducer(clientId, burstConfig.isBurstMode());
        ProducerLoop producerLoop = new ProducerLoop(producer, burstConfig);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutdown signal received — Closing producer (calling producerLoop.stop())...");
            producerLoop.stop();
        }));

        logger.info("Starting producer loop in mode={}...", burstConfig.mode());
        producerLoop.run();

        if (burstConfig.isBurstMode()) {
            producerLoop.stop();
            return;
        }

        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            logger.error("Main thread was interrupted.", e);
            Thread.currentThread().interrupt();
        }
    }
}
