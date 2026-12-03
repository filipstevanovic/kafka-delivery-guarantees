package com.fstevanovic.deliveryguarantees.inventoryservice.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Pre-creating the dead-letter topic (rather than relying on broker auto-creation) means its
 * partition count is a deliberate choice made here, not whatever the broker's default happens
 * to be.
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${app.topics.orders-validated}")
    private String ordersValidatedTopic;

    @Bean
    public NewTopic ordersValidatedDeadLetterTopic() {
        return TopicBuilder.name(ordersValidatedTopic + ".DLT")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
