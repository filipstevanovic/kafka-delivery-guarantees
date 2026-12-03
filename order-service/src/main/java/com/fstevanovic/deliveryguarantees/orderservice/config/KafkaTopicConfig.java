package com.fstevanovic.deliveryguarantees.orderservice.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declaring topics as beans lets Spring Boot's auto-configured KafkaAdmin create them on
 * startup (idempotently - it no-ops if they already exist with a compatible config). Three
 * partitions is an arbitrary demo size: it is enough to show that ordering is only guaranteed
 * *within* a partition, which is why every producer here keys by orderId.
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${app.topics.orders-created}")
    private String ordersCreatedTopic;

    @Bean
    public NewTopic ordersCreatedTopic() {
        return TopicBuilder.name(ordersCreatedTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
