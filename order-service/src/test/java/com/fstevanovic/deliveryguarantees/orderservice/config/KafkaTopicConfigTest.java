package com.fstevanovic.deliveryguarantees.orderservice.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaTopicConfigTest {

    @Test
    void ordersCreatedTopicHasThreePartitionsAndNoReplication() {
        KafkaTopicConfig config = new KafkaTopicConfig();
        ReflectionTestUtils.setField(config, "ordersCreatedTopic", "orders.created");

        NewTopic topic = config.ordersCreatedTopic();

        // Three partitions: enough to show that ordering only holds within one partition.
        assertThat(topic.name()).isEqualTo("orders.created");
        assertThat(topic.numPartitions()).isEqualTo(3);
        assertThat(topic.replicationFactor()).isEqualTo((short) 1);
    }
}
