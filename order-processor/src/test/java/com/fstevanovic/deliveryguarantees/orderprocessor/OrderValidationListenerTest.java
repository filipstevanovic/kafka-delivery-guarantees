package com.fstevanovic.deliveryguarantees.orderprocessor;

import com.fstevanovic.deliveryguarantees.common.events.OrderCreatedEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.kafka.KafkaContainer;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Runs the read-process-write hop against a real broker (Kafka transactions cannot be mocked
 * in any meaningful way). The result is read back with {@code isolation.level=read_committed},
 * the way a downstream consumer would, so a record only shows up here if its transaction
 * actually committed.
 */
@SpringBootTest
class OrderValidationListenerTest {

    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.3.1");

    static {
        KAFKA.start();
    }

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Test
    void positiveAmountProducesAValidEventKeyedByOrderId() throws Exception {
        OrderCreatedEvent created = created(5, "19.99");

        send(created);

        ConsumerRecord<String, String> out = awaitValidated(created);
        assertThat(out.key()).isEqualTo(created.orderId().toString());
        assertThat(out.value())
                .contains("\"valid\":true")
                .contains("\"sku\":\"" + created.sku() + "\"")
                .contains("\"quantity\":5");
    }

    @Test
    void nonPositiveAmountIsMarkedInvalidButStillForwarded() throws Exception {
        OrderCreatedEvent created = created(5, "0");

        send(created);

        assertThat(awaitValidated(created).value())
                .contains("\"valid\":false")
                .contains("NON_POSITIVE_AMOUNT");
    }

    @Test
    void nonPositiveQuantityIsDeliberatelyNotRejectedHere() throws Exception {
        // Quantity is inventory-service's concern. order-processor only judges the amount, so
        // the poison pill reaches the consumer that is responsible for dead-lettering it.
        OrderCreatedEvent created = created(-2, "9.99");

        send(created);

        assertThat(awaitValidated(created).value()).contains("\"valid\":true");
    }

    @Test
    void everyValidatedEventGetsAFreshEventId() throws Exception {
        OrderCreatedEvent created = created(1, "1.00");

        send(created);

        // The idempotency key downstream is a new id, never the id of the input event.
        assertThat(awaitValidated(created).value()).doesNotContain(created.eventId().toString());
    }

    /** The template is transactional (transaction-id-prefix is set), so sends need a transaction. */
    private void send(OrderCreatedEvent created) throws Exception {
        kafkaTemplate.executeInTransaction(t ->
                t.send("orders.created", created.orderId().toString(), created)).get();
    }

    private static OrderCreatedEvent created(int quantity, String amount) {
        return new OrderCreatedEvent(UUID.randomUUID(), UUID.randomUUID(), "sku-" + UUID.randomUUID(),
                quantity, new BigDecimal(amount), Instant.now());
    }

    /** Waits for the record on orders.validated that belongs to the given order. */
    private ConsumerRecord<String, String> awaitValidated(OrderCreatedEvent created) {
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.subscribe(List.of("orders.validated"));
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(r -> {
                    if (created.orderId().toString().equals(r.key())) {
                        found.add(r);
                    }
                });
                assertThat(found).hasSize(1);
            });
        }
        return found.get(0);
    }
}
