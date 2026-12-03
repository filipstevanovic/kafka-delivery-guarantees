package com.fstevanovic.deliveryguarantees.inventoryservice;

import com.fstevanovic.deliveryguarantees.common.events.OrderValidatedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Two different kinds of "bad event" and how this service treats them:
 * a structural poison pill goes to the dead-letter topic without being retried, and a
 * business-invalid order is skipped cleanly.
 */
@TestPropertySource(properties = "demo.failure-simulation=false")
class DeadLetterTest extends AbstractIntegrationTest {

    @Test
    void poisonPillIsRoutedToTheDeadLetterTopicByBothRetryingListeners() throws Exception {
        String sku = randomSku();
        UUID eventId = UUID.randomUUID();

        publish(validEvent(eventId, sku, -2));

        List<ConsumerRecord<String, String>> dead = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = deadLetterConsumer()) {
            // Exactly two copies: at-least-once and idempotent each dead-letter it. The
            // at-most-once listener has no DLT, it just drops the record after logging.
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(r -> {
                    if (r.value().contains(eventId.toString())) {
                        dead.add(r);
                    }
                });
                assertThat(dead).hasSize(2);
            });
        }

        // Rejected before any stock was touched.
        assertThat(stockFor(sku)).isEmpty();
    }

    @Test
    void businessInvalidOrderIsSkippedWithoutStockEffect() throws Exception {
        String invalidSku = randomSku();
        String sentinelSku = randomSku();
        UUID orderId = UUID.randomUUID();

        // Same key (orderId) -> same partition -> the sentinel is processed strictly after the
        // invalid event, so once the sentinel has landed we know the invalid one was handled.
        OrderValidatedEvent invalid = new OrderValidatedEvent(UUID.randomUUID(), orderId, invalidSku, 4,
                BigDecimal.ZERO, Instant.now(), false, "NON_POSITIVE_AMOUNT");
        OrderValidatedEvent sentinel = new OrderValidatedEvent(UUID.randomUUID(), orderId, sentinelSku, 1,
                BigDecimal.TEN, Instant.now(), true, null);
        publish(invalid);
        publish(sentinel);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(stockFor(sentinelSku)).containsEntry(IDEMPOTENT, -1));

        assertThat(stockFor(invalidSku)).isEmpty();
    }
}
