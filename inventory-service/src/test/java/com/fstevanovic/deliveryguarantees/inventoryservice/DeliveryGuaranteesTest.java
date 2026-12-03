package com.fstevanovic.deliveryguarantees.inventoryservice;

import com.fstevanovic.deliveryguarantees.common.events.OrderValidatedEvent;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The point of the whole project, as executable assertions: one input stream, three consumer
 * groups, three different outcomes. The failure simulator (on by default) fails the first
 * delivery attempt of every event in every listener, which forces a redelivery.
 */
@TestPropertySource(properties = "demo.failure-simulation=true")
class DeliveryGuaranteesTest extends AbstractIntegrationTest {

    @Test
    void sameEventStreamGivesThreeDifferentStockTotals() throws Exception {
        String sku = randomSku();

        publish(validEvent(UUID.randomUUID(), sku, 5));

        // at-least-once applies the change, "crashes" before the ack, and is redelivered ->
        // applied twice. The idempotent listener sees the same redelivery but its dedup marker
        // turns the second delivery into a no-op -> applied once.
        await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> {
            assertThat(stockFor(sku)).containsEntry(IDEMPOTENT, -5);
            assertThat(stockFor(sku)).containsEntry(AT_LEAST_ONCE, -10);
        });

        // at-most-once committed its offset *before* the simulated failure, so the message is
        // gone for good and no stock row was ever written. By now (>= one retry backoff later)
        // it has long since had its chance.
        assertThat(stockFor(sku)).doesNotContainKey(AT_MOST_ONCE);
    }

    @Test
    void aRedeliveredEventIsDeduplicatedQuietlyAndNeverDeadLettered() throws Exception {
        String sku = randomSku();
        UUID eventId = UUID.randomUUID();

        publish(validEvent(eventId, sku, 5));

        // at-least-once reaching -10 proves the simulated failure caused a redelivery.
        await().atMost(Duration.ofSeconds(45)).untilAsserted(() ->
                assertThat(stockFor(sku)).containsEntry(AT_LEAST_ONCE, -10));

        // Recognising a duplicate is a normal outcome for the idempotent listener, not an error:
        // it must ack and move on. If it threw instead, the retry policy (3 x 1 s) would
        // exhaust and the perfectly valid event would land in the dead-letter topic.
        try (var consumer = deadLetterConsumer()) {
            await().during(Duration.ofSeconds(8)).atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(r ->
                        assertThat(r.value()).doesNotContain(eventId.toString()));
            });
        }
        assertThat(stockFor(sku)).containsEntry(IDEMPOTENT, -5);
    }

    @Test
    void duplicateDeliveryOfTheSameEventIdIsAppliedOnceByTheIdempotentListenerOnly() throws Exception {
        String sku = randomSku();
        UUID eventId = UUID.randomUUID();

        // The same event published twice (a producer-side duplicate, as opposed to a
        // redelivery). Same eventId -> same idempotency key.
        OrderValidatedEvent event = validEvent(eventId, sku, 3);
        publish(event);
        publish(event);

        await().atMost(Duration.ofSeconds(45)).untilAsserted(() ->
                assertThat(stockFor(sku)).containsEntry(IDEMPOTENT, -3));

        // Give the other listener time to process both copies plus their redeliveries.
        await().atMost(Duration.ofSeconds(45)).untilAsserted(() ->
                assertThat(stockFor(sku).getOrDefault(AT_LEAST_ONCE, 0)).isLessThan(-3));
        assertThat(stockFor(sku)).containsEntry(IDEMPOTENT, -3);
    }
}
