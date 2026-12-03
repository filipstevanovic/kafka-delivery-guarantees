package com.fstevanovic.deliveryguarantees.inventoryservice;

import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The control experiment: with the failure simulation off there are no redeliveries, so all
 * three listeners agree. This is what makes the divergence in {@link DeliveryGuaranteesTest}
 * attributable to the failure and not to a bug in one of the listeners.
 */
@TestPropertySource(properties = "demo.failure-simulation=false")
class NoFailureTest extends AbstractIntegrationTest {

    @Test
    void allThreeListenersAgreeWhenNothingFails() throws Exception {
        String sku = randomSku();

        publish(validEvent(UUID.randomUUID(), sku, 5));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(stockFor(sku))
                        .containsEntry(AT_MOST_ONCE, -5)
                        .containsEntry(AT_LEAST_ONCE, -5)
                        .containsEntry(IDEMPOTENT, -5));
    }
}
