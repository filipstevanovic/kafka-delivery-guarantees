package com.fstevanovic.deliveryguarantees.common.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Published by order-processor to the {@code orders.validated} topic, inside the same Kafka
 * transaction that consumes the triggering {@link OrderCreatedEvent}. {@code eventId} here is
 * a fresh identifier for *this* event (it is the idempotency key inventory-service dedupes on),
 * while {@code orderId} still correlates back to the originating order.
 */
public record OrderValidatedEvent(
        UUID eventId,
        UUID orderId,
        String sku,
        int quantity,
        BigDecimal amount,
        Instant occurredAt,
        boolean valid,
        String reason
) {
}
