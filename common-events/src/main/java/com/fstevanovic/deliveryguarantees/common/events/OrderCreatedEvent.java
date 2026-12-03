package com.fstevanovic.deliveryguarantees.common.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Published by order-service to the {@code orders.created} topic whenever a new order is
 * accepted. {@code eventId} is the idempotency key for this specific message - it is what
 * downstream consumers use to detect a re-delivery of the *same* event, as distinct from
 * {@code orderId}, which correlates every event produced about a given order and is used as
 * the Kafka record key (so all events for one order land on the same partition, in order).
 */
public record OrderCreatedEvent(
        UUID eventId,
        UUID orderId,
        String sku,
        int quantity,
        BigDecimal amount,
        Instant occurredAt
) {
}
