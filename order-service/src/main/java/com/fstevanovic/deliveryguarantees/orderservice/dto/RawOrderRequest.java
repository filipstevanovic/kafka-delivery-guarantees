package com.fstevanovic.deliveryguarantees.orderservice.dto;

import java.math.BigDecimal;

/**
 * Deliberately un-validated twin of {@link CreateOrderRequest}. Used only by the
 * {@code /api/orders/raw} demo endpoint so you can push a structurally-valid-but-nonsensical
 * event (e.g. negative quantity) all the way to Kafka, to see how a downstream consumer
 * classifies it as a non-retryable "poison pill" and routes it straight to a dead-letter topic
 * instead of retrying forever.
 */
public record RawOrderRequest(String sku, int quantity, BigDecimal amount) {
}
