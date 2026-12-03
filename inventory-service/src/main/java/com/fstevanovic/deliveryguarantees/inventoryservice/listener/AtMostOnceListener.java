package com.fstevanovic.deliveryguarantees.inventoryservice.listener;

import com.fstevanovic.deliveryguarantees.common.events.OrderValidatedEvent;
import com.fstevanovic.deliveryguarantees.inventoryservice.service.InventoryService;
import com.fstevanovic.deliveryguarantees.inventoryservice.simulation.FailureSimulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * At-most-once: the offset is committed <b>before</b> the message is processed. If anything
 * goes wrong afterwards, Kafka has no idea - as far as it's concerned this record is done, and
 * it will never redeliver it. The business effect can therefore be silently lost. Never do
 * this in production unless losing a message is genuinely cheaper than ever double-processing
 * one (e.g. best-effort metrics/telemetry).
 */
@Component
public class AtMostOnceListener {

    private static final Logger log = LoggerFactory.getLogger(AtMostOnceListener.class);

    private final InventoryService inventoryService;
    private final FailureSimulator failureSimulator;

    public AtMostOnceListener(InventoryService inventoryService, FailureSimulator failureSimulator) {
        this.inventoryService = inventoryService;
        this.failureSimulator = failureSimulator;
    }

    @KafkaListener(
            topics = "${app.topics.orders-validated}",
            groupId = "inventory-at-most-once",
            containerFactory = "atMostOnceContainerFactory")
    public void onMessage(OrderValidatedEvent event, Acknowledgment ack) {
        // Offset committed FIRST. Everything below is best-effort: if it throws, the message
        // is gone for good - there is no redelivery to fall back on.
        ack.acknowledge();

        if (!event.valid()) {
            log.info("[AT-MOST-ONCE] eventId={} orderId={} not valid ({}), skipping", event.eventId(), event.orderId(), event.reason());
            return;
        }
        if (event.quantity() <= 0) {
            log.warn("[AT-MOST-ONCE] eventId={} orderId={} non-positive quantity slipped through after ack - dropping silently", event.eventId(), event.orderId());
            return;
        }

        failureSimulator.throwOnFirstAttempt("at-most-once", event.eventId());

        inventoryService.applyAtMostOnce(event.sku(), event.quantity());
        log.info("[AT-MOST-ONCE] eventId={} orderId={} sku={} qty={} applied", event.eventId(), event.orderId(), event.sku(), event.quantity());
    }
}
