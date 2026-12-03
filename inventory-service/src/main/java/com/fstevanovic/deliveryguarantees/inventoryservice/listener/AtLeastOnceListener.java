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
 * Naive at-least-once: the business effect is applied and committed to Postgres <b>before</b>
 * the offset is acknowledged. That ordering is what makes at-least-once safe against losing
 * the effect (if we crash before ack, Kafka redelivers and we simply do it again) - but here
 * "doing it again" means decrementing stock a second time, because nothing checks whether this
 * eventId was already handled. Compare the final stock total for sku "widget" under this
 * listener's group against the idempotent listener's to see the drift.
 * <p>
 * Non-positive quantity is treated as a poison pill: {@link IllegalArgumentException} is
 * registered as non-retryable on this listener's error handler, so it skips straight to the
 * dead-letter topic instead of being retried 3 times for nothing.
 */
@Component
public class AtLeastOnceListener {

    private static final Logger log = LoggerFactory.getLogger(AtLeastOnceListener.class);

    private final InventoryService inventoryService;
    private final FailureSimulator failureSimulator;

    public AtLeastOnceListener(InventoryService inventoryService, FailureSimulator failureSimulator) {
        this.inventoryService = inventoryService;
        this.failureSimulator = failureSimulator;
    }

    @KafkaListener(
            topics = "${app.topics.orders-validated}",
            groupId = "inventory-at-least-once",
            containerFactory = "atLeastOnceContainerFactory")
    public void onMessage(OrderValidatedEvent event, Acknowledgment ack) {
        if (!event.valid()) {
            log.info("[AT-LEAST-ONCE] eventId={} orderId={} not valid ({}), skipping", event.eventId(), event.orderId(), event.reason());
            ack.acknowledge();
            return;
        }
        if (event.quantity() <= 0) {
            throw new IllegalArgumentException("poison pill: non-positive quantity for orderId=" + event.orderId());
        }

        inventoryService.applyAtLeastOnce(event.sku(), event.quantity());
        log.info("[AT-LEAST-ONCE] eventId={} orderId={} sku={} qty={} applied (commit happened - if the next line throws, this WILL be re-applied on redelivery)",
                event.eventId(), event.orderId(), event.sku(), event.quantity());

        // Simulates a crash/network blip between "business effect committed" and "offset
        // committed" - exactly the window that makes at-least-once produce duplicates.
        failureSimulator.throwOnFirstAttempt("at-least-once", event.eventId());

        ack.acknowledge();
    }
}
