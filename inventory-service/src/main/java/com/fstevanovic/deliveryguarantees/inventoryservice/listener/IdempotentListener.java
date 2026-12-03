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
 * Same delivery semantics as {@link AtLeastOnceListener} (at-least-once, offset committed after
 * processing, subject to the exact same simulated crash-before-ack) - the difference is purely
 * in the business logic. {@link InventoryService#applyIdempotent} records the eventId in a
 * dedup table in the same transaction as the stock update, so a redelivery of an
 * already-applied event is detected and turned into a no-op instead of a double decrement.
 * This is "effectively-once" processing built on top of at-least-once delivery, which is the
 * only way exactly-once is actually achieved in Kafka - there is no delivery mode that gives
 * you exactly-once for free.
 */
@Component
public class IdempotentListener {

    private static final Logger log = LoggerFactory.getLogger(IdempotentListener.class);

    private final InventoryService inventoryService;
    private final FailureSimulator failureSimulator;

    public IdempotentListener(InventoryService inventoryService, FailureSimulator failureSimulator) {
        this.inventoryService = inventoryService;
        this.failureSimulator = failureSimulator;
    }

    @KafkaListener(
            topics = "${app.topics.orders-validated}",
            groupId = "inventory-idempotent",
            containerFactory = "idempotentContainerFactory")
    public void onMessage(OrderValidatedEvent event, Acknowledgment ack) {
        if (!event.valid()) {
            log.info("[IDEMPOTENT] eventId={} orderId={} not valid ({}), skipping", event.eventId(), event.orderId(), event.reason());
            ack.acknowledge();
            return;
        }
        if (event.quantity() <= 0) {
            throw new IllegalArgumentException("poison pill: non-positive quantity for orderId=" + event.orderId());
        }

        boolean applied = inventoryService.applyIdempotent(event.eventId(), event.sku(), event.quantity());
        log.info("[IDEMPOTENT] eventId={} orderId={} sku={} qty={} applied={}",
                event.eventId(), event.orderId(), event.sku(), event.quantity(), applied);

        // Same simulated crash window as at-least-once. This time a redelivery is harmless.
        failureSimulator.throwOnFirstAttempt("idempotent", event.eventId());

        ack.acknowledge();
    }
}
