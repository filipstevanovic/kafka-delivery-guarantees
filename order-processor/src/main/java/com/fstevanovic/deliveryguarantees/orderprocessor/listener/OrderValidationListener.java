package com.fstevanovic.deliveryguarantees.orderprocessor.listener;

import com.fstevanovic.deliveryguarantees.common.events.OrderCreatedEvent;
import com.fstevanovic.deliveryguarantees.common.events.OrderValidatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * The "read-process-write" exactly-once pattern.
 * <p>
 * Because {@code spring.kafka.producer.transaction-id-prefix} is set (see application.yml),
 * Spring Boot auto-configures a {@code KafkaTransactionManager} and attaches it to this
 * listener's container. That has two consequences, both required for correctness here:
 * <ol>
 *   <li>Every {@code kafkaTemplate.send(...)} call made from inside this listener method joins
 *       the <b>same</b> Kafka transaction as the record currently being consumed.</li>
 *   <li>The consumed offset is committed <b>as part of that same transaction</b>, instead of
 *       being committed separately (manually or via auto-commit).</li>
 * </ol>
 * The result: the "orders.validated" publish and the "orders.created" offset commit are
 * atomic. If this method throws after calling {@code send} but before returning, the
 * transaction aborts, the published record is never visible to a {@code read_committed}
 * consumer, and the offset is not committed either - so this same input record will be
 * redelivered and reprocessed from scratch. You can never end up with the offset advanced but
 * the output missing, or the output published but the offset not advanced. That is what
 * "exactly-once" means in Kafka: exactly-once *effect* on this hop, achieved via at-least-once
 * delivery plus a transactional write that makes reprocessing safe.
 * <p>
 * Downstream consumers only get this guarantee if they set
 * {@code isolation.level=read_committed} (see inventory-service) - otherwise they can read
 * uncommitted/aborted records straight off the log.
 */
@Component
public class OrderValidationListener {

    private static final Logger log = LoggerFactory.getLogger(OrderValidationListener.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String ordersValidatedTopic;

    public OrderValidationListener(KafkaTemplate<String, Object> kafkaTemplate,
                                    @Value("${app.topics.orders-validated}") String ordersValidatedTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.ordersValidatedTopic = ordersValidatedTopic;
    }

    @KafkaListener(topics = "${app.topics.orders-created}", groupId = "order-processor")
    public void onOrderCreated(OrderCreatedEvent event) {
        // Deliberately checks only the amount, not the quantity: this is a *business* rule
        // (an order with no real charge behind it isn't worth fulfilling), kept separate from
        // inventory-service's own *structural* check on quantity. A non-positive quantity is
        // still forwarded as valid=true, so it reaches inventory-service and demonstrates the
        // "non-retryable technical error -> dead-letter topic" path there instead of being
        // filtered out here as a business concern. Two different kinds of "invalid", handled at
        // two different layers - which is realistic: the team that owns order-processor
        // shouldn't need to know what inventory-service considers structurally sound.
        boolean valid = event.amount() != null && event.amount().signum() > 0;
        String reason = valid ? null : "NON_POSITIVE_AMOUNT";

        OrderValidatedEvent validated = new OrderValidatedEvent(
                UUID.randomUUID(),
                event.orderId(),
                event.sku(),
                event.quantity(),
                event.amount(),
                Instant.now(),
                valid,
                reason);

        kafkaTemplate.send(ordersValidatedTopic, event.orderId().toString(), validated);

        log.info("orderId={} sourceEventId={} valid={} reason={} -> published {} to {}",
                event.orderId(), event.eventId(), valid, reason, validated.eventId(), ordersValidatedTopic);
    }
}
