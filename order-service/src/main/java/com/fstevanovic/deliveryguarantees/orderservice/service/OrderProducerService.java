package com.fstevanovic.deliveryguarantees.orderservice.service;

import com.fstevanovic.deliveryguarantees.common.events.OrderCreatedEvent;
import com.fstevanovic.deliveryguarantees.orderservice.dto.OrderAcceptedResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class OrderProducerService {

    private static final Logger log = LoggerFactory.getLogger(OrderProducerService.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String ordersCreatedTopic;

    public OrderProducerService(KafkaTemplate<String, Object> kafkaTemplate,
                                 @Value("${app.topics.orders-created}") String ordersCreatedTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.ordersCreatedTopic = ordersCreatedTopic;
    }

    /**
     * Publishes an OrderCreatedEvent and blocks for the broker acknowledgment. Blocking (via
     * {@code future.get()}) is a deliberate choice for this demo: it lets an HTTP 202 mean
     * "Kafka has durably accepted this write" rather than "we handed it to a background thread
     * and hoped for the best". The producer itself is configured (see application.yml) with
     * {@code acks=all} + {@code enable.idempotence=true}, so by the time this call returns
     * successfully the record is (a) written to every in-sync replica and (b) guaranteed not to
     * be duplicated by the producer's own internal retries.
     * <p>
     * Note what this does <b>not</b> give you: if the caller's network drops after the broker
     * acks but before the HTTP response arrives, the caller can't tell success from failure and
     * may retry, producing a second, distinct OrderCreatedEvent (new eventId, new orderId). That
     * is a client-side at-least-once problem, and it's why idempotency has to be handled
     * end-to-end (e.g. an idempotency key from the caller), not just inside Kafka.
     */
    public OrderAcceptedResponse publish(String sku, int quantity, BigDecimal amount) {
        return publishInternal(sku, quantity, amount);
    }

    /**
     * Identical to {@link #publish}, kept as a separate entry point only so the controller's
     * {@code /api/orders/raw} demo route reads clearly as "intentionally skips validation" at
     * the call site, rather than looking like an accident.
     */
    public OrderAcceptedResponse publishUnvalidated(String sku, int quantity, BigDecimal amount) {
        return publishInternal(sku, quantity, amount);
    }

    private OrderAcceptedResponse publishInternal(String sku, int quantity, BigDecimal amount) {
        UUID orderId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(eventId, orderId, sku, quantity, amount, Instant.now());

        try {
            // Keyed by orderId: every event about this order lands on the same partition, so a
            // consumer reading that partition sees them in the order they were produced.
            SendResult<String, Object> result = kafkaTemplate
                    .send(ordersCreatedTopic, orderId.toString(), event)
                    .get(10, TimeUnit.SECONDS);

            var metadata = result.getRecordMetadata();
            log.info("published OrderCreatedEvent orderId={} eventId={} partition={} offset={}",
                    orderId, eventId, metadata.partition(), metadata.offset());

            return new OrderAcceptedResponse(orderId, eventId, metadata.partition(), metadata.offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing order " + orderId, e);
        } catch (ExecutionException | TimeoutException e) {
            log.error("failed to publish OrderCreatedEvent orderId={}", orderId, e);
            throw new IllegalStateException("Kafka did not acknowledge order " + orderId, e);
        }
    }
}
