package com.fstevanovic.deliveryguarantees.orderservice.service;

import com.fstevanovic.deliveryguarantees.common.events.OrderCreatedEvent;
import com.fstevanovic.deliveryguarantees.orderservice.dto.OrderAcceptedResponse;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderProducerServiceTest {

    @SuppressWarnings("unchecked")
    KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
    OrderProducerService service;

    @BeforeEach
    void setUp() {
        service = new OrderProducerService(kafkaTemplate, "orders.created");
    }

    @Test
    void publishesKeyedByOrderIdAndReturnsBrokerMetadata() {
        RecordMetadata metadata = new RecordMetadata(new TopicPartition("orders.created", 2), 0, 7, 0L, 0, 0);
        SendResult<String, Object> sendResult = new SendResult<>(null, metadata);
        when(kafkaTemplate.send(eq("orders.created"), any(String.class), any()))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        OrderAcceptedResponse response = service.publish("widget", 5, new BigDecimal("19.99"));

        ArgumentCaptor<String> key = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> value = ArgumentCaptor.forClass(Object.class);
        verify(kafkaTemplate).send(eq("orders.created"), key.capture(), value.capture());

        // The key is what pins all events of one order to one partition (ordering).
        assertThat(key.getValue()).isEqualTo(response.orderId().toString());
        assertThat(value.getValue()).isInstanceOfSatisfying(OrderCreatedEvent.class, event -> {
            assertThat(event.orderId()).isEqualTo(response.orderId());
            assertThat(event.eventId()).isEqualTo(response.eventId());
            assertThat(event.sku()).isEqualTo("widget");
            assertThat(event.quantity()).isEqualTo(5);
        });
        assertThat(response.partition()).isEqualTo(2);
        assertThat(response.offset()).isEqualTo(7);
    }

    @Test
    void eachCallGetsFreshOrderAndEventIds() {
        RecordMetadata metadata = new RecordMetadata(new TopicPartition("orders.created", 0), 0, 0, 0L, 0, 0);
        when(kafkaTemplate.send(any(String.class), any(String.class), any()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, metadata)));

        OrderAcceptedResponse first = service.publish("widget", 1, BigDecimal.ONE);
        OrderAcceptedResponse second = service.publish("widget", 1, BigDecimal.ONE);

        assertThat(first.orderId()).isNotEqualTo(second.orderId());
        assertThat(first.eventId()).isNotEqualTo(second.eventId());
    }

    @Test
    void unvalidatedPublishTakesTheSamePathAsTheValidatedOne() {
        RecordMetadata metadata = new RecordMetadata(new TopicPartition("orders.created", 0), 0, 0, 0L, 0, 0);
        when(kafkaTemplate.send(any(String.class), any(String.class), any()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, metadata)));

        OrderAcceptedResponse response = service.publishUnvalidated("gadget", -2, BigDecimal.ONE);

        // No validation here by design: a negative quantity goes straight to Kafka.
        ArgumentCaptor<Object> value = ArgumentCaptor.forClass(Object.class);
        verify(kafkaTemplate).send(eq("orders.created"), eq(response.orderId().toString()), value.capture());
        assertThat(value.getValue()).isInstanceOfSatisfying(OrderCreatedEvent.class,
                event -> assertThat(event.quantity()).isEqualTo(-2));
    }

    @Test
    @SuppressWarnings("unchecked")
    void restoresTheInterruptFlagWhenInterruptedWhileWaitingForTheBroker() throws Exception {
        CompletableFuture<SendResult<String, Object>> future = mock(CompletableFuture.class);
        when(future.get(anyLong(), any())).thenThrow(new InterruptedException());
        when(kafkaTemplate.send(any(String.class), any(String.class), any())).thenReturn(future);

        try {
            assertThatThrownBy(() -> service.publish("widget", 1, BigDecimal.ONE))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Interrupted");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted(); // clear the flag so it cannot leak into other tests
        }
    }

    @Test
    void failsLoudlyWhenTheBrokerDoesNotAcknowledge() {
        when(kafkaTemplate.send(any(String.class), any(String.class), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));

        assertThatThrownBy(() -> service.publish("widget", 1, BigDecimal.ONE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("did not acknowledge");
    }
}
