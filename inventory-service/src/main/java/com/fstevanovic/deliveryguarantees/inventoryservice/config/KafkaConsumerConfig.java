package com.fstevanovic.deliveryguarantees.inventoryservice.config;

import com.fstevanovic.deliveryguarantees.common.events.OrderValidatedEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * Three distinct {@link ConcurrentKafkaListenerContainerFactory} beans - one per consumer
 * group / delivery-guarantee strategy. Spring Boot's auto-configured factory can't express
 * three different ack-mode + error-handler combinations at once, so these are hand-built.
 * <p>
 * All three set {@code isolation.level=read_committed}: order-processor writes
 * "orders.validated" transactionally, and read_committed is what stops this service from ever
 * seeing a record from an aborted transaction.
 */
@Configuration
@EnableKafka
public class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    private Map<String, Object> baseConsumerProps(String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // We commit manually via Acknowledgment - full control over exactly when the offset
        // moves, which is the whole point of this demo.
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.fstevanovic.deliveryguarantees.common.events");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderValidatedEvent.class.getName());
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        return props;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderValidatedEvent> atMostOnceContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, OrderValidatedEvent> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(baseConsumerProps("inventory-at-most-once")));
        // MANUAL_IMMEDIATE: calling ack.acknowledge() triggers a synchronous commit right then,
        // for exactly that one record - which is what lets the listener commit BEFORE processing.
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        // No retries, no DLT: the point of at-most-once is that a failure here means the
        // message is simply gone. One attempt, then move on.
        factory.setCommonErrorHandler(new DefaultErrorHandler(
                (record, exception) -> log.warn(
                        "[AT-MOST-ONCE] message permanently lost (offset already committed) partition={} offset={} reason={}",
                        record.partition(), record.offset(), exception.getMessage()),
                new FixedBackOff(0L, 0L)));
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderValidatedEvent> atLeastOnceContainerFactory(
            KafkaTemplate<String, Object> kafkaTemplate) {
        ConcurrentKafkaListenerContainerFactory<String, OrderValidatedEvent> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(baseConsumerProps("inventory-at-least-once")));
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        factory.setCommonErrorHandler(retryThenDeadLetter(kafkaTemplate));
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderValidatedEvent> idempotentContainerFactory(
            KafkaTemplate<String, Object> kafkaTemplate) {
        // Same delivery shape as at-least-once on purpose: the guarantee this factory provides
        // is identical. Only the listener's business logic (dedup via processed_events) differs.
        ConcurrentKafkaListenerContainerFactory<String, OrderValidatedEvent> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(baseConsumerProps("inventory-idempotent")));
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        factory.setCommonErrorHandler(retryThenDeadLetter(kafkaTemplate));
        return factory;
    }

    private DefaultErrorHandler retryThenDeadLetter(KafkaTemplate<String, Object> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition()));
        // Up to 3 retries, 1s apart, for transient failures. A poison pill shouldn't wait
        // through all of that - see addNotRetryableExceptions below.
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(1_000L, 3L));
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class);
        errorHandler.setLogLevel(org.springframework.kafka.KafkaException.Level.WARN);
        return errorHandler;
    }
}
