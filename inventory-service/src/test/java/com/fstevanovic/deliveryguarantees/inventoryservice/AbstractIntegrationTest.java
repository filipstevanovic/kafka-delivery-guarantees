package com.fstevanovic.deliveryguarantees.inventoryservice;

import com.fstevanovic.deliveryguarantees.common.events.OrderValidatedEvent;
import com.fstevanovic.deliveryguarantees.inventoryservice.domain.InventoryStock;
import com.fstevanovic.deliveryguarantees.inventoryservice.repository.InventoryStockRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Base class for tests that need the real thing: a Postgres and a Kafka broker running in
 * Docker, the same images the docker-compose stack uses.
 * <p>
 * The containers are started once per JVM (static initializer) and shared by every subclass.
 * Tests stay independent by using a fresh random SKU / eventId each time, never by resetting
 * shared state.
 * <p>
 * Every subclass is {@code @DirtiesContext}: the three consumer groups are fixed by name, so a
 * cached Spring context from a previous test class would keep consuming (with its own failure
 * simulation setting) and steal records from the next one.
 */
@SpringBootTest
@DirtiesContext
abstract class AbstractIntegrationTest {

    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.3.1");

    static {
        POSTGRES.start();
        KAFKA.start();
    }

    @DynamicPropertySource
    static void containerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    static final String TOPIC = "orders.validated";
    static final String AT_MOST_ONCE = "at-most-once";
    static final String AT_LEAST_ONCE = "at-least-once";
    static final String IDEMPOTENT = "idempotent";

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    InventoryStockRepository stockRepository;

    /** A throwaway consumer on orders.validated.DLT, reading from the beginning. */
    static KafkaConsumer<String, String> deadLetterConsumer() {
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));
        consumer.subscribe(List.of(TOPIC + ".DLT"));
        return consumer;
    }

    static String randomSku() {
        return "sku-" + UUID.randomUUID();
    }

    static OrderValidatedEvent validEvent(UUID eventId, String sku, int quantity) {
        return new OrderValidatedEvent(eventId, UUID.randomUUID(), sku, quantity,
                new BigDecimal("10.00"), Instant.now(), true, null);
    }

    void publish(OrderValidatedEvent event) throws Exception {
        kafkaTemplate.send(TOPIC, event.orderId().toString(), event).get();
    }

    /** Stock per listener type for one SKU, e.g. {idempotent=-5, at-least-once=-10}. */
    Map<String, Integer> stockFor(String sku) {
        return stockRepository.findAll().stream()
                .filter(s -> s.getSku().equals(sku))
                .collect(Collectors.toMap(InventoryStock::getListenerType, InventoryStock::getQuantity));
    }
}
