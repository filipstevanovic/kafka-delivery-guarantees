package com.fstevanovic.deliveryguarantees.inventoryservice;

import com.fstevanovic.deliveryguarantees.inventoryservice.repository.ProcessedEventRepository;
import com.fstevanovic.deliveryguarantees.inventoryservice.service.InventoryService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.TestPropertySource;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the dedup mechanism directly against Postgres, without Kafka in the loop: the
 * {@code processed_events} primary key plus a single transaction is what makes the consumer
 * idempotent, so that is what gets hammered here.
 */
@TestPropertySource(properties = "demo.failure-simulation=false")
class IdempotencyTest extends AbstractIntegrationTest {

    @Autowired
    InventoryService inventoryService;

    @Autowired
    ProcessedEventRepository processedEventRepository;

    @Test
    void secondApplicationOfTheSameEventIdIsANoOp() {
        String sku = randomSku();
        UUID eventId = UUID.randomUUID();

        assertThat(inventoryService.applyIdempotent(eventId, sku, 4)).isTrue();
        assertThat(inventoryService.applyIdempotent(eventId, sku, 4)).isFalse();

        assertThat(stockFor(sku)).containsEntry(IDEMPOTENT, -4);
        assertThat(processedEventRepository.existsById(eventId)).isTrue();
    }

    @Test
    void differentEventIdsAreAllApplied() {
        String sku = randomSku();

        inventoryService.applyIdempotent(UUID.randomUUID(), sku, 1);
        inventoryService.applyIdempotent(UUID.randomUUID(), sku, 2);

        assertThat(stockFor(sku)).containsEntry(IDEMPOTENT, -3);
    }

    @Test
    void concurrentDeliveriesOfTheSameEventApplyExactlyOnce() throws Exception {
        String sku = randomSku();
        UUID eventId = UUID.randomUUID();
        int threads = 8;

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Boolean>> results = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            results.add(pool.submit(() -> {
                start.await();
                return inventoryService.applyIdempotent(eventId, sku, 7);
            }));
        }
        start.countDown();

        int applied = 0;
        for (Future<Boolean> result : results) {
            if (result.get()) {
                applied++;
            }
        }
        pool.shutdown();

        assertThat(applied).isEqualTo(1);
        assertThat(stockFor(sku)).containsEntry(IDEMPOTENT, -7);
    }

    @Test
    void naiveAtLeastOnceDoubleCountsTheSameEvent() {
        String sku = randomSku();

        // No dedup: the textbook at-least-once bug, without any Kafka involved.
        inventoryService.applyAtLeastOnce(sku, 4);
        inventoryService.applyAtLeastOnce(sku, 4);

        assertThat(stockFor(sku)).containsEntry(AT_LEAST_ONCE, -8);
    }
}
