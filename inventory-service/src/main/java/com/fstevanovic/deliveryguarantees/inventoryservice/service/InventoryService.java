package com.fstevanovic.deliveryguarantees.inventoryservice.service;

import com.fstevanovic.deliveryguarantees.inventoryservice.domain.InventoryStock;
import com.fstevanovic.deliveryguarantees.inventoryservice.domain.ProcessedEvent;
import com.fstevanovic.deliveryguarantees.inventoryservice.repository.InventoryStockRepository;
import com.fstevanovic.deliveryguarantees.inventoryservice.repository.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.UUID;

@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final InventoryStockRepository stockRepository;
    private final ProcessedEventRepository processedEventRepository;

    private final TransactionTemplate transactionTemplate;

    public InventoryService(InventoryStockRepository stockRepository,
                             ProcessedEventRepository processedEventRepository,
                             PlatformTransactionManager transactionManager) {
        this.stockRepository = stockRepository;
        this.processedEventRepository = processedEventRepository;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    /** No dedup at all: every delivery decrements stock, by design - this is the "lost update"
     * side of at-most-once (a delivery that never reaches here at all) rendered visible by
     * comparison with the other two listeners' totals. */
    @Transactional
    public void applyAtMostOnce(String sku, int quantity) {
        adjustStock("at-most-once", sku, -quantity);
    }

    /** No dedup at all: a redelivered event decrements stock a second time. This is the
     * textbook "at-least-once without an idempotent consumer" bug. */
    @Transactional
    public void applyAtLeastOnce(String sku, int quantity) {
        adjustStock("at-least-once", sku, -quantity);
    }

    /**
     * Inserts the dedup marker and applies the business effect in the same transaction. If the
     * marker insert violates the primary key (this eventId was already processed), that
     * transaction is rolled back before touching stock at all, and the caller is told nothing
     * happened. Because both writes share one transaction, there is no window where the marker
     * is committed but the stock update is not (or vice versa).
     * <p>
     * The duplicate is caught <b>outside</b> the transaction, on purpose. This method is not
     * {@code @Transactional}: {@link TransactionTemplate} opens and closes the transaction
     * itself. Catching the constraint violation <i>inside</i> a {@code @Transactional} method
     * does not work, because the repository call that threw has already marked the shared
     * transaction rollback-only, so the commit at the end of the method fails with
     * {@code UnexpectedRollbackException} and a harmless duplicate becomes a listener error
     * (retried, then dead-lettered).
     *
     * @return true if this call actually applied the stock change, false if it was a detected
     * duplicate and no-op'd.
     */
    public boolean applyIdempotent(UUID eventId, String sku, int quantity) {
        try {
            transactionTemplate.executeWithoutResult(status -> {
                processedEventRepository.saveAndFlush(new ProcessedEvent(eventId, Instant.now()));
                adjustStock("idempotent", sku, -quantity);
            });
            return true;
        } catch (DataIntegrityViolationException e) {
            log.info("[IDEMPOTENT] duplicate delivery detected via processed_events unique constraint, eventId={} - skipping", eventId);
            return false;
        }
    }

    private void adjustStock(String listenerType, String sku, int delta) {
        InventoryStock stock = stockRepository.findForUpdate(listenerType, sku)
                .orElseGet(() -> stockRepository.saveAndFlush(new InventoryStock(listenerType, sku, 0)));
        stock.setQuantity(stock.getQuantity() + delta);
    }
}
