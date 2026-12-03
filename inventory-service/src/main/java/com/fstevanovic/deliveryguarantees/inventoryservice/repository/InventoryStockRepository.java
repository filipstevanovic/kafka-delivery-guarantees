package com.fstevanovic.deliveryguarantees.inventoryservice.repository;

import com.fstevanovic.deliveryguarantees.inventoryservice.domain.InventoryStock;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;

import jakarta.persistence.LockModeType;
import java.util.Optional;

public interface InventoryStockRepository extends JpaRepository<InventoryStock, Long> {

    // Pessimistic write lock: several listener threads (at-most-once, at-least-once, idempotent
    // each run their own container) may touch different rows concurrently, but retries within
    // a single listener's container can race on the *same* row - this keeps the read-modify-
    // write of quantity safe without reaching for a separate distributed lock.
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select s from InventoryStock s where s.listenerType = :listenerType and s.sku = :sku")
    Optional<InventoryStock> findForUpdate(String listenerType, String sku);

    Optional<InventoryStock> findByListenerTypeAndSku(String listenerType, String sku);
}
