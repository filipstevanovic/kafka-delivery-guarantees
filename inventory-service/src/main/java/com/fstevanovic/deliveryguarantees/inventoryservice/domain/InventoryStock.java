package com.fstevanovic.deliveryguarantees.inventoryservice.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

/**
 * One row per (listenerType, sku). The three listeners never share rows, on purpose: keeping
 * their running totals separate is what lets you compare, for the exact same input stream,
 * how badly stock drifts under at-most-once vs naive at-least-once vs an idempotent consumer.
 */
@Entity
@Table(name = "inventory_stock", uniqueConstraints = @UniqueConstraint(columnNames = {"listener_type", "sku"}))
public class InventoryStock {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "listener_type", nullable = false, length = 32)
    private String listenerType;

    @Column(nullable = false, length = 64)
    private String sku;

    @Column(nullable = false)
    private int quantity;

    protected InventoryStock() {
        // JPA
    }

    public InventoryStock(String listenerType, String sku, int quantity) {
        this.listenerType = listenerType;
        this.sku = sku;
        this.quantity = quantity;
    }

    public Long getId() {
        return id;
    }

    public String getListenerType() {
        return listenerType;
    }

    public String getSku() {
        return sku;
    }

    public int getQuantity() {
        return quantity;
    }

    public void setQuantity(int quantity) {
        this.quantity = quantity;
    }
}
