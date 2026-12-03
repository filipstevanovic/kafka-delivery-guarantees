package com.fstevanovic.deliveryguarantees.inventoryservice.controller;

import com.fstevanovic.deliveryguarantees.inventoryservice.domain.InventoryStock;
import com.fstevanovic.deliveryguarantees.inventoryservice.repository.InventoryStockRepository;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Read-only view used purely to observe the demo: the same input stream, fanned out to three
 * consumer groups, produces three different quantities here whenever the simulated failure and
 * a non-idempotent listener combine. Compare "at-least-once" against "idempotent" after sending
 * a few orders.
 */
@RestController
@RequestMapping("/api/inventory")
public class StockController {

    private final InventoryStockRepository stockRepository;

    public StockController(InventoryStockRepository stockRepository) {
        this.stockRepository = stockRepository;
    }

    @GetMapping("/{sku}")
    public Map<String, Integer> stockBySku(@PathVariable String sku) {
        List<InventoryStock> rows = stockRepository.findAll().stream()
                .filter(s -> s.getSku().equals(sku))
                .toList();
        return rows.stream().collect(Collectors.toMap(InventoryStock::getListenerType, InventoryStock::getQuantity));
    }
}
