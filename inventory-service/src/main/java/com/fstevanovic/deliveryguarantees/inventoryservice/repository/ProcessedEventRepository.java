package com.fstevanovic.deliveryguarantees.inventoryservice.repository;

import com.fstevanovic.deliveryguarantees.inventoryservice.domain.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, UUID> {
}
