package com.fstevanovic.deliveryguarantees.orderservice.dto;

import java.util.UUID;

public record OrderAcceptedResponse(UUID orderId, UUID eventId, long partition, long offset) {
}
