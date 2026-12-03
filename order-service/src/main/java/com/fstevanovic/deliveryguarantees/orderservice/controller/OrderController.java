package com.fstevanovic.deliveryguarantees.orderservice.controller;

import com.fstevanovic.deliveryguarantees.orderservice.dto.CreateOrderRequest;
import com.fstevanovic.deliveryguarantees.orderservice.dto.OrderAcceptedResponse;
import com.fstevanovic.deliveryguarantees.orderservice.dto.RawOrderRequest;
import com.fstevanovic.deliveryguarantees.orderservice.service.OrderProducerService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderProducerService orderProducerService;

    public OrderController(OrderProducerService orderProducerService) {
        this.orderProducerService = orderProducerService;
    }

    @PostMapping
    public ResponseEntity<OrderAcceptedResponse> createOrder(@Valid @RequestBody CreateOrderRequest request) {
        OrderAcceptedResponse response = orderProducerService.publish(request.sku(), request.quantity(), request.amount());
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }

    /**
     * DEMO ONLY: bypasses bean validation so you can submit a non-positive quantity and watch it
     * flow through order-processor and get classified by inventory-service as a non-retryable
     * "poison pill" that goes straight to the dead-letter topic. Never do this in a real service
     * - validate at the edge.
     */
    @PostMapping("/raw")
    public ResponseEntity<OrderAcceptedResponse> createRawOrder(@RequestBody RawOrderRequest request) {
        OrderAcceptedResponse response = orderProducerService.publishUnvalidated(request.sku(), request.quantity(), request.amount());
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }
}
