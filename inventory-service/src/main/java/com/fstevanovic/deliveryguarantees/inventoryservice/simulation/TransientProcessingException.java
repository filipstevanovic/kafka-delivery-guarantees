package com.fstevanovic.deliveryguarantees.inventoryservice.simulation;

/**
 * Stands in for the kind of transient failure that causes real-world at-least-once duplicates:
 * a crash, a pod restart, or a network blip between "business effect committed" and "offset
 * committed". It is deliberately a plain RuntimeException (not IllegalArgumentException) so
 * DefaultErrorHandler treats it as retryable, unlike a poison pill.
 */
public class TransientProcessingException extends RuntimeException {

    public TransientProcessingException(String message) {
        super(message);
    }
}
