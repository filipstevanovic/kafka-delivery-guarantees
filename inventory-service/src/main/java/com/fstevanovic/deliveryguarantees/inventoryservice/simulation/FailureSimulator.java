package com.fstevanovic.deliveryguarantees.inventoryservice.simulation;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Deterministically fails the *first* delivery attempt of a given (scope, eventId) pair, then
 * lets every later attempt through. "Scope" is the listener type (at-most-once / at-least-once
 * / idempotent), so the three listeners simulate the failure independently even though they
 * all consume the same underlying events.
 * <p>
 * This is what forces Kafka to redeliver the record - the mechanism a real crash-after-commit
 * or network blip would trigger - so the demo doesn't depend on you manually killing a
 * container mid-processing to see a duplicate delivery happen.
 */
@Component
public class FailureSimulator {

    private final Set<String> attempted = ConcurrentHashMap.newKeySet();
    private final boolean enabled;

    public FailureSimulator(@Value("${demo.failure-simulation:true}") boolean enabled) {
        this.enabled = enabled;
    }

    public void throwOnFirstAttempt(String scope, UUID eventId) {
        if (!enabled) {
            return;
        }
        String key = scope + ":" + eventId;
        if (attempted.add(key)) {
            throw new TransientProcessingException(
                    "simulated transient failure for " + key + " (first delivery attempt) - "
                            + "forces a redelivery so you can observe " + scope + " semantics on retry");
        }
    }
}
