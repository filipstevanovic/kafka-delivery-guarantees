package com.fstevanovic.deliveryguarantees.inventoryservice.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import org.springframework.data.domain.Persistable;

import java.time.Instant;
import java.util.UUID;

/**
 * The dedup table behind the idempotent consumer. {@code eventId} is the primary key: the
 * database itself rejects a second insert for the same event, which is what turns a
 * duplicate delivery into a safe no-op instead of a double-applied side effect. This row and
 * the corresponding {@link InventoryStock} update are written in the same database
 * transaction (see InventoryService.applyIdempotent) - a dedup marker that could commit
 * independently of the effect it's supposed to guard would just move the bug instead of
 * fixing it.
 * <p>
 * Implements {@link Persistable} and hard-codes {@link #isNew()} to {@code true} on purpose:
 * this entity has a manually assigned (not {@code @GeneratedValue}) primary key, and Spring
 * Data JPA's default "is this new?" heuristic is "the ID is null". Since our ID is always
 * non-null, {@code repository.save(...)} would otherwise silently call
 * {@code EntityManager.merge()} instead of {@code persist()} - which does a SELECT-then-UPDATE
 * against any existing row with that ID instead of attempting an INSERT, so a duplicate
 * eventId would update the existing row's timestamp instead of throwing a constraint
 * violation. That would quietly defeat the entire idempotency check. Forcing {@code isNew()}
 * true makes every {@code save()} call go through {@code persist()}, which always issues an
 * INSERT and does throw when the primary key already exists.
 */
@Entity
@Table(name = "processed_events")
public class ProcessedEvent implements Persistable<UUID> {

    @Id
    @Column(name = "event_id")
    private UUID eventId;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    @Transient
    private final boolean isNew = true;

    protected ProcessedEvent() {
        // JPA
    }

    public ProcessedEvent(UUID eventId, Instant processedAt) {
        this.eventId = eventId;
        this.processedAt = processedAt;
    }

    @Override
    public UUID getId() {
        return eventId;
    }

    @Override
    public boolean isNew() {
        return isNew;
    }

    public UUID getEventId() {
        return eventId;
    }

    public Instant getProcessedAt() {
        return processedAt;
    }
}
