CREATE TABLE inventory_stock (
    id            BIGSERIAL PRIMARY KEY,
    listener_type VARCHAR(32) NOT NULL,
    sku           VARCHAR(64) NOT NULL,
    quantity      INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT uq_inventory_stock_listener_sku UNIQUE (listener_type, sku)
);

-- Dedup table for the idempotent consumer: event_id as primary key is the whole mechanism.
CREATE TABLE processed_events (
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
