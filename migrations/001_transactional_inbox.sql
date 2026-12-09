BEGIN;

CREATE TABLE processed_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE orders (
    order_id TEXT PRIMARY KEY,
    source_event_id TEXT NOT NULL UNIQUE,
    customer_id TEXT NOT NULL,
    currency TEXT NOT NULL CHECK (currency = 'EUR'),
    total_cents BIGINT NOT NULL CHECK (total_cents >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT orders_source_event_fk
        FOREIGN KEY (source_event_id)
        REFERENCES processed_events (event_id)
        ON DELETE RESTRICT
);

COMMIT;
