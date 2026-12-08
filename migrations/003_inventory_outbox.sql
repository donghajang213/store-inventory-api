BEGIN;

CREATE TABLE inventory_outbox (
    outbox_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

CREATE INDEX inventory_outbox_pending_idx
    ON inventory_outbox (outbox_id)
    WHERE published_at IS NULL;

CREATE TABLE stockout_events (
    event_id UUID PRIMARY KEY,
    store_id TEXT NOT NULL,
    sku TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMIT;
