CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS actors (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    role            TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    name            TEXT NOT NULL,
    email           TEXT UNIQUE,
    password_hash   TEXT,
    rider_capacity  INT NOT NULL DEFAULT 1 CHECK (rider_capacity >= 1),
    active_orders   INT NOT NULL DEFAULT 0 CHECK (active_orders >= 0),
    is_online       BOOLEAN NOT NULL DEFAULT FALSE,
    last_seen_at    TIMESTAMPTZ,
    base_lat        DOUBLE PRECISION,
    base_lng        DOUBLE PRECISION,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT rider_capacity_guard CHECK (role <> 'rider' OR active_orders <= rider_capacity)
);

CREATE TABLE IF NOT EXISTS orders (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id         UUID NOT NULL REFERENCES actors(id),
    restaurant_id       UUID NOT NULL REFERENCES actors(id),
    rider_id            UUID REFERENCES actors(id),
    status              TEXT NOT NULL CHECK (status IN (
                            'PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED'
                        )),
    total               NUMERIC(10, 2) NOT NULL CHECK (total >= 0),
    pickup_lat          DOUBLE PRECISION NOT NULL,
    pickup_lng          DOUBLE PRECISION NOT NULL,
    dropoff_lat         DOUBLE PRECISION NOT NULL,
    dropoff_lng         DOUBLE PRECISION NOT NULL,
    items               JSONB NOT NULL DEFAULT '[]'::jsonb,
    idempotency_key     TEXT UNIQUE,
    payment_status      TEXT NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN ('PENDING', 'SUCCEEDED', 'FAILED')),
    dispatch_epoch      BIGINT NOT NULL DEFAULT 0,
    event_seq           BIGINT NOT NULL DEFAULT 0,
    ready_at            TIMESTAMPTZ,
    picked_up_at        TIMESTAMPTZ,
    delivered_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_dispatch_ready
    ON orders (status, rider_id, ready_at)
    WHERE status = 'READY' AND rider_id IS NULL;

CREATE TABLE IF NOT EXISTS dispatch_offers (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id        UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    rider_id        UUID NOT NULL REFERENCES actors(id) ON DELETE CASCADE,
    dispatch_epoch  BIGINT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('OFFERED', 'ACCEPTED', 'EXPIRED', 'REJECTED')),
    expires_at      TIMESTAMPTZ NOT NULL,
    responded_at    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (order_id, dispatch_epoch)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_one_active_offer_per_order
    ON dispatch_offers (order_id)
    WHERE status = 'OFFERED';

CREATE TABLE IF NOT EXISTS processed_webhooks (
    event_id        TEXT PRIMARY KEY,
    event_type      TEXT NOT NULL,
    order_id        UUID REFERENCES orders(id),
    received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS order_events (
    id              BIGSERIAL PRIMARY KEY,
    order_id        UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    seq             BIGINT NOT NULL,
    event_type      TEXT NOT NULL,
    payload         JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (order_id, seq)
);
