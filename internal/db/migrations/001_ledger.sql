-- Money is stored in minor units (cents) as BIGINT. Never floats.

CREATE TABLE accounts (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    owner      TEXT        NOT NULL,
    currency   CHAR(3)     NOT NULL,
    -- 'system' accounts (one treasury per currency) fund deposits and are the
    -- only ones allowed to go negative. That keeps the books double-entry:
    -- the sum of every balance is always exactly zero.
    kind       TEXT        NOT NULL DEFAULT 'user' CHECK (kind IN ('user', 'system')),
    balance    BIGINT      NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT user_balance_not_negative CHECK (kind = 'system' OR balance >= 0)
);
CREATE UNIQUE INDEX one_treasury_per_currency ON accounts (currency) WHERE kind = 'system';

CREATE TABLE transfers (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    -- The client's Idempotency-Key. A retry with the same key gets the
    -- original transfer back instead of moving the money twice.
    idempotency_key TEXT        NOT NULL UNIQUE,
    request_hash    TEXT        NOT NULL,
    from_account    UUID        NOT NULL REFERENCES accounts (id),
    to_account      UUID        NOT NULL REFERENCES accounts (id),
    amount          BIGINT      NOT NULL CHECK (amount > 0),
    currency        CHAR(3)     NOT NULL,
    kind            TEXT        NOT NULL CHECK (kind IN ('transfer', 'deposit')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (from_account <> to_account)
);

-- Two rows per transfer, one negative and one positive. Append-only.
CREATE TABLE entries (
    id            BIGSERIAL PRIMARY KEY,
    transfer_id   UUID        NOT NULL REFERENCES transfers (id),
    account_id    UUID        NOT NULL REFERENCES accounts (id),
    amount        BIGINT      NOT NULL CHECK (amount <> 0),
    balance_after BIGINT      NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX entries_account ON entries (account_id, id DESC);

-- Transactional outbox: the event is written in the same transaction as the
-- money movement, so there is no "saved but never published" or "published
-- but rolled back". A relay ships these to Kafka afterwards.
CREATE TABLE outbox (
    id           BIGSERIAL PRIMARY KEY,
    event_id     UUID        NOT NULL UNIQUE,
    topic        TEXT        NOT NULL,
    key          TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    -- W3C trace context, so the trace carries on through Kafka.
    headers      JSONB       NOT NULL DEFAULT '{}',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
