-- Built by the projector from Kafka events, not by the API. It can lag the
-- ledger by a moment; that is the point of showing it.

-- Each event is applied once, even though Kafka delivers at least once.
CREATE TABLE processed_events (
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE activity (
    account_id    UUID        NOT NULL,
    transfer_id   UUID        NOT NULL,
    direction     TEXT        NOT NULL CHECK (direction IN ('in', 'out')),
    amount        BIGINT      NOT NULL,
    counterparty  UUID        NOT NULL,
    balance_after BIGINT      NOT NULL,
    at            TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (account_id, transfer_id)
);
CREATE INDEX activity_recent ON activity (account_id, at DESC);

CREATE TABLE daily_totals (
    account_id UUID   NOT NULL,
    day        DATE   NOT NULL,
    money_in   BIGINT NOT NULL DEFAULT 0,
    money_out  BIGINT NOT NULL DEFAULT 0,
    transfers  INT    NOT NULL DEFAULT 0,
    PRIMARY KEY (account_id, day)
);
