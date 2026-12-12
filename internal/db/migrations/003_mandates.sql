CREATE TABLE mandates (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id   UUID        NOT NULL REFERENCES accounts (id),
    name         TEXT        NOT NULL,
    agent_hash   TEXT        NOT NULL UNIQUE,
    owner_hash   TEXT        NOT NULL UNIQUE,
    per_payment  BIGINT      NOT NULL CHECK (per_payment > 0),
    per_day      BIGINT      NOT NULL CHECK (per_day >= per_payment),
    approve_over BIGINT      NOT NULL CHECK (approve_over >= 0),
    revoked_at   TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE mandate_payees (
    mandate_id UUID NOT NULL REFERENCES mandates (id),
    account_id UUID NOT NULL REFERENCES accounts (id),
    label      TEXT NOT NULL,
    PRIMARY KEY (mandate_id, account_id)
);

CREATE TABLE mandate_requests (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    mandate_id      UUID        NOT NULL REFERENCES mandates (id),
    idempotency_key TEXT        NOT NULL,
    to_account      UUID        NOT NULL,
    amount          BIGINT      NOT NULL,
    memo            TEXT        NOT NULL DEFAULT '',
    status          TEXT        NOT NULL CHECK (status IN ('pending', 'moving', 'done', 'refused', 'rejected')),
    reason          TEXT        NOT NULL DEFAULT '',
    transfer_id     UUID REFERENCES transfers (id),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    decided_at      TIMESTAMPTZ,
    UNIQUE (mandate_id, idempotency_key)
);
CREATE INDEX mandate_requests_day ON mandate_requests (mandate_id, created_at);
