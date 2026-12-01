-- paymentd's database: authorizations per order and the inbox of commands
-- handled. Nothing here is shared with another service.

-- One row per order. A void for an order never authorized inserts a
-- 'voided' row with no amount, a tombstone that makes an authorize
-- arriving after it fail instead of holding money nobody will release.
CREATE TABLE authorizations (
    order_id     TEXT        PRIMARY KEY,
    amount_minor BIGINT      CHECK (amount_minor > 0),
    currency     TEXT        CHECK (currency ~ '^[A-Z]{3}$'),
    status       TEXT        NOT NULL CHECK (status IN ('authorized', 'voided')),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    voided_at    TIMESTAMPTZ,
    CHECK ((status = 'voided') = (voided_at IS NOT NULL)),
    CHECK (status = 'voided' OR (amount_minor IS NOT NULL AND currency IS NOT NULL))
);

-- Same table in every participant (internal/participant).
CREATE TABLE inbox (
    message_id    TEXT        PRIMARY KEY,
    command       TEXT        NOT NULL,
    saga_id       TEXT        NOT NULL,
    outcome       TEXT        CHECK (outcome IN ('succeeded', 'failed', 'retry')),
    reply_key     BYTEA,
    reply_value   BYTEA,
    reply_headers JSONB,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX inbox_processed ON inbox (processed_at);
