-- ordersd's database: orders, the sagas that place them, and the outbox
-- of messages those sagas decided to send. Everything a saga transition
-- changes is in here, so one transaction covers it.
--
-- The CHECK constraints restate the domain's rules (internal/order,
-- internal/saga), so a bug in a query cannot store a state the domain
-- would never produce.

CREATE TABLE orders (
    id           TEXT        PRIMARY KEY,
    customer_id  TEXT        NOT NULL CHECK (customer_id <> ''),
    items        JSONB       NOT NULL CHECK (jsonb_typeof(items) = 'array' AND jsonb_array_length(items) > 0),
    amount_minor BIGINT      NOT NULL CHECK (amount_minor > 0),
    currency     TEXT        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status       TEXT        NOT NULL DEFAULT 'pending'
                             CHECK (status IN ('pending', 'confirmed', 'rejected', 'failed')),
    created_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);

CREATE TABLE sagas (
    id           TEXT        PRIMARY KEY,
    definition   TEXT        NOT NULL,
    subject      TEXT        NOT NULL,
    state        TEXT        NOT NULL CHECK (state IN
                     ('pending', 'running', 'compensating', 'completed', 'compensated', 'failed')),
    -- Index of the step in flight, -1 when nothing is.
    current_step INT         NOT NULL,
    -- Optimistic lock: every accepted transition bumps it, and a write
    -- names the version it read.
    version      INT         NOT NULL CHECK (version >= 0),
    reason       TEXT        NOT NULL DEFAULT '',
    -- When the command in flight is considered lost; the timeout sweeper
    -- (day 7) reads this index.
    deadline     TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL,
    -- Exactly one step in flight while running or compensating, none
    -- otherwise; a deadline exactly when something is in flight.
    CONSTRAINT sagas_in_flight CHECK (
        (state IN ('running', 'compensating')) = (current_step >= 0)
        AND (current_step >= 0) = (deadline IS NOT NULL)
        AND current_step >= -1)
);
-- One saga of a definition per subject: placing an order twice cannot
-- start two sagas for it.
CREATE UNIQUE INDEX sagas_subject ON sagas (definition, subject);
CREATE INDEX sagas_deadline ON sagas (deadline) WHERE deadline IS NOT NULL;

CREATE TABLE saga_steps (
    saga_id  TEXT        NOT NULL REFERENCES sagas (id) ON DELETE CASCADE,
    idx      INT         NOT NULL CHECK (idx >= 0),
    name     TEXT        NOT NULL,
    status   TEXT        NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'timed_out',
                             'aborted', 'compensating', 'compensated', 'compensation_failed')),
    attempt  INT         NOT NULL CHECK (attempt >= 0),
    tries    INT         NOT NULL CHECK (tries >= 0),
    deadline TIMESTAMPTZ,
    reason   TEXT        NOT NULL DEFAULT '',
    PRIMARY KEY (saga_id, idx),
    CHECK ((status IN ('running', 'compensating')) = (deadline IS NOT NULL))
);

-- The timeline: append-only, numbered per saga.
CREATE TABLE saga_events (
    saga_id TEXT        NOT NULL REFERENCES sagas (id) ON DELETE CASCADE,
    seq     INT         NOT NULL CHECK (seq >= 0),
    at      TIMESTAMPTZ NOT NULL,
    kind    TEXT        NOT NULL,
    step    TEXT        NOT NULL DEFAULT '',
    attempt INT         NOT NULL DEFAULT 0,
    reason  TEXT        NOT NULL DEFAULT '',
    PRIMARY KEY (saga_id, seq)
);

-- Messages decided in a transaction and published after it. The relay
-- publishes them in id order and marks them; published rows are pruned
-- after a retention period.
CREATE TABLE outbox (
    id           BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    saga_id      TEXT        NOT NULL,
    topic        TEXT        NOT NULL CHECK (topic <> ''),
    key          BYTEA       NOT NULL,
    value        BYTEA       NOT NULL,
    headers      JSONB       NOT NULL DEFAULT '[]',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
CREATE INDEX outbox_published ON outbox (published_at) WHERE published_at IS NOT NULL;
