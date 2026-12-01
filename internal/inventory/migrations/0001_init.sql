-- inventoryd's database: stock levels, reservations per order, and the
-- inbox of commands handled. Nothing here is shared with another service.

CREATE TABLE stock (
    sku      TEXT    PRIMARY KEY CHECK (sku <> ''),
    on_hand  INT     NOT NULL CHECK (on_hand >= 0),
    reserved INT     NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    -- The invariant the whole saga protects: never promise more than is
    -- on the shelf.
    CHECK (reserved <= on_hand)
);

-- One row per order and SKU while held. status 'released' rows stay as a
-- record; a release for an order never reserved leaves a tombstone in
-- released_orders so a reserve arriving after it is refused.
CREATE TABLE reservations (
    order_id    TEXT        NOT NULL,
    sku         TEXT        NOT NULL REFERENCES stock (sku),
    quantity    INT         NOT NULL CHECK (quantity > 0),
    status      TEXT        NOT NULL CHECK (status IN ('held', 'released')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    released_at TIMESTAMPTZ,
    PRIMARY KEY (order_id, sku),
    CHECK ((status = 'released') = (released_at IS NOT NULL))
);

CREATE TABLE released_orders (
    order_id    TEXT        PRIMARY KEY,
    released_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Same table in every participant (internal/participant): the commands
-- handled, with the reply decided, so a redelivered command gets the same
-- reply again instead of a second effect.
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
