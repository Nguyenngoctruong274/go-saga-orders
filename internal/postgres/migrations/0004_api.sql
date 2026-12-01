-- Day 8: the API.
--
-- Placing an order is safe to repeat with an idempotency key: the key is
-- unique per customer, and the fingerprint of the request it was first
-- used with tells a retry apart from a key reused for another order.
ALTER TABLE orders
    ADD COLUMN idempotency_key TEXT CHECK (length(idempotency_key) BETWEEN 1 AND 200),
    ADD COLUMN fingerprint     TEXT,
    ADD CONSTRAINT orders_key_has_fingerprint CHECK ((idempotency_key IS NULL) = (fingerprint IS NULL));
CREATE UNIQUE INDEX orders_idempotency ON orders (customer_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

-- GET /v1/sagas pages through sagas newest first, optionally by state.
CREATE INDEX sagas_created ON sagas (created_at DESC, id DESC);
CREATE INDEX sagas_state_created ON sagas (state, created_at DESC, id DESC);
