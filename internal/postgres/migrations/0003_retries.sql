-- Day 7: retries with backoff, timeouts and dead-lettered sagas.
--
-- A retried command is held back for its backoff: the relay publishes a
-- row only once available_at has passed. The delay is added to the
-- database's clock when the row is written, so it does not depend on the
-- clocks of the ordersd instances agreeing with each other.
ALTER TABLE outbox ADD COLUMN available_at TIMESTAMPTZ NOT NULL DEFAULT now();

-- The relay reads unpublished rows in id order; available_at filters
-- within that small set, so the existing partial index still serves it.

-- Failed sagas are the dead letters an operator works through, oldest
-- first.
CREATE INDEX sagas_failed ON sagas (updated_at) WHERE state = 'failed';
