-- The orchestrator's inbox: the ids of the replies it has processed.
-- Kafka delivers at least once, so a reply can arrive again after a crash
-- or a rebalance; recording its id in the same transaction as the saga
-- transition it caused makes the second arrival a no-op. Ids are UUIDv7,
-- so new rows land at the end of the primary key index.
CREATE TABLE inbox (
    message_id  TEXT        PRIMARY KEY,
    saga_id     TEXT        NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Pruning walks this index. Rows must outlive the retention of the topic
-- they came from, or an old reply replayed from Kafka would be processed
-- again.
CREATE INDEX inbox_received ON inbox (received_at);
