-- Day 9: the runtime also reacts to events (choreography), whose answers
-- go to order.events rather than saga.replies; an answer can also be
-- nothing at all (''). Rows written before this migration were replies.
ALTER TABLE inbox ADD COLUMN reply_topic TEXT NOT NULL DEFAULT 'saga.replies';
