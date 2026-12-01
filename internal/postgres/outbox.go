package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lib/pq"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
)

// relayLock names the advisory lock that makes one relay at a time
// publish the outbox, whatever the number of ordersd instances. Advisory
// locks are per database, so the key includes the schema: two outboxes in
// two schemas of one database (the tests run that way) do not exclude
// each other.
const relayLock = "go-saga-orders:outbox-relay"

// PublishFunc publishes records and returns one error per record, nil for
// those acknowledged.
type PublishFunc func(ctx context.Context, recs []message.Record) []error

// RelayOutbox publishes up to limit unpublished outbox rows that are due,
// oldest first, and marks the ones that made it. It returns how many it
// marked. Rows held back for a retry's backoff are left for a later
// round; a saga has nothing else queued behind such a row, since it waits
// for the retry's reply, so holding it back does not reorder the saga.
//
// One relay runs at a time: the transaction takes an advisory lock, and
// an instance that cannot get it returns 0 at once. That is what keeps
// rows in order: with two relays, one could publish a saga's second
// command while the other still held its first.
//
// When a record fails, the later rows of the same saga stay unmarked
// even if they were acknowledged: they are published again, after the
// failed one, on the next round. A saga's messages may therefore arrive
// more than once but never out of order; consumers deduplicate by message
// id. Rows of other sagas are marked independently.
//
// The transaction is held while publishing; ctx bounds it.
func (s *Store) RelayOutbox(ctx context.Context, limit int, publish PublishFunc) (int, error) {
	if limit < 1 {
		return 0, errors.New("relay outbox: limit must be positive")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("relay outbox: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var leader bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended(current_schema() || ':' || $1, 0))`, relayLock).Scan(&leader); err != nil {
		return 0, fmt.Errorf("relay outbox: lock: %w", err)
	}
	if !leader {
		return 0, nil
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT id, saga_id, topic, key, value, headers FROM outbox
		WHERE published_at IS NULL AND available_at <= now() ORDER BY id LIMIT $1`, limit)
	if err != nil {
		return 0, fmt.Errorf("relay outbox: %w", err)
	}
	var (
		ids   []int64
		sagas []string
		recs  []message.Record
	)
	for rows.Next() {
		var (
			id      int64
			sagaID  string
			r       message.Record
			headers []byte
		)
		if err := rows.Scan(&id, &sagaID, &r.Topic, &r.Key, &r.Value, &headers); err != nil {
			rows.Close()
			return 0, fmt.Errorf("relay outbox: %w", err)
		}
		if err := json.Unmarshal(headers, &r.Headers); err != nil {
			rows.Close()
			return 0, fmt.Errorf("relay outbox: row %d headers: %w", id, err)
		}
		ids, sagas, recs = append(ids, id), append(sagas, sagaID), append(recs, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("relay outbox: %w", err)
	}
	if len(recs) == 0 {
		return 0, nil
	}

	errs := publish(ctx, recs)
	if len(errs) != len(recs) {
		return 0, fmt.Errorf("relay outbox: publisher returned %d results for %d records", len(errs), len(recs))
	}
	var (
		done     []int64
		failed   = map[string]bool{}
		failures []error
	)
	for i, err := range errs {
		switch {
		case err != nil:
			failed[sagas[i]] = true
			failures = append(failures, fmt.Errorf("outbox row %d: %w", ids[i], err))
		case failed[sagas[i]]:
			// Acknowledged, but behind a failed row of its saga: republish
			// it after that one, so order holds.
		default:
			done = append(done, ids[i])
		}
	}
	if len(done) > 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, pq.Array(done)); err != nil {
			return 0, fmt.Errorf("relay outbox: mark: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("relay outbox: commit: %w", err)
	}
	return len(done), errors.Join(failures...)
}

// PruneOutbox deletes rows published more than olderThan ago and returns
// how many. Unpublished rows are never pruned, however old.
func (s *Store) PruneOutbox(ctx context.Context, olderThan time.Duration) (int64, error) {
	res, err := s.db.ExecContext(ctx, `
		DELETE FROM outbox WHERE published_at IS NOT NULL AND published_at < now() - $1 * interval '1 microsecond'`,
		olderThan.Microseconds())
	if err != nil {
		return 0, fmt.Errorf("prune outbox: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// OutboxBacklog reports how many rows are due and wait to be published,
// and how long the oldest has waited since it became due. Rows still in
// their backoff are not backlog.
func (s *Store) OutboxBacklog(ctx context.Context) (int, time.Duration, error) {
	var (
		n   int
		age sql.NullFloat64
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT count(*), extract(epoch FROM now() - min(available_at))
		FROM outbox WHERE published_at IS NULL AND available_at <= now()`).Scan(&n, &age)
	if err != nil {
		return 0, 0, fmt.Errorf("outbox backlog: %w", err)
	}
	return n, time.Duration(age.Float64 * float64(time.Second)), nil
}
