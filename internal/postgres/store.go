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
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// Errors returned by the store; match them with errors.Is.
var (
	// ErrNotFound: no such order or saga.
	ErrNotFound = errors.New("not found")
	// ErrConflict: the saga changed since it was read (optimistic lock),
	// or an order with this id already exists. Reload and decide again.
	ErrConflict = errors.New("conflict")
	// ErrDuplicateKey: the customer already placed an order with this
	// idempotency key. Look it up with OrderByKey.
	ErrDuplicateKey = errors.New("idempotency key already used")
)

// Store keeps orders, sagas and the outbox.
type Store struct {
	db          *sql.DB
	definitions map[string]saga.Definition
	// onOutbox, when set, is called after a commit that added outbox
	// rows, so an in-process relay can publish them without waiting for
	// its next poll.
	onOutbox func()
}

// Option configures a Store.
type Option func(*Store)

// WithDefinitions registers the saga definitions sagas are loaded with,
// by name. The default is the place-order saga.
func WithDefinitions(defs ...saga.Definition) Option {
	return func(s *Store) {
		for _, d := range defs {
			s.definitions[d.Name] = d
		}
	}
}

// OnOutbox registers fn to run after every commit that added outbox rows.
// It must not block.
func OnOutbox(fn func()) Option { return func(s *Store) { s.onOutbox = fn } }

// NewStore returns a Store over db.
func NewStore(db *sql.DB, opts ...Option) *Store {
	s := &Store{db: db, definitions: map[string]saga.Definition{order.Saga.Name: order.Saga}}
	for _, o := range opts {
		o(s)
	}
	return s
}

// CreateOrder stores a new order, its saga and the saga's first
// commands in one transaction: either the order exists with its saga
// started and its reservation queued for publishing, or nothing does.
func (s *Store) CreateOrder(ctx context.Context, o order.Order, sg *saga.Saga, out []message.Record) error {
	if sg.Subject != o.ID {
		return fmt.Errorf("create order %s: saga %s is about %q", o.ID, sg.ID, sg.Subject)
	}
	return s.inTx(ctx, "create order", out, func(tx *sql.Tx) error {
		if err := insertOrder(ctx, tx, o); err != nil {
			return err
		}
		deadline, _ := sg.Deadline()
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO sagas (id, definition, subject, state, current_step, version, reason, deadline, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
			sg.ID, sg.Definition.Name, sg.Subject, string(sg.State), sg.Current, sg.Version, sg.Reason,
			nullTime(deadline), sg.CreatedAt, sg.UpdatedAt); err != nil {
			return fmt.Errorf("create saga %s: %w", sg.ID, mapConflict(err))
		}
		if err := insertSteps(ctx, tx, sg); err != nil {
			return err
		}
		if err := appendEvents(ctx, tx, sg, 0); err != nil {
			return err
		}
		return insertOutbox(ctx, tx, sg.ID, out)
	})
}

// CreateOrderWithEvent stores a new order and the event announcing it
// (order.placed, in choreography mode) in one transaction. There is no
// saga: the services move the order on by reacting to each other's
// events.
func (s *Store) CreateOrderWithEvent(ctx context.Context, o order.Order, event message.Record) error {
	return s.inTx(ctx, "create order", []message.Record{event}, func(tx *sql.Tx) error {
		if err := insertOrder(ctx, tx, o); err != nil {
			return err
		}
		return insertOutbox(ctx, tx, o.ID, []message.Record{event})
	})
}

func insertOrder(ctx context.Context, tx *sql.Tx, o order.Order) error {
	items, err := json.Marshal(o.Items)
	if err != nil {
		return fmt.Errorf("create order %s: %w", o.ID, err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO orders (id, customer_id, items, amount_minor, currency, status, idempotency_key, fingerprint, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)`,
		o.ID, o.CustomerID, items, o.AmountMinor, o.Currency, string(o.Status),
		nullString(o.IdempotencyKey), nullString(o.Fingerprint), o.CreatedAt); err != nil {
		var pqErr *pq.Error
		if errors.As(err, &pqErr) && pqErr.Code == "23505" && pqErr.Constraint == "orders_idempotency" {
			return fmt.Errorf("create order %s: %w", o.ID, ErrDuplicateKey)
		}
		return fmt.Errorf("create order %s: %w", o.ID, mapConflict(err))
	}
	return nil
}

// SettleOrder records event eventID (once: a redelivery returns
// ErrDuplicate) and moves a pending order to status. An order that is no
// longer pending is left as it is; the event is still recorded. It
// reports whether the order moved.
func (s *Store) SettleOrder(ctx context.Context, eventID, orderID string, status order.Status, at time.Time) (bool, error) {
	var moved bool
	err := s.inTx(ctx, "settle order", nil, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			INSERT INTO inbox (message_id, saga_id) VALUES ($1, $2) ON CONFLICT (message_id) DO NOTHING`, eventID, orderID)
		if err != nil {
			return fmt.Errorf("settle order %s: inbox: %w", orderID, err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return fmt.Errorf("settle order %s: event %s: %w", orderID, eventID, ErrDuplicate)
		}
		if status == order.StatusPending {
			return nil
		}
		res, err = tx.ExecContext(ctx, `UPDATE orders SET status = $2, updated_at = $3 WHERE id = $1 AND status = 'pending'`,
			orderID, string(status), at)
		if err != nil {
			return fmt.Errorf("settle order %s: %w", orderID, err)
		}
		n, _ := res.RowsAffected()
		moved = n == 1
		return nil
	})
	return moved, err
}

// SaveSaga writes a transition of sg, which was read at version
// readVersion, together with the records it decided to send and, when the
// saga finished, its order's new status. If anyone else saved the saga
// since it was read, nothing is written and ErrConflict is returned: two
// replies racing for one saga cannot both apply.
func (s *Store) SaveSaga(ctx context.Context, sg *saga.Saga, readVersion int, out []message.Record) error {
	return s.inTx(ctx, "save saga", out, func(tx *sql.Tx) error {
		return saveSagaTx(ctx, tx, sg, readVersion, out)
	})
}

func saveSagaTx(ctx context.Context, tx *sql.Tx, sg *saga.Saga, readVersion int, out []message.Record) error {
	deadline, _ := sg.Deadline()
	res, err := tx.ExecContext(ctx, `
			UPDATE sagas SET state = $3, current_step = $4, version = $5, reason = $6, deadline = $7, updated_at = $8
			WHERE id = $1 AND version = $2`,
		sg.ID, readVersion, string(sg.State), sg.Current, sg.Version, sg.Reason, nullTime(deadline), sg.UpdatedAt)
	if err != nil {
		return fmt.Errorf("save saga %s: %w", sg.ID, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		var exists bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM sagas WHERE id = $1)`, sg.ID).Scan(&exists); err != nil {
			return fmt.Errorf("save saga %s: %w", sg.ID, err)
		}
		if !exists {
			return fmt.Errorf("save saga %s: %w", sg.ID, ErrNotFound)
		}
		return fmt.Errorf("save saga %s at version %d: %w", sg.ID, readVersion, ErrConflict)
	}
	for i, st := range sg.Steps {
		if _, err := tx.ExecContext(ctx, `
				UPDATE saga_steps SET status = $3, attempt = $4, tries = $5, deadline = $6, reason = $7
				WHERE saga_id = $1 AND idx = $2`,
			sg.ID, i, string(st.Status), st.Attempt, st.Tries, nullTime(st.Deadline), st.Reason); err != nil {
			return fmt.Errorf("save saga %s step %s: %w", sg.ID, st.Name, err)
		}
	}
	var stored int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM saga_events WHERE saga_id = $1`, sg.ID).Scan(&stored); err != nil {
		return fmt.Errorf("save saga %s: %w", sg.ID, err)
	}
	if err := appendEvents(ctx, tx, sg, stored); err != nil {
		return err
	}
	// The order follows its saga: confirmed, rejected or failed when it
	// ends, and pending again while an operator's replay runs.
	if _, err := tx.ExecContext(ctx, `UPDATE orders SET status = $2, updated_at = $3 WHERE id = $1 AND status <> $2`,
		sg.Subject, string(order.StatusOf(sg.State)), sg.UpdatedAt); err != nil {
		return fmt.Errorf("save saga %s: order status: %w", sg.ID, err)
	}
	// A command still held back for its backoff is superseded by any
	// later transition (an abort, say): its attempt can no longer be
	// answered, so it is withdrawn rather than sent after the newer
	// command. Rows already due stay and go first, in id order.
	if _, err := tx.ExecContext(ctx, `
			DELETE FROM outbox WHERE saga_id = $1 AND published_at IS NULL AND available_at > now()`, sg.ID); err != nil {
		return fmt.Errorf("save saga %s: withdraw held commands: %w", sg.ID, err)
	}
	return insertOutbox(ctx, tx, sg.ID, out)
}

// querier is what *sql.DB and *sql.Tx have in common, so reads can run
// inside a transaction or outside one.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// GetOrder returns an order.
func (s *Store) GetOrder(ctx context.Context, id string) (order.Order, error) {
	return getOrder(ctx, s.db, id, "")
}

func getOrder(ctx context.Context, q querier, id, lock string) (order.Order, error) {
	return scanOrder(q.QueryRowContext(ctx, `SELECT `+orderColumns+` FROM orders WHERE id = $1`+lock, id), id)
}

// OrderByKey returns the order customer placed with idempotency key key.
func (s *Store) OrderByKey(ctx context.Context, customerID, key string) (order.Order, error) {
	return scanOrder(s.db.QueryRowContext(ctx, `
		SELECT `+orderColumns+` FROM orders WHERE customer_id = $1 AND idempotency_key = $2`, customerID, key),
		"with key "+key)
}

const orderColumns = `id, customer_id, items, amount_minor, currency, status,
	coalesce(idempotency_key, ''), coalesce(fingerprint, ''), created_at, updated_at`

func scanOrder(row *sql.Row, what string) (order.Order, error) {
	var (
		o      order.Order
		items  []byte
		status string
	)
	err := row.Scan(&o.ID, &o.CustomerID, &items, &o.AmountMinor, &o.Currency, &status,
		&o.IdempotencyKey, &o.Fingerprint, &o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return o, fmt.Errorf("order %s: %w", what, ErrNotFound)
	}
	if err != nil {
		return o, fmt.Errorf("order %s: %w", what, err)
	}
	o.Status = order.Status(status)
	if err := json.Unmarshal(items, &o.Items); err != nil {
		return o, fmt.Errorf("order %s: items: %w", what, err)
	}
	return o, nil
}

// LoadSaga reads a saga with its steps and timeline, attached to its
// definition again.
func (s *Store) LoadSaga(ctx context.Context, id string) (*saga.Saga, error) {
	return s.loadSaga(ctx, s.db, `WHERE id = $1`, id)
}

// SagaOf returns the saga of definition that places subject (an order).
func (s *Store) SagaOf(ctx context.Context, definition, subject string) (*saga.Saga, error) {
	return s.loadSaga(ctx, s.db, `WHERE definition = $1 AND subject = $2`, definition, subject)
}

func (s *Store) loadSaga(ctx context.Context, q querier, where string, args ...any) (*saga.Saga, error) {
	var (
		sg    saga.Saga
		def   string
		state string
	)
	err := q.QueryRowContext(ctx, `
		SELECT id, definition, subject, state, current_step, version, reason, created_at, updated_at
		FROM sagas `+where, args...).
		Scan(&sg.ID, &def, &sg.Subject, &state, &sg.Current, &sg.Version, &sg.Reason, &sg.CreatedAt, &sg.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("saga %v: %w", args, ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("saga %v: %w", args, err)
	}
	d, ok := s.definitions[def]
	if !ok {
		return nil, fmt.Errorf("saga %s: unknown definition %q", sg.ID, def)
	}
	sg.Definition, sg.State = d, saga.State(state)

	rows, err := q.QueryContext(ctx, `
		SELECT name, status, attempt, tries, deadline, reason FROM saga_steps WHERE saga_id = $1 ORDER BY idx`, sg.ID)
	if err != nil {
		return nil, fmt.Errorf("saga %s steps: %w", sg.ID, err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			st       saga.Step
			status   string
			deadline sql.NullTime
		)
		if err := rows.Scan(&st.Name, &status, &st.Attempt, &st.Tries, &deadline, &st.Reason); err != nil {
			return nil, fmt.Errorf("saga %s steps: %w", sg.ID, err)
		}
		st.Status, st.Deadline = saga.StepStatus(status), deadline.Time
		sg.Steps = append(sg.Steps, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("saga %s steps: %w", sg.ID, err)
	}
	if len(sg.Steps) != len(d.Steps) {
		return nil, fmt.Errorf("saga %s has %d steps, its definition %s has %d", sg.ID, len(sg.Steps), def, len(d.Steps))
	}

	evs, err := q.QueryContext(ctx, `
		SELECT at, kind, step, attempt, reason FROM saga_events WHERE saga_id = $1 ORDER BY seq`, sg.ID)
	if err != nil {
		return nil, fmt.Errorf("saga %s timeline: %w", sg.ID, err)
	}
	defer evs.Close()
	for evs.Next() {
		var (
			e    saga.Event
			kind string
		)
		if err := evs.Scan(&e.At, &kind, &e.Step, &e.Attempt, &e.Reason); err != nil {
			return nil, fmt.Errorf("saga %s timeline: %w", sg.ID, err)
		}
		e.Kind = saga.EventKind(kind)
		sg.Timeline = append(sg.Timeline, e)
	}
	if err := evs.Err(); err != nil {
		return nil, fmt.Errorf("saga %s timeline: %w", sg.ID, err)
	}
	return &sg, nil
}

func insertSteps(ctx context.Context, tx *sql.Tx, sg *saga.Saga) error {
	for i, st := range sg.Steps {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO saga_steps (saga_id, idx, name, status, attempt, tries, deadline, reason)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
			sg.ID, i, st.Name, string(st.Status), st.Attempt, st.Tries, nullTime(st.Deadline), st.Reason); err != nil {
			return fmt.Errorf("saga %s step %s: %w", sg.ID, st.Name, err)
		}
	}
	return nil
}

// appendEvents inserts the timeline entries from index from on. The
// timeline is append-only: entries already stored are never rewritten,
// and a saga whose timeline is shorter than what is stored is refused.
func appendEvents(ctx context.Context, tx *sql.Tx, sg *saga.Saga, from int) error {
	if from > len(sg.Timeline) {
		return fmt.Errorf("saga %s: %d events stored, the saga has %d: %w", sg.ID, from, len(sg.Timeline), ErrConflict)
	}
	for i := from; i < len(sg.Timeline); i++ {
		e := sg.Timeline[i]
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO saga_events (saga_id, seq, at, kind, step, attempt, reason) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			sg.ID, i, e.At, string(e.Kind), e.Step, e.Attempt, e.Reason); err != nil {
			return fmt.Errorf("saga %s event %d: %w", sg.ID, i, err)
		}
	}
	return nil
}

func insertOutbox(ctx context.Context, tx *sql.Tx, sagaID string, out []message.Record) error {
	for _, r := range out {
		hs, err := json.Marshal(r.Headers)
		if err != nil {
			return fmt.Errorf("outbox: %w", err)
		}
		if r.Delay < 0 {
			return fmt.Errorf("outbox: negative delay %v", r.Delay)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO outbox (saga_id, topic, key, value, headers, available_at)
			VALUES ($1, $2, $3, $4, $5, now() + $6 * interval '1 microsecond')`,
			sagaID, r.Topic, r.Key, r.Value, hs, r.Delay.Microseconds()); err != nil {
			return fmt.Errorf("outbox: %w", err)
		}
	}
	return nil
}

// inTx runs fn in a transaction and commits if it returns nil; after a
// commit that queued records it wakes the relay.
func (s *Store) inTx(ctx context.Context, op string, out []message.Record, fn func(tx *sql.Tx) error) (err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%s: begin: %w", op, err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("%s: commit: %w", op, err)
	}
	if len(out) > 0 && s.onOutbox != nil {
		s.onOutbox()
	}
	return nil
}

func nullTime(t time.Time) sql.NullTime { return sql.NullTime{Time: t, Valid: !t.IsZero()} }

func nullString(v string) sql.NullString { return sql.NullString{String: v, Valid: v != ""} }

// mapConflict turns a unique violation into ErrConflict.
func mapConflict(err error) error {
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && pqErr.Code == "23505" {
		return fmt.Errorf("%w: %s", ErrConflict, pqErr.Constraint)
	}
	return err
}
