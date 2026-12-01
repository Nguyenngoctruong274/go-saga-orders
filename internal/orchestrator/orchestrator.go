// Package orchestrator drives the place-order saga: it starts a saga for
// every new order and moves it on with every reply from a participant.
// It keeps no state of its own. Everything it knows is in the database,
// read and written in one transaction per message, so any number of
// ordersd instances can run it and any of them can crash at any point.
package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// Group is the consumer group of the orchestrators on saga.replies.
const Group = "ordersd-orchestrator"

// Store is what the orchestrator needs from ordersd's database;
// *postgres.Store implements it.
type Store interface {
	CreateOrder(ctx context.Context, o order.Order, sg *saga.Saga, out []message.Record) error
	ProcessReply(ctx context.Context, messageID, sagaID string, decide postgres.Decide) error
	PruneInbox(ctx context.Context, olderThan time.Duration) (int64, error)
	UpdateSaga(ctx context.Context, sagaID string, decide postgres.Decide) error
	DueSagas(ctx context.Context, now time.Time, limit int) ([]string, error)
	FailedSagas(ctx context.Context, limit int) ([]postgres.DeadLetter, error)
	OrderByKey(ctx context.Context, customerID, key string) (order.Order, error)
	GetOrder(ctx context.Context, id string) (order.Order, error)
	LoadSaga(ctx context.Context, id string) (*saga.Saga, error)
	SagaOf(ctx context.Context, definition, subject string) (*saga.Saga, error)
	ListSagas(ctx context.Context, f postgres.SagaFilter) ([]postgres.SagaSummary, postgres.SagaCursor, error)
}

// Orchestrator places orders and applies replies.
type Orchestrator struct {
	store   Store
	logger  *slog.Logger
	now     func() time.Time
	metrics *Metrics
}

// Option configures an Orchestrator.
type Option func(*Orchestrator)

// WithClock replaces the wall clock the orchestrator stamps transitions
// with and judges deadlines by; tests use it to make timeouts happen
// without waiting for them.
func WithClock(now func() time.Time) Option { return func(o *Orchestrator) { o.now = now } }

// New returns an Orchestrator over store.
func New(store Store, logger *slog.Logger, opts ...Option) *Orchestrator {
	if logger == nil {
		logger = slog.Default()
	}
	// PostgreSQL keeps microseconds: stamping at that resolution makes an
	// order read back equal to the one just placed.
	o := &Orchestrator{store: store, logger: logger, now: func() time.Time { return time.Now().UTC().Truncate(time.Microsecond) }}
	for _, opt := range opts {
		opt(o)
	}
	return o
}

// Placed is the result of PlaceOrder.
type Placed struct {
	Order order.Order
	Saga  *saga.Saga
	// Existing is true when the request repeated an idempotency key: the
	// order was placed by an earlier request and nothing new was done.
	Existing bool
}

// ErrKeyReused: an idempotency key the customer already used for a
// different order.
var ErrKeyReused = errors.New("idempotency key already used for a different order")

// PlaceOrder validates spec, creates the order and its saga, and queues
// the first command, in one transaction. The relay publishes the command;
// the order's outcome arrives later, as replies come in.
//
// With an idempotency key, a repeat of a request (a client retrying after
// a timeout) returns the order the first one placed, whatever became of
// it; the same key with a different order is ErrKeyReused. Two identical
// requests racing are settled by the unique index: the loser finds the
// winner's order.
func (o *Orchestrator) PlaceOrder(ctx context.Context, spec order.Spec) (Placed, error) {
	now := o.now()
	ord, err := order.New(spec, message.NewID(), now)
	if err != nil {
		return Placed{}, err
	}
	if spec.IdempotencyKey != "" {
		if p, found, err := o.existing(ctx, ord); found || err != nil {
			return p, err
		}
	}
	sg, out, err := order.Start(ord, message.NewID(), now)
	if err != nil {
		return Placed{}, err
	}
	if err := o.store.CreateOrder(ctx, ord, sg, out); err != nil {
		if errors.Is(err, postgres.ErrDuplicateKey) {
			if p, found, err := o.existing(ctx, ord); found || err != nil {
				return p, err
			}
		}
		return Placed{}, err
	}
	o.metrics.placed()
	o.logger.InfoContext(ctx, "order placed", slog.String("order_id", ord.ID), slog.String("saga_id", sg.ID),
		slog.Int64("amount_minor", ord.AmountMinor), slog.String("currency", ord.Currency))
	return Placed{Order: ord, Saga: sg}, nil
}

// existing looks up the order placed with ord's idempotency key.
func (o *Orchestrator) existing(ctx context.Context, ord order.Order) (Placed, bool, error) {
	prev, err := o.store.OrderByKey(ctx, ord.CustomerID, ord.IdempotencyKey)
	if errors.Is(err, postgres.ErrNotFound) {
		return Placed{}, false, nil
	}
	if err != nil {
		return Placed{}, false, err
	}
	if prev.Fingerprint != ord.Fingerprint {
		return Placed{}, true, fmt.Errorf("%w: key %q", ErrKeyReused, ord.IdempotencyKey)
	}
	sg, err := o.store.SagaOf(ctx, order.Saga.Name, prev.ID)
	if err != nil {
		return Placed{}, false, err
	}
	return Placed{Order: prev, Saga: sg, Existing: true}, true, nil
}

// Order returns an order with its saga.
func (o *Orchestrator) Order(ctx context.Context, id string) (order.Order, *saga.Saga, error) {
	ord, err := o.store.GetOrder(ctx, id)
	if err != nil {
		return order.Order{}, nil, err
	}
	sg, err := o.store.SagaOf(ctx, order.Saga.Name, id)
	if err != nil {
		return order.Order{}, nil, err
	}
	return ord, sg, nil
}

// Saga returns a saga with its steps and timeline.
func (o *Orchestrator) Saga(ctx context.Context, id string) (*saga.Saga, error) {
	return o.store.LoadSaga(ctx, id)
}

// Sagas returns a page of sagas, newest first.
func (o *Orchestrator) Sagas(ctx context.Context, f postgres.SagaFilter) ([]postgres.SagaSummary, postgres.SagaCursor, error) {
	return o.store.ListSagas(ctx, f)
}

// ErrNotAbortable: Abort was asked for a saga that is already
// compensating or finished.
var ErrNotAbortable = errors.New("saga cannot be aborted")

// Abort stops a saga that has not finished going forward and compensates
// what it did; the step in flight, whose outcome is unknown, is undone
// too. reason says who and why, and becomes the order's reason.
func (o *Orchestrator) Abort(ctx context.Context, sagaID, reason string) (*saga.Saga, error) {
	if reason == "" {
		return nil, errors.New("abort: a reason is required")
	}
	var (
		aborted *saga.Saga
		mv      moved
	)
	err := o.store.UpdateSaga(ctx, sagaID, func(sg *saga.Saga, ord order.Order) ([]message.Record, error) {
		now := o.now()
		before := sg.State
		next, err := sg.Abort(reason, now)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrNotAbortable, err)
		}
		aborted = sg
		out, err := o.follow(sg, ord, next, "", now)
		mv = moved{before: before, after: sg.State, created: sg.CreatedAt, at: now}
		return out, err
	})
	if err != nil {
		return nil, fmt.Errorf("abort saga %s: %w", sagaID, err)
	}
	o.metrics.operatorAction("abort")
	o.metrics.transition(mv)
	o.logger.WarnContext(ctx, "saga aborted", slog.String("saga_id", sagaID),
		slog.String("order_id", aborted.Subject), slog.String("reason", reason))
	return aborted, nil
}

// HandleReply is the kafka.Handler for saga.replies. A record that is not
// a valid reply, or names a saga that does not exist, can never be
// applied and is dead-lettered (kafka.Permanent); a database error is
// returned as is, so the consumer retries the record in place.
func (o *Orchestrator) HandleReply(ctx context.Context, rec message.Record) error {
	env, err := message.Decode(rec)
	if err != nil {
		return kafka.Permanent(err)
	}
	r, err := env.Reply()
	if err != nil {
		return kafka.Permanent(err)
	}
	log := o.logger.With(slog.String("saga_id", env.SagaID), slog.String("message_id", env.ID),
		slog.String("step", env.Step), slog.Int("attempt", env.Attempt), slog.String("outcome", env.Outcome))

	var (
		mv      moved
		applied bool
		kind    saga.CommandKind
	)
	err = o.store.ProcessReply(ctx, env.ID, env.SagaID, func(sg *saga.Saga, ord order.Order) ([]message.Record, error) {
		now := o.now()
		before := sg.State
		next, err := sg.Apply(r, now)
		switch {
		case errors.Is(err, saga.ErrStaleReply), errors.Is(err, saga.ErrTerminal):
			// A reply to an attempt that was retried or timed out, or to a
			// saga that already ended. Ignoring it is correct; the inbox
			// records it so it is not looked at again.
			log.InfoContext(ctx, "reply ignored", slog.String("reason", err.Error()))
			return nil, nil
		case err != nil:
			// The reply quotes the live attempt but does not fit the saga's
			// state: nothing sensible to do with it, and retrying will not
			// change that.
			log.WarnContext(ctx, "reply not applicable", slog.Any("error", err))
			return nil, nil
		}
		out, err := o.follow(sg, ord, next, env.ID, now)
		if err != nil {
			return nil, err
		}
		applied, mv = true, moved{before: before, after: sg.State, created: sg.CreatedAt, at: now}
		kind = saga.KindAction
		if before == saga.StateCompensating {
			kind = saga.KindCompensate
		}
		log.InfoContext(ctx, "saga moved", slog.String("from", string(before)), slog.String("to", string(sg.State)),
			slog.Int("commands", len(out)))
		return out, nil
	})
	switch {
	case err == nil:
		if applied {
			o.metrics.reply(r.Step, kind, r.Outcome)
			o.metrics.transition(mv)
		} else {
			o.metrics.ignore("stale")
		}
		return nil
	case errors.Is(err, postgres.ErrDuplicate):
		o.metrics.ignore("duplicate")
		log.DebugContext(ctx, "duplicate reply dropped")
		return nil
	case errors.Is(err, postgres.ErrNotFound):
		return kafka.Permanent(err)
	default:
		return fmt.Errorf("handle reply %s: %w", env.ID, err)
	}
}

// follow turns the command a transition decided into records. The confirm
// step is local: marking the order confirmed is the saga completing, so
// it is applied here, in the same transaction, instead of being sent
// anywhere.
func (o *Orchestrator) follow(sg *saga.Saga, ord order.Order, next *saga.Command, causation string, now time.Time) ([]message.Record, error) {
	for next != nil && next.Name == order.ConfirmCommand {
		var err error
		next, err = sg.Apply(saga.Reply{SagaID: next.SagaID, Step: next.Step, Attempt: next.Attempt, Outcome: saga.OutcomeSucceeded}, now)
		if err != nil {
			return nil, fmt.Errorf("confirm order %s: %w", ord.ID, err)
		}
	}
	if next == nil {
		return nil, nil
	}
	return order.Records(*next, ord, causation, now)
}

// PruneInbox removes inbox entries older than retention every interval
// until ctx ends. Retention must exceed the retention of saga.replies, or
// a reply replayed from Kafka could be processed twice.
func (o *Orchestrator) PruneInbox(ctx context.Context, retention, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if n, err := o.store.PruneInbox(ctx, retention); err != nil && ctx.Err() == nil {
			o.logger.Warn("pruning the inbox failed", slog.Any("error", err))
		} else if n > 0 {
			o.logger.Info("inbox pruned", slog.Int64("rows", n))
		}
	}
}

// sweepBatch bounds how many overdue sagas one sweep handles; a larger
// backlog is worked off by the sweeps that follow at once.
const sweepBatch = 100

// SweepTimeouts applies Timeout to every saga whose command in flight is
// overdue: the command is sent again after its backoff while attempts
// remain, and after the last one the step is compensated (or, for a
// compensation, the saga fails and is dead-lettered). Each saga is its
// own transaction under its row lock, so a reply racing the sweep wins or
// loses cleanly: whichever comes second finds the attempt settled. It
// returns how many sagas moved; failures are logged, joined and returned
// after the others are done.
func (o *Orchestrator) SweepTimeouts(ctx context.Context) (int, error) {
	now := o.now()
	ids, err := o.store.DueSagas(ctx, now, sweepBatch)
	if err != nil {
		return 0, err
	}
	var (
		count int
		errs  []error
	)
	for _, id := range ids {
		log := o.logger.With(slog.String("saga_id", id))
		var (
			changed bool
			mv      moved
			step    string
			kind    saga.CommandKind
		)
		err := o.store.UpdateSaga(ctx, id, func(sg *saga.Saga, ord order.Order) ([]message.Record, error) {
			before := sg.State
			step, kind = "", saga.KindAction
			if sg.Current >= 0 {
				step = sg.Steps[sg.Current].Name
			}
			if before == saga.StateCompensating {
				kind = saga.KindCompensate
			}
			next, err := sg.Timeout(now)
			switch {
			case errors.Is(err, saga.ErrNotDue), errors.Is(err, saga.ErrTerminal), errors.Is(err, saga.ErrInvalidState):
				// A reply got there first.
				return nil, nil
			case err != nil:
				return nil, err
			}
			changed = true
			out, err := o.follow(sg, ord, next, "", now)
			if err != nil {
				return nil, err
			}
			mv = moved{before: before, after: sg.State, created: sg.CreatedAt, at: now}
			attrs := []any{slog.String("step", step), slog.String("from", string(before)), slog.String("to", string(sg.State))}
			if next != nil {
				attrs = append(attrs, slog.Int("attempt", next.Attempt), slog.Duration("backoff", next.Delay))
			}
			if sg.State == saga.StateFailed {
				log.ErrorContext(ctx, "saga dead-lettered: compensation timed out", append(attrs, slog.String("reason", sg.Reason))...)
			} else {
				log.WarnContext(ctx, "command timed out", attrs...)
			}
			return out, nil
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("timeout saga %s: %w", id, err))
			continue
		}
		if changed {
			count++
			o.metrics.timeout(step, kind)
			o.metrics.transition(mv)
		}
	}
	return count, errors.Join(errs...)
}

// RunTimeouts sweeps every interval until ctx ends, and again at once when
// a sweep filled its batch.
func (o *Orchestrator) RunTimeouts(ctx context.Context, every time.Duration) {
	t := time.NewTimer(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		n, err := o.SweepTimeouts(ctx)
		if err != nil && ctx.Err() == nil {
			o.logger.Warn("timeout sweep failed", slog.Any("error", err))
		}
		if n >= sweepBatch {
			t.Reset(0)
		} else {
			t.Reset(every)
		}
	}
}

// ErrNotFailed: Replay was asked for a saga that is not failed.
var ErrNotFailed = errors.New("saga is not failed")

// Replay sends a failed saga's failed compensation again, with fresh
// attempts, once an operator has fixed whatever refused it; note records
// who and why on the saga's timeline. The order goes back to pending
// until the saga finishes again. It returns the saga as saved.
func (o *Orchestrator) Replay(ctx context.Context, sagaID, note string) (*saga.Saga, error) {
	if note == "" {
		return nil, errors.New("replay: a note saying who replays and why is required")
	}
	var replayed *saga.Saga
	err := o.store.UpdateSaga(ctx, sagaID, func(sg *saga.Saga, ord order.Order) ([]message.Record, error) {
		now := o.now()
		next, err := sg.Replay(note, now)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrNotFailed, err)
		}
		replayed = sg
		return o.follow(sg, ord, next, "", now)
	})
	if err != nil {
		return nil, fmt.Errorf("replay saga %s: %w", sagaID, err)
	}
	o.metrics.operatorAction("replay")
	o.logger.WarnContext(ctx, "saga replayed by an operator", slog.String("saga_id", sagaID),
		slog.String("order_id", replayed.Subject), slog.String("note", note))
	return replayed, nil
}

// DeadLetters lists up to limit failed sagas, the longest waiting first.
func (o *Orchestrator) DeadLetters(ctx context.Context, limit int) ([]postgres.DeadLetter, error) {
	return o.store.FailedSagas(ctx, limit)
}
