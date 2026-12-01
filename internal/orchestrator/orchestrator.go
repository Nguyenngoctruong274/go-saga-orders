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
}

// Orchestrator places orders and applies replies.
type Orchestrator struct {
	store  Store
	logger *slog.Logger
	now    func() time.Time
}

// New returns an Orchestrator over store.
func New(store Store, logger *slog.Logger) *Orchestrator {
	if logger == nil {
		logger = slog.Default()
	}
	return &Orchestrator{store: store, logger: logger, now: func() time.Time { return time.Now().UTC() }}
}

// PlaceOrder validates spec, creates the order and its saga, and queues
// the first command, in one transaction. The relay publishes the command;
// the order's outcome arrives later, as replies come in.
func (o *Orchestrator) PlaceOrder(ctx context.Context, spec order.Spec) (order.Order, *saga.Saga, error) {
	now := o.now()
	ord, err := order.New(spec, message.NewID(), now)
	if err != nil {
		return order.Order{}, nil, err
	}
	sg, out, err := order.Start(ord, message.NewID(), now)
	if err != nil {
		return order.Order{}, nil, err
	}
	if err := o.store.CreateOrder(ctx, ord, sg, out); err != nil {
		return order.Order{}, nil, err
	}
	o.logger.InfoContext(ctx, "order placed", slog.String("order_id", ord.ID), slog.String("saga_id", sg.ID),
		slog.Int64("amount_minor", ord.AmountMinor), slog.String("currency", ord.Currency))
	return ord, sg, nil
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
		log.InfoContext(ctx, "saga moved", slog.String("from", string(before)), slog.String("to", string(sg.State)),
			slog.Int("commands", len(out)))
		return out, nil
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, postgres.ErrDuplicate):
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
