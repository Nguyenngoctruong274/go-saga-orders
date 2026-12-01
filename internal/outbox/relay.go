// Package outbox runs the relay that moves messages from ordersd's outbox
// table to Kafka. A saga transition writes its commands to the outbox in
// the same transaction as the saga itself; the relay publishes them
// afterwards. A crash between the two loses nothing (the rows are still
// there) and sends nothing that was not decided (they were committed).
package outbox

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
)

// Store is the outbox side of the store; *postgres.Store implements it.
type Store interface {
	RelayOutbox(ctx context.Context, limit int, publish postgres.PublishFunc) (int, error)
	PruneOutbox(ctx context.Context, olderThan time.Duration) (int64, error)
}

// Publisher sends records and reports each one's outcome;
// *kafka.Client implements it.
type Publisher interface {
	PublishEach(ctx context.Context, recs ...message.Record) []error
}

// Options tunes a Relay. Zero values take the defaults.
type Options struct {
	// Interval is how long the relay sleeps when the outbox is empty and
	// nobody woke it: the latency for rows written by another instance.
	// Default 200ms.
	Interval time.Duration
	// Batch is the most rows published per round. Default 100.
	Batch int
	// PublishTimeout bounds one round, publishing included. Default 10s.
	PublishTimeout time.Duration
	// Retention is how long published rows are kept, for inspection,
	// before they are pruned. Default 24h.
	Retention time.Duration
	// PruneEvery is how often pruning runs. Default 1m.
	PruneEvery time.Duration
	// MaxBackoff caps the wait after a failed round. Default 5s.
	MaxBackoff time.Duration
}

// Relay publishes the outbox until its context ends.
type Relay struct {
	store  Store
	pub    Publisher
	logger *slog.Logger
	opts   Options
	wake   chan struct{}
}

// New returns a Relay.
func New(store Store, pub Publisher, logger *slog.Logger, opts Options) *Relay {
	if opts.Interval <= 0 {
		opts.Interval = 200 * time.Millisecond
	}
	if opts.Batch <= 0 {
		opts.Batch = 100
	}
	if opts.PublishTimeout <= 0 {
		opts.PublishTimeout = 10 * time.Second
	}
	if opts.Retention <= 0 {
		opts.Retention = 24 * time.Hour
	}
	if opts.PruneEvery <= 0 {
		opts.PruneEvery = time.Minute
	}
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = 5 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Relay{store: store, pub: pub, logger: logger, opts: opts, wake: make(chan struct{}, 1)}
}

// Wake makes the relay run a round now rather than at its next interval.
// The store calls it after committing outbox rows; it never blocks.
func (r *Relay) Wake() {
	select {
	case r.wake <- struct{}{}:
	default: // a round is already pending
	}
}

// Round publishes one batch and returns how many rows it marked.
func (r *Relay) Round(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, r.opts.PublishTimeout)
	defer cancel()
	return r.store.RelayOutbox(ctx, r.opts.Batch, func(ctx context.Context, recs []message.Record) []error {
		return r.pub.PublishEach(ctx, recs...)
	})
}

// Run relays until ctx ends and returns nil. A full batch is followed by
// another at once; a failed round backs off, doubling up to MaxBackoff.
func (r *Relay) Run(ctx context.Context) error {
	backoff := time.Duration(0)
	lastPrune := time.Time{}
	for {
		if time.Since(lastPrune) >= r.opts.PruneEvery {
			if n, err := r.store.PruneOutbox(ctx, r.opts.Retention); err != nil && ctx.Err() == nil {
				r.logger.Warn("pruning the outbox failed", slog.Any("error", err))
			} else if n > 0 {
				r.logger.Info("outbox pruned", slog.Int64("rows", n))
			}
			lastPrune = time.Now()
		}

		n, err := r.Round(ctx)
		var wait time.Duration
		switch {
		case ctx.Err() != nil:
			return nil
		case err != nil:
			backoff = min(max(2*backoff, r.opts.Interval), r.opts.MaxBackoff)
			wait = backoff
			level := slog.LevelWarn
			if !errors.Is(err, context.DeadlineExceeded) && n == 0 {
				level = slog.LevelError
			}
			r.logger.Log(ctx, level, "outbox round failed", slog.Int("published", n), slog.Duration("retry_in", wait), slog.Any("error", err))
		case n == r.opts.Batch:
			backoff = 0
			continue // more may be waiting
		default:
			backoff = 0
			wait = r.opts.Interval
		}
		if n > 0 {
			r.logger.Debug("outbox published", slog.Int("rows", n))
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-r.wake:
			timer.Stop()
			if err != nil {
				// A wake-up does not cut a backoff short: the broker or
				// the database just failed.
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(wait):
				}
			}
		case <-timer.C:
		}
	}
}
