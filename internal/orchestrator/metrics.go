package orchestrator

import (
	"context"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/metrics"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// Gauges is what the orchestrator's gauges read at each scrape;
// *postgres.Store implements it.
type Gauges interface {
	CountSagas(ctx context.Context, state saga.State) (int, error)
	OutboxBacklog(ctx context.Context) (int, time.Duration, error)
}

// Metrics are the orchestrator's series. A nil *Metrics records nothing.
type Metrics struct {
	started  *metrics.Counter
	finished *metrics.Counter
	duration *metrics.Histogram
	replies  *metrics.Counter
	ignored  *metrics.Counter
	timeouts *metrics.Counter
	operator *metrics.Counter
}

// NewMetrics registers the orchestrator's metrics in reg; the gauges read
// g when scraped.
func NewMetrics(reg *metrics.Registry, g Gauges) *Metrics {
	m := &Metrics{
		started:  reg.Counter("saga_started_total", "Sagas started, one per order placed."),
		finished: reg.Counter("saga_finished_total", "Sagas that reached a terminal state, by state.", "state"),
		duration: reg.Histogram("saga_duration_seconds", "Time from a saga's start to its terminal state, by state.",
			[]float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300}, "state"),
		replies: reg.Counter("saga_replies_total", "Participant replies applied to a saga, by step, kind (action or compensate) and outcome.",
			"step", "kind", "outcome"),
		ignored:  reg.Counter("saga_replies_ignored_total", "Replies that changed nothing, by reason (duplicate, stale).", "reason"),
		timeouts: reg.Counter("saga_timeouts_total", "Commands whose deadline passed without a reply, by step and kind.", "step", "kind"),
		operator: reg.Counter("saga_operator_actions_total", "Operator aborts and replays.", "action"),
	}
	reg.GaugeFunc("saga_failed", "Failed (dead-lettered) sagas waiting for an operator.", func(ctx context.Context) (float64, error) {
		n, err := g.CountSagas(ctx, saga.StateFailed)
		return float64(n), err
	})
	reg.GaugeFunc("saga_in_flight", "Sagas running or compensating.", func(ctx context.Context) (float64, error) {
		r, err := g.CountSagas(ctx, saga.StateRunning)
		if err != nil {
			return 0, err
		}
		c, err := g.CountSagas(ctx, saga.StateCompensating)
		return float64(r + c), err
	})
	reg.GaugeFunc("outbox_backlog", "Outbox rows due and not yet published.", func(ctx context.Context) (float64, error) {
		n, _, err := g.OutboxBacklog(ctx)
		return float64(n), err
	})
	reg.GaugeFunc("outbox_oldest_seconds", "How long the oldest due outbox row has waited.", func(ctx context.Context) (float64, error) {
		_, age, err := g.OutboxBacklog(ctx)
		return age.Seconds(), err
	})
	return m
}

// WithMetrics makes the orchestrator record m.
func WithMetrics(m *Metrics) Option { return func(o *Orchestrator) { o.metrics = m } }

// moved records what a committed transition did to a saga.
type moved struct {
	before, after saga.State
	created, at   time.Time
}

func (m *Metrics) transition(mv moved) {
	// Every arrival in a terminal state counts: a saga that failed and was
	// replayed to compensated counts once as failed and once as
	// compensated.
	if m == nil || mv.before == mv.after || !mv.after.Terminal() {
		return
	}
	m.finished.Inc(string(mv.after))
	m.duration.Observe(mv.at.Sub(mv.created).Seconds(), string(mv.after))
}

func (m *Metrics) placed() {
	if m != nil {
		m.started.Inc()
	}
}

func (m *Metrics) reply(step string, kind saga.CommandKind, outcome saga.Outcome) {
	if m != nil {
		m.replies.Inc(step, string(kind), string(outcome))
	}
}

func (m *Metrics) ignore(reason string) {
	if m != nil {
		m.ignored.Inc(reason)
	}
}

func (m *Metrics) timeout(step string, kind saga.CommandKind) {
	if m != nil {
		m.timeouts.Inc(step, string(kind))
	}
}

func (m *Metrics) operatorAction(action string) {
	if m != nil {
		m.operator.Inc(action)
	}
}
