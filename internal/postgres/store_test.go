package postgres

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/testdb"
)

// t0 is on a microsecond, PostgreSQL's resolution, so times round-trip.
var t0 = time.Date(2026, 11, 12, 9, 0, 0, 0, time.UTC)

func newStore(t *testing.T, opts ...Option) *Store {
	t.Helper()
	return NewStore(testdb.New(t, Migrate), opts...)
}

var spec = order.Spec{CustomerID: "cust-1", Currency: "VND", Items: []order.Item{
	{SKU: "TEA-1", Quantity: 2, UnitPriceMinor: 45_000},
}}

// placed creates order n with its saga started and returns them.
func placed(t *testing.T, s *Store, n int) (order.Order, *saga.Saga) {
	t.Helper()
	o, err := order.New(spec, fmt.Sprintf("order-%d", n), t0)
	if err != nil {
		t.Fatal(err)
	}
	sg, recs, err := order.Start(o, fmt.Sprintf("saga-%d", n), t0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateOrder(context.Background(), o, sg, recs); err != nil {
		t.Fatal(err)
	}
	return o, sg
}

// reply answers the command in flight of sg with outcome, as the
// orchestrator will, and returns the records the transition decided.
func reply(t *testing.T, sg *saga.Saga, o order.Order, outcome saga.Outcome, now time.Time) []message.Record {
	t.Helper()
	st := sg.Steps[sg.Current]
	next, err := sg.Apply(saga.Reply{SagaID: sg.ID, Step: st.Name, Attempt: st.Attempt, Outcome: outcome}, now)
	if err != nil {
		t.Fatal(err)
	}
	if next == nil {
		return nil
	}
	recs, err := order.Records(*next, o, "reply-id", now)
	if err != nil {
		t.Fatal(err)
	}
	return recs
}

func outboxRows(t *testing.T, s *Store) int {
	t.Helper()
	var n int
	if err := s.db.QueryRowContext(context.Background(), `SELECT count(*) FROM outbox`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestCreateOrderStoresOrderSagaAndOutboxTogether(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	o, sg := placed(t, s, 1)

	got, err := s.GetOrder(ctx, o.ID)
	if err != nil {
		t.Fatal(err)
	}
	got.CreatedAt, got.UpdatedAt = got.CreatedAt.UTC(), got.UpdatedAt.UTC()
	if !reflect.DeepEqual(got, o) {
		t.Fatalf("order round trip:\n got %+v\nwant %+v", got, o)
	}

	loaded, err := s.LoadSaga(ctx, sg.ID)
	if err != nil {
		t.Fatal(err)
	}
	sameSaga(t, loaded, sg)
	byOrder, err := s.SagaOf(ctx, order.Saga.Name, o.ID)
	if err != nil || byOrder.ID != sg.ID {
		t.Fatalf("SagaOf = %v, %v", byOrder, err)
	}

	// The reservation waits in the outbox, byte for byte what Start built.
	var pub capture
	n, err := s.RelayOutbox(ctx, 10, pub.publish)
	if err != nil || n != 1 {
		t.Fatalf("relay = %d, %v", n, err)
	}
	env, err := message.Decode(pub.recs[0])
	if err != nil {
		t.Fatal(err)
	}
	if env.Type != message.InventoryReserve || env.SagaID != sg.ID || pub.recs[0].Topic != message.TopicInventoryCommands {
		t.Fatalf("outbox record = %+v", env)
	}
}

func sameSaga(t *testing.T, got, want *saga.Saga) {
	t.Helper()
	norm := func(s *saga.Saga) saga.Saga {
		c := *s
		c.CreatedAt, c.UpdatedAt = c.CreatedAt.UTC(), c.UpdatedAt.UTC()
		c.Steps = append([]saga.Step(nil), s.Steps...)
		for i := range c.Steps {
			if !c.Steps[i].Deadline.IsZero() {
				c.Steps[i].Deadline = c.Steps[i].Deadline.UTC()
			}
		}
		c.Timeline = append([]saga.Event(nil), s.Timeline...)
		for i := range c.Timeline {
			c.Timeline[i].At = c.Timeline[i].At.UTC()
		}
		return c
	}
	if g, w := norm(got), norm(want); !reflect.DeepEqual(g, w) {
		t.Fatalf("saga round trip:\n got %+v\nwant %+v", g, w)
	}
}

func TestCreateOrderIsAllOrNothing(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	o, _ := order.New(spec, "order-x", t0)
	sg, _, _ := order.Start(o, "saga-x", t0)
	// A record the outbox refuses (empty topic) aborts the whole creation.
	err := s.CreateOrder(ctx, o, sg, []message.Record{{Topic: "", Key: []byte("k"), Value: []byte("v")}})
	if err == nil {
		t.Fatal("bad outbox row accepted")
	}
	if _, err := s.GetOrder(ctx, o.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("order after a failed creation: %v", err)
	}
	if _, err := s.LoadSaga(ctx, sg.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("saga after a failed creation: %v", err)
	}

	placed(t, s, 1)
	o1, _ := order.New(spec, "order-1", t0)
	again, recs, _ := order.Start(o1, "saga-other", t0)
	if err := s.CreateOrder(ctx, o1, again, recs); !errors.Is(err, ErrConflict) {
		t.Fatalf("second order with the same id: %v", err)
	}
	if err := s.CreateOrder(ctx, o, again, nil); err == nil {
		t.Fatal("a saga about another order accepted")
	}
	if n := outboxRows(t, s); n != 1 {
		t.Fatalf("%d outbox rows, want only the first order's", n)
	}
}

func TestSaveSagaWritesTheTransitionAndItsCommands(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	o, _ := placed(t, s, 1)

	sg, err := s.LoadSaga(ctx, "saga-1")
	if err != nil {
		t.Fatal(err)
	}
	read := sg.Version
	recs := reply(t, sg, o, saga.OutcomeSucceeded, t0.Add(time.Second))
	if len(recs) != 1 || recs[0].Topic != message.TopicPaymentCommands {
		t.Fatalf("after reserve: %+v", recs)
	}
	if err := s.SaveSaga(ctx, sg, read, recs); err != nil {
		t.Fatal(err)
	}
	loaded, err := s.LoadSaga(ctx, sg.ID)
	if err != nil {
		t.Fatal(err)
	}
	sameSaga(t, loaded, sg)
	if loaded.Steps[0].Status != saga.StepSucceeded || loaded.Steps[1].Status != saga.StepRunning || loaded.Version != read+1 {
		t.Fatalf("stored steps %+v version %d", loaded.Steps, loaded.Version)
	}
	if n := outboxRows(t, s); n != 2 {
		t.Fatalf("%d outbox rows, want reserve and authorize", n)
	}
	if got, _ := s.GetOrder(ctx, o.ID); got.Status != order.StatusPending {
		t.Fatalf("order status %s while the saga runs", got.Status)
	}
}

func TestTerminalSagasSetTheOrderStatus(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		outcomes []saga.Outcome
		want     order.Status
	}{
		{"confirmed", []saga.Outcome{saga.OutcomeSucceeded, saga.OutcomeSucceeded, saga.OutcomeSucceeded}, order.StatusConfirmed},
		{"stock refused", []saga.Outcome{saga.OutcomeFailed}, order.StatusRejected},
		{"card declined", []saga.Outcome{saga.OutcomeSucceeded, saga.OutcomeFailed, saga.OutcomeSucceeded}, order.StatusRejected},
		{"release refused", []saga.Outcome{saga.OutcomeSucceeded, saga.OutcomeFailed, saga.OutcomeFailed}, order.StatusFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStore(t)
			o, _ := placed(t, s, 1)
			now := t0
			for _, out := range tc.outcomes {
				now = now.Add(time.Second)
				sg, err := s.LoadSaga(ctx, "saga-1")
				if err != nil {
					t.Fatal(err)
				}
				read := sg.Version
				recs := reply(t, sg, o, out, now)
				if err := s.SaveSaga(ctx, sg, read, recs); err != nil {
					t.Fatal(err)
				}
			}
			got, err := s.GetOrder(ctx, o.ID)
			if err != nil || got.Status != tc.want {
				t.Fatalf("order status %s, %v; want %s", got.Status, err, tc.want)
			}
			sg, _ := s.LoadSaga(ctx, "saga-1")
			if !sg.Terminal() || sg.Current != -1 {
				t.Fatalf("saga %s current %d", sg.State, sg.Current)
			}
		})
	}
}

func TestSaveSagaRefusesAStaleVersion(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	o, _ := placed(t, s, 1)

	// Two replies race: both read version v, both decide, one saves.
	a, _ := s.LoadSaga(ctx, "saga-1")
	b, _ := s.LoadSaga(ctx, "saga-1")
	read := a.Version
	recsA := reply(t, a, o, saga.OutcomeSucceeded, t0.Add(time.Second))
	recsB := reply(t, b, o, saga.OutcomeFailed, t0.Add(time.Second))
	if err := s.SaveSaga(ctx, a, read, recsA); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSaga(ctx, b, read, recsB); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale save: %v, want ErrConflict", err)
	}
	loaded, _ := s.LoadSaga(ctx, "saga-1")
	sameSaga(t, loaded, a)
	if n := outboxRows(t, s); n != 2 {
		t.Fatalf("%d outbox rows: the losing transition's commands must not be queued", n)
	}

	missing := *a
	missing.ID = "saga-nope"
	if err := s.SaveSaga(ctx, &missing, 0, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("save of an unknown saga: %v", err)
	}
	// A timeline shorter than what is stored is never written back.
	short := *loaded
	short.Timeline = short.Timeline[:1]
	short.Version++
	if err := s.SaveSaga(ctx, &short, loaded.Version, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("shortened timeline: %v", err)
	}
}

func TestConcurrentSavesExactlyOneWins(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	o, _ := placed(t, s, 1)
	const writers = 12
	var (
		wg   sync.WaitGroup
		wins atomic.Int32
	)
	start := make(chan struct{})
	for range writers {
		sg, err := s.LoadSaga(ctx, "saga-1")
		if err != nil {
			t.Fatal(err)
		}
		read := sg.Version
		recs := reply(t, sg, o, saga.OutcomeSucceeded, t0.Add(time.Second))
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			err := s.SaveSaga(ctx, sg, read, recs)
			switch {
			case err == nil:
				wins.Add(1)
			case !errors.Is(err, ErrConflict):
				t.Error(err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("%d of %d concurrent saves won, want exactly 1", wins.Load(), writers)
	}
	if n := outboxRows(t, s); n != 2 {
		t.Fatalf("%d outbox rows, want 2", n)
	}
}

func TestSchemaRefusesImpossibleRows(t *testing.T) {
	s := newStore(t)
	placed(t, s, 1)
	for _, q := range []string{
		`UPDATE sagas SET current_step = -1`,                  // running with nothing in flight
		`UPDATE sagas SET deadline = NULL`,                    // in flight without a deadline
		`UPDATE sagas SET state = 'completed'`,                // finished with a step in flight
		`UPDATE sagas SET state = 'paused'`,                   // no such state
		`UPDATE saga_steps SET deadline = NULL WHERE idx = 0`, // running step without a deadline
		`UPDATE saga_steps SET status = 'lost'`,               // no such status
		`UPDATE orders SET amount_minor = 0`,                  // free orders do not exist
		`UPDATE orders SET currency = 'dong'`,                 // not ISO 4217
		`UPDATE orders SET status = 'shipped'`,                // not a status
		`INSERT INTO sagas SELECT 'saga-2', definition, subject, state, current_step, version, reason, deadline, created_at, updated_at FROM sagas`, // second saga for one order
	} {
		if _, err := s.db.ExecContext(context.Background(), q); err == nil {
			t.Errorf("accepted: %s", q)
		}
	}
}

func TestLoadErrors(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	if _, err := s.LoadSaga(ctx, "nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing saga: %v", err)
	}
	if _, err := s.GetOrder(ctx, "nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing order: %v", err)
	}
	placed(t, s, 1)
	other := NewStore(s.db, WithDefinitions()) // knows place_order (the default) only
	if _, err := other.LoadSaga(ctx, "saga-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(context.Background(), `UPDATE sagas SET definition = 'refund'`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LoadSaga(ctx, "saga-1"); err == nil {
		t.Fatal("saga of an unknown definition loaded")
	}
}

func TestOnOutboxRunsAfterCommitsThatQueueRecords(t *testing.T) {
	var calls atomic.Int32
	s := newStore(t, OnOutbox(func() { calls.Add(1) }))
	ctx := context.Background()
	o, _ := placed(t, s, 1)
	if calls.Load() != 1 {
		t.Fatalf("calls after create = %d", calls.Load())
	}
	sg, _ := s.LoadSaga(ctx, "saga-1")
	read := sg.Version
	recs := reply(t, sg, o, saga.OutcomeSucceeded, t0)
	_ = s.SaveSaga(ctx, sg, read, recs)
	// A transition that queues nothing does not wake the relay.
	sg2, _ := s.LoadSaga(ctx, "saga-1")
	read = sg2.Version
	_, _ = sg2.Abort("operator", t0) // queues a release; build none to test the empty case
	_ = s.SaveSaga(ctx, sg2, read, nil)
	if calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2", calls.Load())
	}
}
