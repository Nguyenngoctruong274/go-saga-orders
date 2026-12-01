package orchestrator

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/metrics"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/testdb"
)

// clock is a settable clock for the orchestrator.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

func newClockedFixture(t *testing.T) (*fixture, *clock) {
	t.Helper()
	c := &clock{t: time.Now().UTC().Truncate(time.Microsecond)}
	db := testdb.New(t, postgres.Migrate)
	st := postgres.NewStore(db)
	return &fixture{db: db, store: st, orch: New(st, quiet, WithClock(c.now))}, c
}

// expire moves the clock to the deadline of the saga's command in flight
// and sweeps, expecting moved sagas to move.
func (f *fixture) expire(t *testing.T, c *clock, orderID string, moved int) *saga.Saga {
	t.Helper()
	_, sg := f.status(t, orderID)
	d, ok := sg.Deadline()
	if !ok {
		t.Fatalf("saga %s has nothing in flight", sg.State)
	}
	c.set(d.Add(-time.Microsecond))
	if n, err := f.orch.SweepTimeouts(context.Background()); err != nil || n != 0 {
		t.Fatalf("sweep before the deadline moved %d, %v", n, err)
	}
	c.set(d)
	if n, err := f.orch.SweepTimeouts(context.Background()); err != nil || n != moved {
		t.Fatalf("sweep at the deadline moved %d, %v; want %d", n, err, moved)
	}
	_, sg = f.status(t, orderID)
	return sg
}

func TestLostRepliesAreRetriedWithBackoffThenCompensated(t *testing.T) {
	f, c := newClockedFixture(t)
	ord := f.place(t)
	f.only(t, message.InventoryReserve)

	// Attempts 2 and 3 go out after a backoff; the deadline counts from
	// the end of it.
	for _, want := range []struct {
		attempt int
		backoff time.Duration
	}{{2, 500 * time.Millisecond}, {3, time.Second}} {
		sg := f.expire(t, c, ord.ID, 1)
		st := sg.Steps[0]
		if sg.State != saga.StateRunning || st.Attempt != want.attempt || !st.Deadline.Equal(c.now().Add(want.backoff+10*time.Second)) {
			t.Fatalf("after a timeout: %s, reserve %+v; want attempt %d due %s", sg.State, st, want.attempt, c.now().Add(want.backoff+10*time.Second))
		}
		f.held(t, 1)
		if cmd := f.only(t, message.InventoryReserve); cmd.Attempt != want.attempt {
			t.Fatalf("resent attempt %d", cmd.Attempt)
		}
	}
	// The third attempt is the last: its timeout gives up on the step.
	// Whether the stock was reserved is unknown, so it is released.
	sg := f.expire(t, c, ord.ID, 1)
	if sg.State != saga.StateCompensating || sg.Steps[0].Status != saga.StepCompensating {
		t.Fatalf("after the last timeout: %s, %+v", sg.State, sg.Steps[0])
	}
	release := f.only(t, message.InventoryRelease) // a first attempt: no backoff
	f.handle(t, answer(t, release, saga.OutcomeSucceeded, ""))
	st, sg := f.status(t, ord.ID)
	if st != order.StatusRejected || !strings.Contains(sg.Reason, "step reserve timed out: no reply after 3 attempts") {
		t.Fatalf("order %s, reason %q", st, sg.Reason)
	}
}

func TestAReplyBeforeTheSweepWins(t *testing.T) {
	f, c := newClockedFixture(t)
	ord := f.place(t)
	reserve := f.only(t, message.InventoryReserve)
	_, sg := f.status(t, ord.ID)
	d, _ := sg.Deadline()

	// The reply lands just before the deadline; the sweep that runs at the
	// old deadline finds the pay step in flight with a fresh one.
	c.set(d.Add(-time.Millisecond))
	f.handle(t, answer(t, reserve, saga.OutcomeSucceeded, ""))
	c.set(d)
	if n, err := f.orch.SweepTimeouts(context.Background()); err != nil || n != 0 {
		t.Fatalf("sweep moved %d, %v", n, err)
	}
	pay := f.only(t, message.PaymentAuthorize)
	// And a reply to an attempt the sweep already retried is stale: it
	// arrived too late to count, whatever it says.
	sg = f.expire(t, c, ord.ID, 1)
	f.held(t, 1)
	f.only(t, message.PaymentAuthorize)
	before := sg.Version
	f.handle(t, answer(t, pay, saga.OutcomeFailed, "late decline"))
	if _, sg := f.status(t, ord.ID); sg.Version != before {
		t.Fatal("a stale reply moved the saga")
	}
}

func TestTimedOutCompensationIsDeadLetteredAndReplayed(t *testing.T) {
	f, c := newClockedFixture(t)
	ord := f.place(t)
	f.handle(t, answer(t, f.only(t, message.InventoryReserve), saga.OutcomeSucceeded, ""))
	f.handle(t, answer(t, f.only(t, message.PaymentAuthorize), saga.OutcomeFailed, "declined"))
	f.only(t, message.InventoryRelease)

	// inventoryd is down: the release times out three times.
	for range 2 {
		f.expire(t, c, ord.ID, 1)
		f.held(t, 1)
		f.only(t, message.InventoryRelease)
	}
	sg := f.expire(t, c, ord.ID, 1)
	if st, _ := f.status(t, ord.ID); st != order.StatusFailed || sg.State != saga.StateFailed {
		t.Fatalf("order %s, saga %s", st, sg.State)
	}
	if got := f.sent(t); len(got) != 0 {
		t.Fatalf("a failed saga sent %d commands", len(got))
	}
	dead, err := f.orch.DeadLetters(context.Background(), 10)
	if err != nil || len(dead) != 1 || dead[0].OrderID != ord.ID || !strings.Contains(dead[0].Reason, "compensation of reserve timed out") {
		t.Fatalf("dead letters %+v, %v", dead, err)
	}
	// A failed saga has no deadline: later sweeps leave it alone.
	c.set(c.now().Add(time.Hour))
	if n, err := f.orch.SweepTimeouts(context.Background()); err != nil || n != 0 {
		t.Fatalf("sweep of a failed saga moved %d, %v", n, err)
	}

	// The operator brings inventoryd back and replays.
	if _, err := f.orch.Replay(context.Background(), sg.ID, ""); err == nil {
		t.Fatal("a replay without a note was accepted")
	}
	replayed, err := f.orch.Replay(context.Background(), sg.ID, "truong: inventoryd restored")
	if err != nil {
		t.Fatal(err)
	}
	if replayed.State != saga.StateCompensating {
		t.Fatalf("replayed saga is %s", replayed.State)
	}
	if st, _ := f.status(t, ord.ID); st != order.StatusPending {
		t.Fatalf("order during the replay is %s", st)
	}
	release := f.only(t, message.InventoryRelease) // fresh attempts, no backoff
	f.handle(t, answer(t, release, saga.OutcomeSucceeded, ""))
	st, sg := f.status(t, ord.ID)
	if st != order.StatusRejected || sg.State != saga.StateCompensated {
		t.Fatalf("after the replayed release: order %s, saga %s", st, sg.State)
	}
	if dead, _ := f.orch.DeadLetters(context.Background(), 10); len(dead) != 0 {
		t.Fatalf("still dead-lettered: %+v", dead)
	}
	// Replaying a saga that is not failed is refused and changes nothing.
	if _, err := f.orch.Replay(context.Background(), sg.ID, "again"); !errors.Is(err, ErrNotFailed) || !errors.Is(err, saga.ErrInvalidState) {
		t.Fatalf("replay of a compensated saga: %v", err)
	}
	if _, err := f.orch.Replay(context.Background(), "no-such-saga", "x"); !errors.Is(err, postgres.ErrNotFound) {
		t.Fatalf("replay of an unknown saga: %v", err)
	}
}

func TestRunTimeoutsSweepsOnItsOwn(t *testing.T) {
	f, c := newClockedFixture(t)
	ord := f.place(t)
	f.only(t, message.InventoryReserve)
	_, sg := f.status(t, ord.ID)
	d, _ := sg.Deadline()
	c.set(d)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.orch.RunTimeouts(ctx, 10*time.Millisecond)
	}()
	defer func() {
		cancel()
		<-done
	}()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, sg := f.status(t, ord.ID); sg.Steps[0].Attempt == 2 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("RunTimeouts did not retry the overdue reserve")
		}
	}
}

func TestIdempotentPlaceOrder(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	keyed := spec
	keyed.IdempotencyKey = "checkout-42"
	first, err := f.orch.PlaceOrder(ctx, keyed)
	if err != nil || first.Existing {
		t.Fatalf("first = %+v, %v", first, err)
	}
	reserve := f.only(t, message.InventoryReserve)
	// A retry, even after the order moved on, returns it as it is now and
	// queues nothing.
	f.handle(t, answer(t, reserve, saga.OutcomeFailed, "out of stock"))
	again, err := f.orch.PlaceOrder(ctx, keyed)
	if err != nil || !again.Existing || again.Order.ID != first.Order.ID || again.Order.Status != order.StatusRejected || again.Saga.ID != first.Saga.ID {
		t.Fatalf("retry = %+v, %v", again, err)
	}
	if got := f.sent(t); len(got) != 0 {
		t.Fatalf("a retried request queued %d commands", len(got))
	}
	// The same key for a different order is refused.
	changed := keyed
	changed.Items = []order.Item{{SKU: "TEA-1", Quantity: 3, UnitPriceMinor: 45_000}}
	if _, err := f.orch.PlaceOrder(ctx, changed); !errors.Is(err, ErrKeyReused) {
		t.Fatalf("reused key: %v", err)
	}

	// Concurrent identical requests: one order.
	racing := spec
	racing.IdempotencyKey = "checkout-race"
	var (
		wg  sync.WaitGroup
		mu  sync.Mutex
		ids = map[string]int{}
	)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, err := f.orch.PlaceOrder(ctx, racing)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			ids[p.Order.ID]++
			mu.Unlock()
		}()
	}
	wg.Wait()
	if len(ids) != 1 {
		t.Fatalf("8 racing requests placed %d orders", len(ids))
	}
	if got := f.sent(t); len(got) != 1 {
		t.Fatalf("8 racing requests queued %d reservations", len(got))
	}
}

func TestAbort(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	ord := f.place(t)
	f.handle(t, answer(t, f.only(t, message.InventoryReserve), saga.OutcomeSucceeded, ""))
	pay := f.only(t, message.PaymentAuthorize)

	if _, err := f.orch.Abort(ctx, "x", ""); err == nil {
		t.Fatal("an abort without a reason was accepted")
	}
	_, sg := f.status(t, ord.ID)
	aborted, err := f.orch.Abort(ctx, sg.ID, "support: customer cancelled by phone")
	if err != nil {
		t.Fatal(err)
	}
	if aborted.State != saga.StateCompensating || aborted.Steps[1].Status != saga.StepCompensating {
		t.Fatalf("aborted saga %s, pay %+v", aborted.State, aborted.Steps[1])
	}
	// The payment's outcome is unknown, so it is voided first.
	void := f.only(t, message.PaymentVoid)
	f.handle(t, answer(t, pay, saga.OutcomeSucceeded, "")) // stale now
	f.handle(t, answer(t, void, saga.OutcomeSucceeded, ""))
	f.handle(t, answer(t, f.only(t, message.InventoryRelease), saga.OutcomeSucceeded, ""))
	st, sg := f.status(t, ord.ID)
	if st != order.StatusRejected || sg.Reason != "aborted: support: customer cancelled by phone" {
		t.Fatalf("order %s, reason %q", st, sg.Reason)
	}
	if _, err := f.orch.Abort(ctx, sg.ID, "again"); !errors.Is(err, ErrNotAbortable) {
		t.Fatalf("abort of a finished saga: %v", err)
	}
	if _, err := f.orch.Abort(ctx, "no-such-saga", "x"); !errors.Is(err, postgres.ErrNotFound) {
		t.Fatalf("abort of an unknown saga: %v", err)
	}
}

func TestTimeoutAndOperatorMetrics(t *testing.T) {
	f, c := newClockedFixture(t)
	reg := metrics.NewRegistry(nil)
	m := NewMetrics(reg, f.store)
	f.orch = New(f.store, quiet, WithClock(c.now), WithMetrics(m))
	ctx := context.Background()

	ord := f.place(t)
	reserve := f.only(t, message.InventoryReserve)
	f.expire(t, c, ord.ID, 1)
	f.held(t, 1)
	second := f.only(t, message.InventoryReserve)
	late := answer(t, reserve, saga.OutcomeSucceeded, "")
	f.handle(t, late) // stale: attempt 1 timed out
	f.handle(t, late) // duplicate
	f.handle(t, answer(t, second, saga.OutcomeSucceeded, ""))
	_, sg := f.status(t, ord.ID)
	if _, err := f.orch.Abort(ctx, sg.ID, "ops: test"); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		got  float64
		want float64
		what string
	}{
		{m.started.Value(), 1, "started"},
		{m.timeouts.Value("reserve", "action"), 1, "timeouts"},
		{m.ignored.Value("stale"), 1, "stale replies"},
		{m.ignored.Value("duplicate"), 1, "duplicate replies"},
		{m.replies.Value("reserve", "action", "succeeded"), 1, "applied replies"},
		{m.operator.Value("abort"), 1, "aborts"},
		{m.finished.Value("compensated"), 0, "finished (still compensating)"},
	} {
		if tc.got != tc.want {
			t.Errorf("%s = %v, want %v", tc.what, tc.got, tc.want)
		}
	}
	var b strings.Builder
	if err := reg.Write(ctx, &b); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "saga_in_flight 1\n") || !strings.Contains(b.String(), "saga_failed 0\n") {
		t.Fatalf("gauges:\n%s", b.String())
	}
}
