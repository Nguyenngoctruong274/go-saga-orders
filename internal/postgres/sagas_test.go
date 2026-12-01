package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// retried answers the reserve of order n with "retry", so the second
// attempt is queued behind the step's backoff, and returns the saga.
func retried(t *testing.T, s *Store, n int) (order.Order, *saga.Saga) {
	t.Helper()
	o, sg := placed(t, s, n)
	read := sg.Version
	recs := reply(t, sg, o, saga.OutcomeRetry, t0)
	if len(recs) != 1 || recs[0].Delay != order.Saga.Steps[0].Backoff {
		t.Fatalf("retry records %+v, want one held back for the reserve's backoff", recs)
	}
	if err := s.SaveSaga(context.Background(), sg, read, recs); err != nil {
		t.Fatal(err)
	}
	return o, sg
}

func TestHeldCommandsWaitForTheirBackoff(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	retried(t, s, 1)
	var pub capture
	// The first reserve is due; the retry is not, and is not backlog.
	if n, err := s.RelayOutbox(ctx, 10, pub.publish); err != nil || n != 1 {
		t.Fatalf("relay = %d, %v; want the first reserve only", n, err)
	}
	if n, _, err := s.OutboxBacklog(ctx); err != nil || n != 0 {
		t.Fatalf("backlog %d, %v: a command in its backoff is not backlog", n, err)
	}
	var wait time.Duration
	if err := s.db.QueryRowContext(ctx, `
		SELECT (extract(epoch FROM available_at - created_at) * 1e6)::bigint FROM outbox WHERE published_at IS NULL`).Scan(&wait); err != nil {
		t.Fatal(err)
	}
	if wait = wait * time.Microsecond; wait < 490*time.Millisecond || wait > 510*time.Millisecond {
		t.Fatalf("held for %v, want the 500ms backoff", wait)
	}
	time.Sleep(550 * time.Millisecond)
	if n, err := s.RelayOutbox(ctx, 10, pub.publish); err != nil || n != 1 {
		t.Fatalf("relay after the backoff = %d, %v", n, err)
	}
	e, err := message.Decode(pub.recs[1])
	if err != nil || e.Type != message.InventoryReserve || e.Attempt != 2 {
		t.Fatalf("published %+v, %v", e, err)
	}
}

func TestATransitionWithdrawsAHeldCommand(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	o, sg := retried(t, s, 1)
	// An abort while the retry waits: the release goes out, the held
	// reserve never does (its attempt could no longer be answered).
	read := sg.Version
	next, err := sg.Abort("customer cancelled", t0)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := order.Records(*next, o, "", t0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSaga(ctx, sg, read, recs); err != nil {
		t.Fatal(err)
	}
	var pub capture
	if _, err := s.RelayOutbox(ctx, 10, pub.publish); err != nil {
		t.Fatal(err)
	}
	var types []string
	for _, r := range pub.recs {
		e, _ := message.Decode(r)
		types = append(types, e.Type)
	}
	if len(types) != 2 || types[0] != message.InventoryReserve || types[1] != message.InventoryRelease || outboxRows(t, s) != 2 {
		t.Fatalf("published %v, %d rows; want the first reserve and the release, the held retry withdrawn", types, outboxRows(t, s))
	}
}

func TestNegativeDelayIsRefused(t *testing.T) {
	s := newStore(t)
	o, sg := placed(t, s, 1)
	read := sg.Version
	recs := reply(t, sg, o, saga.OutcomeSucceeded, t0)
	recs[0].Delay = -time.Second
	if err := s.SaveSaga(context.Background(), sg, read, recs); err == nil {
		t.Fatal("a record with a negative delay was stored")
	}
}

func TestDueSagas(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	_, a := placed(t, s, 1) // reserve due at t0 + 10s
	_, b := retried(t, s, 2)
	// saga-2's retry is due at t0 + 500ms backoff + 10s.
	da, _ := a.Deadline()
	db, _ := b.Deadline()
	if !db.After(da) {
		t.Fatalf("deadlines %s, %s", da, db)
	}
	for _, tc := range []struct {
		now   time.Time
		limit int
		want  []string
	}{
		{da.Add(-time.Millisecond), 10, nil},
		{da, 10, []string{"saga-1"}},
		{db, 10, []string{"saga-1", "saga-2"}},
		{db, 1, []string{"saga-1"}},
	} {
		got, err := s.DueSagas(ctx, tc.now, tc.limit)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(tc.want) || (len(got) > 0 && (got[0] != tc.want[0] || got[len(got)-1] != tc.want[len(tc.want)-1])) {
			t.Fatalf("due at %s (limit %d) = %v, want %v", tc.now, tc.limit, got, tc.want)
		}
	}
	if _, err := s.DueSagas(ctx, db, 0); err == nil {
		t.Fatal("limit 0 accepted")
	}

	// A saga locked by another transaction (an orchestrator applying a
	// reply) is skipped rather than waited for.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `SELECT 1 FROM sagas WHERE id = 'saga-1' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	got, err := s.DueSagas(ctx, db, 10)
	if err != nil || len(got) != 1 || got[0] != "saga-2" {
		t.Fatalf("due with saga-1 locked = %v, %v", got, err)
	}
}

func TestUpdateSaga(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	placed(t, s, 1)

	// No transition: nothing written.
	if err := s.UpdateSaga(ctx, "saga-1", func(*saga.Saga, order.Order) ([]message.Record, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	// A decision that fails rolls back what it changed in memory.
	boom := errors.New("boom")
	err := s.UpdateSaga(ctx, "saga-1", func(sg *saga.Saga, _ order.Order) ([]message.Record, error) {
		if _, err := sg.Abort("x", t0); err != nil {
			t.Fatal(err)
		}
		return nil, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err %v", err)
	}
	sg, err := s.LoadSaga(ctx, "saga-1")
	if err != nil || sg.Version != 1 || sg.State != saga.StateRunning {
		t.Fatalf("saga after failed decisions: %+v, %v", sg, err)
	}
	if err := s.UpdateSaga(ctx, "saga-9", func(*saga.Saga, order.Order) ([]message.Record, error) { return nil, nil }); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown saga: %v", err)
	}
	// Records without a transition are a bug in the caller.
	err = s.UpdateSaga(ctx, "saga-1", func(*saga.Saga, order.Order) ([]message.Record, error) {
		return []message.Record{{Topic: "x"}}, nil
	})
	if err == nil {
		t.Fatal("records without a transition were accepted")
	}
}

// failedSaga drives order n to a refused release: payment declined,
// release refused.
func failedSaga(t *testing.T, s *Store, n int, now time.Time) (order.Order, *saga.Saga) {
	t.Helper()
	o, sg := placed(t, s, n)
	for _, outcome := range []saga.Outcome{saga.OutcomeSucceeded, saga.OutcomeFailed, saga.OutcomeFailed} {
		read := sg.Version
		if err := s.SaveSaga(context.Background(), sg, read, reply(t, sg, o, outcome, now)); err != nil {
			t.Fatal(err)
		}
	}
	if sg.State != saga.StateFailed {
		t.Fatalf("saga %s", sg.State)
	}
	return o, sg
}

func TestFailedSagasAndTheOrderStatusThroughAReplay(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	failedSaga(t, s, 1, t0.Add(time.Minute))
	failedSaga(t, s, 2, t0)
	placed(t, s, 3)

	dead, err := s.FailedSagas(ctx, 10)
	if err != nil || len(dead) != 2 || dead[0].SagaID != "saga-2" || dead[1].OrderID != "order-1" {
		t.Fatalf("failed sagas = %+v, %v; want saga-2 then saga-1", dead, err)
	}
	if dead[0].Reason == "" || !dead[0].FailedAt.Equal(t0) {
		t.Fatalf("dead letter %+v", dead[0])
	}
	if dead, _ := s.FailedSagas(ctx, 1); len(dead) != 1 {
		t.Fatalf("limit ignored: %d", len(dead))
	}
	if _, err := s.FailedSagas(ctx, 0); err == nil {
		t.Fatal("limit 0 accepted")
	}

	status := func() order.Status {
		o, err := s.GetOrder(ctx, "order-2")
		if err != nil {
			t.Fatal(err)
		}
		return o.Status
	}
	if got := status(); got != order.StatusFailed {
		t.Fatalf("order of a failed saga is %s", got)
	}
	// The replay: the order is pending again while the release runs, and
	// rejected once it succeeds; the saga leaves the dead letters.
	err = s.UpdateSaga(ctx, "saga-2", func(sg *saga.Saga, o order.Order) ([]message.Record, error) {
		next, err := sg.Replay("ops", t0.Add(time.Hour))
		if err != nil {
			return nil, err
		}
		return order.Records(*next, o, "", t0.Add(time.Hour))
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := status(); got != order.StatusPending {
		t.Fatalf("order during the replay is %s", got)
	}
	if dead, _ := s.FailedSagas(ctx, 10); len(dead) != 1 || dead[0].SagaID != "saga-1" {
		t.Fatalf("failed sagas after the replay = %+v", dead)
	}
	o, err := s.GetOrder(ctx, "order-2")
	if err != nil {
		t.Fatal(err)
	}
	sg, err := s.LoadSaga(ctx, "saga-2")
	if err != nil {
		t.Fatal(err)
	}
	read := sg.Version
	if err := s.SaveSaga(ctx, sg, read, reply(t, sg, o, saga.OutcomeSucceeded, t0.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	if got := status(); got != order.StatusRejected {
		t.Fatalf("order after the replayed release is %s", got)
	}
}
