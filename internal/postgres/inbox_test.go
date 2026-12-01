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

// retryDecide answers the command in flight with "retry" and returns the
// re-sent command: a transition that bumps the version and queues one
// record.
func retryDecide(_ *testing.T, seen *int) Decide {
	return func(sg *saga.Saga, o order.Order) ([]message.Record, error) {
		if seen != nil {
			*seen = sg.Version
		}
		st := sg.Steps[sg.Current]
		next, err := sg.Apply(saga.Reply{SagaID: sg.ID, Step: st.Name, Attempt: st.Attempt, Outcome: saga.OutcomeRetry}, t0.Add(time.Second))
		if err != nil {
			return nil, err
		}
		return order.Records(*next, o, "msg", t0.Add(time.Second))
	}
}

func TestProcessReplyRunsOncePerMessage(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	placed(t, s, 1)
	calls := 0
	count := func(sg *saga.Saga, o order.Order) ([]message.Record, error) {
		calls++
		return retryDecide(t, nil)(sg, o)
	}
	if err := s.ProcessReply(ctx, "msg-1", "saga-1", count); err != nil {
		t.Fatal(err)
	}
	if err := s.ProcessReply(ctx, "msg-1", "saga-1", count); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("second delivery: %v, want ErrDuplicate", err)
	}
	if calls != 1 {
		t.Fatalf("decide ran %d times for one message", calls)
	}
	if n := outboxRows(t, s); n != 2 {
		t.Fatalf("%d outbox rows, want the reserve and one retry", n)
	}
}

func TestProcessReplyFailureLeavesNoTrace(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	placed(t, s, 1)
	boom := errors.New("crash mid-transition")
	failing := func(sg *saga.Saga, o order.Order) ([]message.Record, error) {
		if _, err := retryDecide(t, nil)(sg, o); err != nil {
			return nil, err
		}
		return nil, boom // the saga changed in memory; nothing may be stored
	}
	if err := s.ProcessReply(ctx, "msg-1", "saga-1", failing); !errors.Is(err, boom) {
		t.Fatalf("got %v", err)
	}
	sg, _ := s.LoadSaga(ctx, "saga-1")
	if sg.Version != 1 || outboxRows(t, s) != 1 {
		t.Fatalf("after a failed decide: version %d, %d outbox rows", sg.Version, outboxRows(t, s))
	}
	// The inbox entry rolled back with it: the redelivery is processed.
	if err := s.ProcessReply(ctx, "msg-1", "saga-1", retryDecide(t, nil)); err != nil {
		t.Fatalf("redelivery after a failure: %v", err)
	}
	if n := outboxRows(t, s); n != 2 {
		t.Fatalf("%d outbox rows", n)
	}
}

func TestProcessReplyWithoutATransitionRecordsOnlyTheInbox(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	placed(t, s, 1)
	ignore := func(*saga.Saga, order.Order) ([]message.Record, error) { return nil, nil }
	if err := s.ProcessReply(ctx, "stale", "saga-1", ignore); err != nil {
		t.Fatal(err)
	}
	if err := s.ProcessReply(ctx, "stale", "saga-1", ignore); !errors.Is(err, ErrDuplicate) {
		t.Fatal("an ignored message was not recorded")
	}
	cheat := func(*saga.Saga, order.Order) ([]message.Record, error) {
		return []message.Record{{Topic: "t", Key: []byte("k"), Value: []byte("v")}}, nil
	}
	if err := s.ProcessReply(ctx, "cheat", "saga-1", cheat); err == nil {
		t.Fatal("records without a transition accepted")
	}
	if err := s.ProcessReply(ctx, "ghost", "saga-404", ignore); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown saga: %v", err)
	}
}

// TestProcessReplyLocksTheSaga interleaves two messages for one saga
// deterministically: the second starts while the first is inside its
// transaction. The row lock makes the second wait and then decide on
// what the first wrote, instead of deciding on a stale read and failing
// at the version check.
func TestProcessReplyLocksTheSaga(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	placed(t, s, 1)

	inside, release := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- s.ProcessReply(ctx, "msg-a", "saga-1", func(sg *saga.Saga, o order.Order) ([]message.Record, error) {
			close(inside)
			<-release
			return retryDecide(t, nil)(sg, o)
		})
	}()
	<-inside
	var seen int
	second := make(chan error, 1)
	go func() { second <- s.ProcessReply(ctx, "msg-b", "saga-1", retryDecide(t, &seen)) }()
	time.Sleep(100 * time.Millisecond) // the second is now waiting on the lock
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatalf("second message: %v, want it to wait for the first rather than conflict", err)
	}
	if seen != 2 {
		t.Fatalf("the second decided on version %d, want 2 (after the first's write)", seen)
	}
}
