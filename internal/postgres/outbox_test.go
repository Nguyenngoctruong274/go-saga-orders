package postgres

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// capture is a publisher that records what it was given; fail decides
// which records fail.
type capture struct {
	mu   sync.Mutex
	recs []message.Record
	fail func(message.Record) error
}

func (c *capture) publish(_ context.Context, recs []message.Record) []error {
	c.mu.Lock()
	defer c.mu.Unlock()
	errs := make([]error, len(recs))
	for i, r := range recs {
		if c.fail != nil {
			errs[i] = c.fail(r)
		}
		if errs[i] == nil {
			c.recs = append(c.recs, r)
		}
	}
	return errs
}

func (c *capture) sagas() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.recs))
	for i, r := range c.recs {
		out[i] = string(r.Key)
	}
	return out
}

// twoCommandsEach places orders 1 and 2 and advances both sagas once, so
// the outbox holds saga-1 reserve, saga-2 reserve, saga-1 authorize,
// saga-2 authorize, in that order.
func twoCommandsEach(t *testing.T, s *Store) {
	t.Helper()
	ctx := context.Background()
	o1, _ := placed(t, s, 1)
	o2, _ := placed(t, s, 2)
	for _, o := range []string{"1", "2"} {
		sg, err := s.LoadSaga(ctx, "saga-"+o)
		if err != nil {
			t.Fatal(err)
		}
		ord := o1
		if o == "2" {
			ord = o2
		}
		read := sg.Version
		if err := s.SaveSaga(ctx, sg, read, reply(t, sg, ord, saga.OutcomeSucceeded, t0.Add(time.Second))); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRelayPublishesInOrderAndOnce(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	twoCommandsEach(t, s)

	var pub capture
	n, err := s.RelayOutbox(ctx, 3, pub.publish)
	if err != nil || n != 3 {
		t.Fatalf("first round = %d, %v", n, err)
	}
	n, err = s.RelayOutbox(ctx, 3, pub.publish)
	if err != nil || n != 1 {
		t.Fatalf("second round = %d, %v", n, err)
	}
	if n, _ := s.RelayOutbox(ctx, 3, pub.publish); n != 0 {
		t.Fatalf("third round published %d; everything was marked", n)
	}
	got := pub.sagas()
	if want := []string{"saga-1", "saga-2", "saga-1", "saga-2"}; len(got) != 4 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] || got[3] != want[3] {
		t.Fatalf("published %v, want %v", got, want)
	}
	types := []string{}
	for _, r := range pub.recs {
		e, err := message.Decode(r)
		if err != nil {
			t.Fatal(err)
		}
		types = append(types, e.Type)
	}
	if types[0] != message.InventoryReserve || types[2] != message.PaymentAuthorize {
		t.Fatalf("types %v", types)
	}
	if count, age, err := s.OutboxBacklog(ctx); err != nil || count != 0 || age != 0 {
		t.Fatalf("backlog = %d, %v, %v", count, age, err)
	}
}

func TestRelayFailureKeepsEachSagaInOrder(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	twoCommandsEach(t, s)

	// saga-1's reserve fails; its authorize goes through but must not be
	// marked, or it would stand published ahead of the reserve.
	failOnce := true
	pub := capture{fail: func(r message.Record) error {
		e, _ := message.Decode(r)
		if failOnce && e.SagaID == "saga-1" && e.Type == message.InventoryReserve {
			failOnce = false
			return errors.New("broker unavailable")
		}
		return nil
	}}
	n, err := s.RelayOutbox(ctx, 10, pub.publish)
	if n != 2 || err == nil {
		t.Fatalf("round with a failure = %d, %v; want saga-2's two rows marked and the error", n, err)
	}
	if count, _, _ := s.OutboxBacklog(ctx); count != 2 {
		t.Fatalf("%d rows left, want saga-1's two", count)
	}
	n, err = s.RelayOutbox(ctx, 10, pub.publish)
	if n != 2 || err != nil {
		t.Fatalf("retry = %d, %v", n, err)
	}
	// saga-1 as received: authorize (the ack that was not marked), then
	// reserve and authorize again. The last word, in order, is
	// reserve-then-authorize; the extra authorize is a duplicate the
	// consumer drops by message id.
	var saga1 []string
	for _, r := range pub.recs {
		e, _ := message.Decode(r)
		if e.SagaID == "saga-1" {
			saga1 = append(saga1, e.Type)
		}
	}
	if len(saga1) != 3 || saga1[1] != message.InventoryReserve || saga1[2] != message.PaymentAuthorize {
		t.Fatalf("saga-1 received %v", saga1)
	}
}

func TestOnlyOneRelayRunsAtATime(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	placed(t, s, 1)

	inside := make(chan struct{})
	release := make(chan struct{})
	// Let the first relay finish even if the test fails early, or its open
	// transaction would hold up dropping the test schema.
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	slow := func(_ context.Context, recs []message.Record) []error {
		close(inside)
		<-release
		return make([]error, len(recs))
	}
	done := make(chan int)
	go func() {
		n, err := s.RelayOutbox(ctx, 10, slow)
		if err != nil {
			t.Error(err)
		}
		done <- n
	}()
	<-inside
	// A second relay (another ordersd instance) finds the lock taken and
	// publishes nothing, rather than sending the same rows again.
	var pub capture
	start := time.Now()
	if n, err := s.RelayOutbox(ctx, 10, pub.publish); err != nil || n != 0 || len(pub.recs) != 0 {
		t.Fatalf("second relay = %d, %v, published %d", n, err, len(pub.recs))
	}
	if time.Since(start) > time.Second {
		t.Fatal("the second relay waited for the lock instead of giving up")
	}
	unblock()
	if n := <-done; n != 1 {
		t.Fatalf("first relay marked %d", n)
	}
}

func TestPruneKeepsUnpublishedRows(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	twoCommandsEach(t, s)
	var pub capture
	if _, err := s.RelayOutbox(ctx, 2, pub.publish); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(context.Background(), `UPDATE outbox SET published_at = now() - interval '2 days' WHERE published_at IS NOT NULL`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(context.Background(), `UPDATE outbox SET created_at = now() - interval '3 days', available_at = now() - interval '3 days'`); err != nil {
		t.Fatal(err)
	}
	n, err := s.PruneOutbox(ctx, 24*time.Hour)
	if err != nil || n != 2 {
		t.Fatalf("pruned %d, %v", n, err)
	}
	count, age, err := s.OutboxBacklog(ctx)
	if err != nil || count != 2 || age < 71*time.Hour {
		t.Fatalf("backlog = %d, %v, %v: old unpublished rows must stay", count, age, err)
	}
}

func TestRelayRejectsAMisbehavingPublisher(t *testing.T) {
	s := newStore(t)
	placed(t, s, 1)
	short := func(context.Context, []message.Record) []error { return nil }
	if _, err := s.RelayOutbox(context.Background(), 10, short); err == nil {
		t.Fatal("a publisher returning no results was trusted")
	}
	if count, _, _ := s.OutboxBacklog(context.Background()); count != 1 {
		t.Fatal("rows were marked without a result")
	}
	if _, err := s.RelayOutbox(context.Background(), 0, short); err == nil {
		t.Fatal("limit 0 accepted")
	}
}
