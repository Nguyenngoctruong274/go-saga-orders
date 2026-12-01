package outbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/testdb"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// run starts r and returns a function that stops it.
func run(t *testing.T, r *Relay) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Run: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("relay did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

// TestRelayDeliversTheOutboxToKafka runs the whole path: orders placed in
// PostgreSQL, the relay, an in-memory Kafka, and a reader of the topic.
func TestRelayDeliversTheOutboxToKafka(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	kc, err := kafka.NewClient(kafka.Options{Brokers: cluster.ListenAddrs(), Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	ctx := context.Background()
	if err := kc.EnsureTopics(ctx, message.Topics(), 1); err != nil {
		t.Fatal(err)
	}

	var relay *Relay
	store := postgres.NewStore(testdb.New(t, postgres.Migrate), postgres.OnOutbox(func() { relay.Wake() }))
	// An hour between polls: only the store's wake-up can make it publish.
	relay = New(store, kc, quiet, Options{Interval: time.Hour})
	run(t, relay)

	spec := order.Spec{CustomerID: "c", Currency: "VND", Items: []order.Item{{SKU: "A", Quantity: 1, UnitPriceMinor: 10}}}
	const orders = 5
	for i := range orders {
		o, err := order.New(spec, fmt.Sprintf("order-%d", i), time.Now())
		if err != nil {
			t.Fatal(err)
		}
		sg, recs, err := order.Start(o, fmt.Sprintf("saga-%d", i), time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if err := store.CreateOrder(ctx, o, sg, recs); err != nil {
			t.Fatal(err)
		}
	}

	got := readN(t, cluster, message.TopicInventoryCommands, orders, 5*time.Second)
	seen := map[string]bool{}
	for _, r := range got {
		e, err := message.Decode(message.Record{Topic: r.Topic, Key: r.Key, Value: r.Value, Headers: headers(r)})
		if err != nil {
			t.Fatal(err)
		}
		if e.Type != message.InventoryReserve || string(r.Key) != e.SagaID {
			t.Fatalf("record %+v", e)
		}
		seen[e.SagaID] = true
	}
	if len(seen) != orders {
		t.Fatalf("published for %d sagas, want %d", len(seen), orders)
	}
	// The relay marks rows after the broker acknowledged them, so a reader
	// can see the records a moment before the marks commit.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		n, _, err := store.OutboxBacklog(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("backlog after relaying = %d", n)
		}
	}
}

func readN(t *testing.T, c *kfake.Cluster, topic string, n int, within time.Duration) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	var out []*kgo.Record
	for len(out) < n {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("read %d of %d records from %s within %v", len(out), n, topic, within)
		}
		out = append(out, fs.Records()...)
	}
	return out
}

func headers(r *kgo.Record) []message.Header {
	var hs []message.Header
	for _, h := range r.Headers {
		hs = append(hs, message.Header{Key: h.Key, Value: h.Value})
	}
	return hs
}

// scripted is a Store whose rounds return prepared answers.
type scripted struct {
	mu     sync.Mutex
	rounds []round
	calls  int
	pruned int
	at     []time.Time
}

type round struct {
	n   int
	err error
}

func (s *scripted) RelayOutbox(context.Context, int, postgres.PublishFunc) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.at = append(s.at, time.Now())
	if len(s.rounds) == 0 {
		return 0, nil
	}
	r := s.rounds[0]
	s.rounds = s.rounds[1:]
	return r.n, r.err
}

func (s *scripted) PruneOutbox(context.Context, time.Duration) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruned++
	return 0, nil
}

type nopPublisher struct{}

func (nopPublisher) PublishEach(_ context.Context, recs ...message.Record) []error {
	return make([]error, len(recs))
}

func TestRunDrainsFullBatchesAtOnceAndBacksOffOnErrors(t *testing.T) {
	st := &scripted{rounds: []round{
		{n: 10}, {n: 10}, {n: 3}, // a backlog: two full batches back to back, then a partial one
	}}
	r := New(st, nopPublisher{}, quiet, Options{Batch: 10, Interval: 50 * time.Millisecond})
	stop := run(t, r)
	time.Sleep(30 * time.Millisecond)
	stop()
	st.mu.Lock()
	if st.calls != 3 || st.pruned != 1 {
		t.Fatalf("%d rounds and %d prunes in 30ms, want the 3 rounds of the backlog without waiting, and one prune", st.calls, st.pruned)
	}
	st.mu.Unlock()

	failing := &scripted{rounds: []round{{err: errors.New("broker down")}, {err: errors.New("broker down")}, {err: errors.New("broker down")}}}
	r = New(failing, nopPublisher{}, quiet, Options{Interval: 20 * time.Millisecond, MaxBackoff: 50 * time.Millisecond})
	stop = run(t, r)
	time.Sleep(20 * time.Millisecond)
	r.Wake() // must not cut the backoff short
	time.Sleep(120 * time.Millisecond)
	stop()
	failing.mu.Lock()
	defer failing.mu.Unlock()
	if len(failing.at) < 3 {
		t.Fatalf("%d rounds", len(failing.at))
	}
	for i, want := range []time.Duration{20 * time.Millisecond, 40 * time.Millisecond} {
		if gap := failing.at[i+1].Sub(failing.at[i]); gap < want-5*time.Millisecond {
			t.Errorf("gap %d after a failure = %v, want about %v (doubling backoff)", i, gap, want)
		}
	}
}

func TestWakeIsCheapAndCoalesces(t *testing.T) {
	r := New(&scripted{}, nopPublisher{}, quiet, Options{})
	for range 1000 {
		r.Wake() // never blocks, however many
	}
	if len(r.wake) != 1 {
		t.Fatalf("%d pending wake-ups, want 1", len(r.wake))
	}
}
