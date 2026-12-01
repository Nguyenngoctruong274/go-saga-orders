package orchestrator

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/outbox"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/testdb"
)

// world is ordersd wired as in production (store, relay, orchestrator
// consuming saga.replies) against an in-memory Kafka, with stand-in
// participants that answer every command by a rule.
type world struct {
	store   *postgres.Store
	orch    *Orchestrator
	brokers []string
	client  *kafka.Client
	// commands counts the commands the participants received, by type.
	mu       sync.Mutex
	commands map[string]int
}

func newWorld(t *testing.T, rule func(message.Envelope) saga.Outcome, wrap func(kafka.Handler) kafka.Handler) *world {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	w := &world{brokers: cluster.ListenAddrs(), commands: map[string]int{}}
	w.client, err = kafka.NewClient(kafka.Options{Brokers: w.brokers, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.client.Close)
	ctx := context.Background()
	if err := w.client.EnsureTopics(ctx, message.Topics(), 1); err != nil {
		t.Fatal(err)
	}

	var relay *outbox.Relay
	w.store = postgres.NewStore(testdb.New(t, postgres.Migrate), postgres.OnOutbox(func() { relay.Wake() }))
	relay = outbox.New(w.store, w.client, quiet, outbox.Options{Interval: 20 * time.Millisecond})
	w.orch = New(w.store, quiet)
	background(t, relay.Run)

	h := kafka.Handler(w.orch.HandleReply)
	if wrap != nil {
		h = wrap(h)
	}
	w.consume(t, Group, []string{message.TopicSagaReplies}, h)

	// The participants: decode the command, count it, answer by the rule.
	w.consume(t, "participants", []string{message.TopicInventoryCommands, message.TopicPaymentCommands},
		func(ctx context.Context, rec message.Record) error {
			cmd, err := message.Decode(rec)
			if err != nil {
				return kafka.Permanent(err)
			}
			w.mu.Lock()
			w.commands[cmd.Type]++
			w.mu.Unlock()
			reply, err := message.NewReply(cmd, "participant", rule(cmd), "by rule", nil, time.Now())
			if err != nil {
				return kafka.Permanent(err)
			}
			out, err := message.Encode(message.TopicSagaReplies, reply)
			if err != nil {
				return kafka.Permanent(err)
			}
			return w.client.Publish(ctx, out)
		})
	return w
}

func (w *world) consume(t *testing.T, group string, topics []string, h kafka.Handler) {
	t.Helper()
	c, err := kafka.NewConsumer(kafka.ConsumerOptions{
		Brokers: w.brokers, Group: group, Topics: topics, DeadLetters: w.client, Logger: quiet,
		RetryBase: 5 * time.Millisecond, RetryMax: 20 * time.Millisecond,
	}, h)
	if err != nil {
		t.Fatal(err)
	}
	background(t, c.Run)
}

func background(t *testing.T, run func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func (w *world) waitFor(t *testing.T, orderID string, want order.Status) *saga.Saga {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		o, err := w.store.GetOrder(context.Background(), orderID)
		if err != nil {
			t.Fatal(err)
		}
		if o.Status == want {
			sg, err := w.store.SagaOf(context.Background(), order.Saga.Name, orderID)
			if err != nil {
				t.Fatal(err)
			}
			return sg
		}
		if time.Now().After(deadline) {
			t.Fatalf("order %s is %s after 10s, want %s", orderID, o.Status, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (w *world) received(typ string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.commands[typ]
}

func TestEndToEndOverKafka(t *testing.T) {
	declined := "cust-broke"
	w := newWorld(t, func(cmd message.Envelope) saga.Outcome {
		if cmd.Type == message.PaymentAuthorize {
			var p message.AuthorizePayload
			_ = cmd.DecodePayload(&p)
			if p.AmountMinor > 1_000_000 {
				return saga.OutcomeFailed
			}
		}
		return saga.OutcomeSucceeded
	}, nil)
	ctx := context.Background()

	placed, err := w.orch.PlaceOrder(ctx, spec)
	good := placed.Order
	if err != nil {
		t.Fatal(err)
	}
	pricey := spec
	pricey.CustomerID = declined
	pricey.Items = []order.Item{{SKU: "WATCH", Quantity: 1, UnitPriceMinor: 5_000_000}}
	placed, err = w.orch.PlaceOrder(ctx, pricey)
	bad := placed.Order
	if err != nil {
		t.Fatal(err)
	}

	sg := w.waitFor(t, good.ID, order.StatusConfirmed)
	if sg.State != saga.StateCompleted {
		t.Fatalf("saga %s", sg.State)
	}
	sg = w.waitFor(t, bad.ID, order.StatusRejected)
	if sg.Steps[0].Status != saga.StepCompensated || sg.Steps[1].Status != saga.StepFailed {
		t.Fatalf("steps %+v", sg.Steps)
	}
	// Two reserves, two authorizations, one release (for the declined one).
	for typ, want := range map[string]int{
		message.InventoryReserve: 2, message.PaymentAuthorize: 2, message.InventoryRelease: 1, message.PaymentVoid: 0,
	} {
		if got := w.received(typ); got != want {
			t.Errorf("participants received %d %s, want %d", got, typ, want)
		}
	}
}

// TestCrashAfterCommitBeforeOffset simulates ordersd dying after a reply's
// transaction committed but before Kafka recorded the offset: the reply is
// delivered again. The inbox drops it, so the saga moves once and the
// participants get each command once.
func TestCrashAfterCommitBeforeOffset(t *testing.T) {
	var crashes atomic.Int32
	w := newWorld(t, func(message.Envelope) saga.Outcome { return saga.OutcomeSucceeded },
		func(h kafka.Handler) kafka.Handler {
			return func(ctx context.Context, rec message.Record) error {
				if err := h(ctx, rec); err != nil {
					return err
				}
				// Every reply is "lost" once after being applied: the consumer
				// hands it over again, as a restarted process would.
				if crashes.Add(1)%2 == 1 {
					return errors.New("killed before the offset commit")
				}
				return nil
			}
		})
	p, err := w.orch.PlaceOrder(context.Background(), spec)
	o := p.Order
	if err != nil {
		t.Fatal(err)
	}
	w.waitFor(t, o.ID, order.StatusConfirmed)
	// The order is confirmed by the first delivery of the last reply; wait
	// for its redelivery too (two replies, each delivered twice).
	for deadline := time.Now().Add(10 * time.Second); crashes.Load() < 4; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("only %d deliveries; the redeliveries did not happen", crashes.Load())
		}
	}
	sg, err := w.store.SagaOf(context.Background(), order.Saga.Name, o.ID)
	if err != nil {
		t.Fatal(err)
	}
	if w.received(message.InventoryReserve) != 1 || w.received(message.PaymentAuthorize) != 1 {
		t.Fatalf("participants got %d reserves and %d authorizations, want 1 each",
			w.received(message.InventoryReserve), w.received(message.PaymentAuthorize))
	}
	// The timeline shows each step sent once and succeeded once.
	sent := 0
	for _, e := range sg.Timeline {
		if e.Kind == saga.EventStepSent {
			sent++
		}
	}
	if sent != 3 {
		t.Fatalf("%d step_sent events, want 3 (reserve, pay, confirm)", sent)
	}
}
