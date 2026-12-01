package e2e

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/choreography"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/config"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/inventory"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/metrics"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/orchestrator"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/outbox"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/participant"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/payment"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/testdb"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

const paymentLimit = 1_000_000

// system is the three services wired as their main functions wire them.
type system struct {
	orders   *postgres.Store
	ordersDB *sql.DB
	orch     *orchestrator.Orchestrator
	// choreo is ordersd in choreography mode; orch is then unused.
	choreo      *choreography.Orders
	brokers     []string
	inventoryDB *sql.DB
	paymentDB   *sql.DB
	inventory   *participant.Runtime
	payment     *participant.Runtime
	// Each service's metrics, wired as its daemon wires them.
	ordersMetrics, inventoryMetrics, paymentMetrics *metrics.Registry
	// skew is added to ordersd's clock, so a test can jump past deadlines
	// instead of waiting for them.
	skew atomic.Int64
}

func (s *system) now() time.Time { return time.Now().UTC().Add(time.Duration(s.skew.Load())) }

func start(t testing.TB, stock map[string]int) *system {
	t.Helper()
	return startIn(t, config.Orchestration, stock)
}

// startIn wires the three services in mode, as their daemons do.
func startIn(t testing.TB, mode config.Mode, stock map[string]int) *system {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	brokers := cluster.ListenAddrs()
	client := func() *kafka.Client {
		c, err := kafka.NewClient(kafka.Options{Brokers: brokers, Logger: quiet})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	ordersKafka := client()
	if err := ordersKafka.EnsureTopics(context.Background(), message.Topics(), 1); err != nil {
		t.Fatal(err)
	}

	s := &system{brokers: brokers, ordersMetrics: metrics.NewRegistry(nil), inventoryMetrics: metrics.NewRegistry(nil), paymentMetrics: metrics.NewRegistry(nil)}
	for _, reg := range []*metrics.Registry{s.ordersMetrics, s.inventoryMetrics, s.paymentMetrics} {
		metrics.RegisterProcess(reg, time.Now())
	}
	// ordersd
	var relay *outbox.Relay
	s.ordersDB = testdb.New(t, postgres.Migrate)
	s.orders = postgres.NewStore(s.ordersDB, postgres.OnOutbox(func() { relay.Wake() }))
	relay = outbox.New(s.orders, ordersKafka, quiet, outbox.Options{Interval: 20 * time.Millisecond})
	s.orch = orchestrator.New(s.orders, quiet, orchestrator.WithClock(s.now),
		orchestrator.WithMetrics(orchestrator.NewMetrics(s.ordersMetrics, s.orders)))
	background(t, relay.Run)
	if mode == config.Choreography {
		s.choreo = choreography.NewOrders(s.orders, quiet)
		consume(t, brokers, ordersKafka, choreography.OrdersGroup, message.TopicOrderEvents, s.choreo.HandleEvent, s.ordersMetrics)
	} else {
		consume(t, brokers, ordersKafka, orchestrator.Group, message.TopicSagaReplies, s.orch.HandleReply, s.ordersMetrics)
	}

	// inventoryd
	s.inventoryDB = testdb.New(t, inventory.Migrate)
	if err := inventory.Restock(context.Background(), s.inventoryDB, stock); err != nil {
		t.Fatal(err)
	}
	invKafka := client()
	s.inventory = participant.New(s.inventoryDB, invKafka, "inventoryd", inventory.Handlers(), quiet)
	s.inventory.Instrument(s.inventoryMetrics)
	if mode == config.Choreography {
		p := choreography.NewParticipant(s.inventory, "inventoryd", inventory.Handlers(), choreography.InventoryReactions)
		consume(t, brokers, invKafka, "inventoryd"+choreography.GroupSuffix, message.TopicOrderEvents, p.HandleEvent, s.inventoryMetrics)
	} else {
		consume(t, brokers, invKafka, "inventoryd", message.TopicInventoryCommands, s.inventory.HandleCommand, s.inventoryMetrics)
	}

	// paymentd
	s.paymentDB = testdb.New(t, payment.Migrate)
	payKafka := client()
	s.payment = participant.New(s.paymentDB, payKafka, "paymentd", payment.Handlers(paymentLimit), quiet)
	s.payment.Instrument(s.paymentMetrics)
	if mode == config.Choreography {
		p := choreography.NewParticipant(s.payment, "paymentd", payment.Handlers(paymentLimit), choreography.PaymentReactions)
		consume(t, brokers, payKafka, "paymentd"+choreography.GroupSuffix, message.TopicOrderEvents, p.HandleEvent, s.paymentMetrics)
	} else {
		consume(t, brokers, payKafka, "paymentd", message.TopicPaymentCommands, s.payment.HandleCommand, s.paymentMetrics)
	}
	return s
}

func consume(t testing.TB, brokers []string, dl *kafka.Client, group, topic string, h kafka.Handler, reg *metrics.Registry) {
	t.Helper()
	opts := kafka.ConsumerOptions{
		Brokers: brokers, Group: group, Topics: []string{topic}, DeadLetters: dl, Logger: quiet,
		RetryBase: 2 * time.Millisecond, RetryMax: 10 * time.Millisecond,
	}
	kafka.Instrument(reg, &opts)
	c, err := kafka.NewConsumer(opts, h)
	if err != nil {
		t.Fatal(err)
	}
	background(t, c.Run)
}

func background(t testing.TB, run func(context.Context) error) {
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

func (s *system) place(t testing.TB, customer string, items ...order.Item) order.Order {
	t.Helper()
	spec := order.Spec{CustomerID: customer, Currency: "VND", Items: items}
	var (
		p   orchestrator.Placed
		err error
	)
	if s.choreo != nil {
		p, err = s.choreo.PlaceOrder(context.Background(), spec)
	} else {
		p, err = s.orch.PlaceOrder(context.Background(), spec)
	}
	if err != nil {
		t.Fatal(err)
	}
	return p.Order
}

// settled waits until the order is no longer pending and returns its
// status and saga (nil in choreography mode, which has none).
func (s *system) settled(t *testing.T, id string) (order.Status, *saga.Saga) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		o, err := s.orders.GetOrder(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if o.Status != order.StatusPending && s.choreo != nil {
			return o.Status, nil
		}
		if o.Status != order.StatusPending {
			sg, err := s.orders.SagaOf(context.Background(), order.Saga.Name, id)
			if err != nil {
				t.Fatal(err)
			}
			return o.Status, sg
		}
		if time.Now().After(deadline) {
			t.Fatalf("order %s still pending after 20s", id)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (s *system) stock(t testing.TB, sku string) inventory.Level {
	t.Helper()
	l, err := inventory.Levels(context.Background(), s.inventoryDB)
	if err != nil {
		t.Fatal(err)
	}
	return l[sku]
}

func (s *system) authorization(t *testing.T, orderID string) (payment.Authorization, bool) {
	t.Helper()
	a, ok, err := payment.Get(context.Background(), s.paymentDB, orderID)
	if err != nil {
		t.Fatal(err)
	}
	return a, ok
}

func TestOrderIsConfirmedAcrossThreeServices(t *testing.T) {
	s := start(t, map[string]int{"TEA": 10, "CUP": 5})
	o := s.place(t, "cust-1", order.Item{SKU: "TEA", Quantity: 2, UnitPriceMinor: 45_000}, order.Item{SKU: "CUP", Quantity: 1, UnitPriceMinor: 30_000})
	st, sg := s.settled(t, o.ID)
	if st != order.StatusConfirmed || sg.State != saga.StateCompleted {
		t.Fatalf("order %s, saga %s (%s)", st, sg.State, sg.Reason)
	}
	if l := s.stock(t, "TEA"); l != (inventory.Level{OnHand: 10, Reserved: 2}) {
		t.Fatalf("TEA %+v", l)
	}
	if a, ok := s.authorization(t, o.ID); !ok || a != (payment.Authorization{AmountMinor: 120_000, Currency: "VND", Status: "authorized"}) {
		t.Fatalf("authorization %+v", a)
	}
}

func TestDeclinedPaymentGivesTheStockBack(t *testing.T) {
	s := start(t, map[string]int{"WATCH": 3})
	o := s.place(t, "cust-1", order.Item{SKU: "WATCH", Quantity: 1, UnitPriceMinor: paymentLimit + 1})
	st, sg := s.settled(t, o.ID)
	if st != order.StatusRejected || sg.Steps[0].Status != saga.StepCompensated || sg.Steps[1].Status != saga.StepFailed {
		t.Fatalf("order %s, steps %+v", st, sg.Steps)
	}
	if l := s.stock(t, "WATCH"); l.Reserved != 0 {
		t.Fatalf("stock still held after the decline: %+v", l)
	}
	if _, ok := s.authorization(t, o.ID); ok {
		t.Fatal("a declined payment left an authorization")
	}
}

func TestOutOfStockNeverReachesPayment(t *testing.T) {
	s := start(t, map[string]int{"TEA": 1})
	o := s.place(t, "cust-1", order.Item{SKU: "TEA", Quantity: 2, UnitPriceMinor: 1_000})
	st, sg := s.settled(t, o.ID)
	if st != order.StatusRejected || sg.Steps[0].Status != saga.StepFailed || sg.Steps[1].Status != saga.StepPending {
		t.Fatalf("order %s, steps %+v", st, sg.Steps)
	}
	if _, ok := s.authorization(t, o.ID); ok {
		t.Fatal("payment was asked for an order that was never reserved")
	}
}

// TestUnderFaults runs 24 orders for 16 units of stock while both
// participants fail a third of their commands on receipt and lose a third
// of their replies after committing. Every order must settle, exactly 16
// must be confirmed, and the books of the three services must agree:
// what inventoryd holds and what paymentd authorized is exactly the
// confirmed orders, nothing twice and nothing for a rejected order.
func TestUnderFaults(t *testing.T) {
	const units, buyers, price = 16, 24, 10_000
	s := start(t, map[string]int{"TEA": units})
	for i, rt := range []*participant.Runtime{s.inventory, s.payment} {
		rt.InjectFaults(participant.Faults{FailBefore: 0.33, DropReply: 0.33, Rand: rand.New(rand.NewPCG(uint64(i), 42))})
	}
	var ids []string
	for i := range buyers {
		ids = append(ids, s.place(t, fmt.Sprintf("cust-%d", i), order.Item{SKU: "TEA", Quantity: 1, UnitPriceMinor: price}).ID)
	}
	confirmed := 0
	for _, id := range ids {
		st, sg := s.settled(t, id)
		a, authorized := s.authorization(t, id)
		switch st {
		case order.StatusConfirmed:
			confirmed++
			if !authorized || a.Status != "authorized" || a.AmountMinor != price {
				t.Errorf("confirmed order %s has authorization %+v", id, a)
			}
		case order.StatusRejected:
			if authorized && a.Status == "authorized" {
				t.Errorf("rejected order %s left money held", id)
			}
		default:
			t.Errorf("order %s ended %s: %s", id, st, sg.Reason)
		}
	}
	if confirmed != units {
		t.Fatalf("%d orders confirmed for %d units", confirmed, units)
	}
	if l := s.stock(t, "TEA"); l != (inventory.Level{OnHand: units, Reserved: units}) {
		t.Fatalf("stock %+v, want every unit held once", l)
	}
}

// TestPaymentOutage takes paymentd down while an order waits for its
// authorization. The orchestrator times the command out, retries it with
// backoff, gives up after the last attempt and compensates: the payment
// may or may not have been taken, so it is voided as well as the stock
// released. When paymentd comes back it works through its backlog, the
// three attempts at the authorization and then the void, in order: the
// late authorization is undone by the void behind it, and every reply but
// the void's is stale.
func TestPaymentOutage(t *testing.T) {
	s := start(t, map[string]int{"TEA": 5})
	s.payment.InjectFaults(participant.Faults{FailBefore: 1})
	o := s.place(t, "cust-1", order.Item{SKU: "TEA", Quantity: 2, UnitPriceMinor: 10_000})

	sagaOf := func() *saga.Saga {
		sg, err := s.orders.SagaOf(context.Background(), order.Saga.Name, o.ID)
		if err != nil {
			t.Fatal(err)
		}
		return sg
	}
	waitFor := func(what string, ok func(*saga.Saga) bool) *saga.Saga {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			if sg := sagaOf(); ok(sg) {
				return sg
			}
			if time.Now().After(deadline) {
				t.Fatalf("saga never got to: %s", what)
			}
		}
	}
	sg := waitFor("pay in flight", func(sg *saga.Saga) bool { return sg.Current == 1 })
	for sg.State == saga.StateRunning {
		d, _ := sg.Deadline()
		s.skew.Store(int64(d.Sub(time.Now().UTC())) + int64(time.Millisecond))
		if n, err := s.orch.SweepTimeouts(context.Background()); err != nil || n != 1 {
			t.Fatalf("sweep moved %d, %v", n, err)
		}
		sg = sagaOf()
		if sg.State == saga.StateRunning {
			// Let the retry out of its backoff before its own deadline: the
			// outbox holds it on the database's clock, which no skew moves.
			time.Sleep(order.Saga.Steps[1].RetryDelay(sg.Steps[1].Tries-1) + 100*time.Millisecond)
		}
	}
	if sg.State != saga.StateCompensating || sg.Steps[1].Status != saga.StepCompensating || sg.Steps[1].Attempt != 4 {
		t.Fatalf("after the last timeout: %s, pay %+v", sg.State, sg.Steps[1])
	}
	if l := s.stock(t, "TEA"); l.Reserved != 2 {
		t.Fatalf("stock %+v: released before the void", l)
	}

	s.payment.InjectFaults(participant.Faults{})
	st, sg := s.settled(t, o.ID)
	if st != order.StatusRejected || sg.Steps[0].Status != saga.StepCompensated || sg.Steps[1].Status != saga.StepCompensated {
		t.Fatalf("order %s, steps %+v: %s", st, sg.Steps, sg.Reason)
	}
	if a, ok := s.authorization(t, o.ID); !ok || a.Status != "voided" {
		t.Fatalf("authorization %+v %v: the late authorization must end voided", a, ok)
	}
	if l := s.stock(t, "TEA"); l != (inventory.Level{OnHand: 5}) {
		t.Fatalf("stock %+v", l)
	}
	var authorizes, voids int
	if err := s.paymentDB.QueryRowContext(context.Background(), `
		SELECT count(*) FILTER (WHERE command = $1), count(*) FILTER (WHERE command = $2) FROM inbox`,
		message.PaymentAuthorize, message.PaymentVoid).Scan(&authorizes, &voids); err != nil {
		t.Fatal(err)
	}
	if authorizes != 3 || voids != 1 {
		t.Fatalf("paymentd handled %d authorizations and %d voids, want 3 and 1", authorizes, voids)
	}
	timedOut := 0
	for _, e := range sg.Timeline {
		if e.Kind == saga.EventStepTimedOut {
			timedOut++
		}
	}
	if timedOut != 3 {
		t.Fatalf("%d step_timed_out events, want 3", timedOut)
	}
}
