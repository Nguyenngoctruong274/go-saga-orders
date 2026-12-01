package choreography

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/inventory"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/orchestrator"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/participant"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/testdb"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type published struct {
	mu   sync.Mutex
	recs []message.Record
}

func (p *published) Publish(_ context.Context, recs ...message.Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recs = append(p.recs, recs...)
	return nil
}

func (p *published) types(t *testing.T) []string {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, r := range p.recs {
		e, err := message.Decode(r)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, e.Type)
	}
	return out
}

var tea = message.OrderEventPayload{OrderID: "order-1", Items: []message.Item{{SKU: "TEA", Quantity: 2}}, AmountMinor: 20_000, Currency: "VND"}

func event(t *testing.T, typ string, p message.OrderEventPayload) message.Record {
	t.Helper()
	e, err := message.NewEvent(typ, "test", "", "", p, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	rec, err := message.Encode(message.TopicOrderEvents, e)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func inventoryParticipant(t *testing.T, stock int) (*Participant, *published, *sql.DB) {
	t.Helper()
	db := testdb.New(t, inventory.Migrate)
	if err := inventory.Restock(context.Background(), db, map[string]int{"TEA": stock}); err != nil {
		t.Fatal(err)
	}
	pub := &published{}
	rt := participant.New(db, pub, "inventoryd", inventory.Handlers(), quiet)
	return NewParticipant(rt, "inventoryd", inventory.Handlers(), InventoryReactions), pub, db
}

func TestInventoryReactsOncePerEvent(t *testing.T) {
	p, pub, db := inventoryParticipant(t, 5)
	ctx := context.Background()
	placed := event(t, message.EventOrderPlaced, tea)
	for range 3 { // delivered three times
		if err := p.HandleEvent(ctx, placed); err != nil {
			t.Fatal(err)
		}
	}
	if l, _ := inventory.Levels(ctx, db); l["TEA"].Reserved != 2 {
		t.Fatalf("stock %+v after one event delivered three times", l["TEA"])
	}
	// Each delivery announces the same stored event again, same id.
	got := pub.types(t)
	if len(got) != 3 || got[0] != message.EventInventoryReserved {
		t.Fatalf("published %v", got)
	}
	if string(pub.recs[0].Value) != string(pub.recs[2].Value) {
		t.Fatal("a redelivery announced a different event")
	}
	ev, _ := message.Decode(pub.recs[0])
	in, _ := message.Decode(placed)
	var carried message.OrderEventPayload
	if err := ev.DecodePayload(&carried); err != nil || carried.AmountMinor != 20_000 || ev.CausationID != in.ID || string(pub.recs[0].Key) != "order-1" {
		t.Fatalf("announced %+v carrying %+v: %v", ev, carried, err)
	}

	// The payment is declined: the stock goes back and that is announced.
	if err := p.HandleEvent(ctx, event(t, message.EventPaymentDeclined, tea)); err != nil {
		t.Fatal(err)
	}
	if l, _ := inventory.Levels(ctx, db); l["TEA"].Reserved != 0 {
		t.Fatalf("stock %+v after the release", l["TEA"])
	}
	if got := pub.types(t); got[3] != message.EventInventoryReleased {
		t.Fatalf("published %v", got)
	}
	// Events it does not react to leave no trace.
	if err := p.HandleEvent(ctx, event(t, message.EventPaymentAuthorized, tea)); err != nil || len(pub.types(t)) != 4 {
		t.Fatalf("ignored event: %v, published %v", err, pub.types(t))
	}
}

func TestInventoryRefusalIsAnnounced(t *testing.T) {
	p, pub, _ := inventoryParticipant(t, 1)
	if err := p.HandleEvent(context.Background(), event(t, message.EventOrderPlaced, tea)); err != nil {
		t.Fatal(err)
	}
	if got := pub.types(t); len(got) != 1 || got[0] != message.EventInventoryRejected {
		t.Fatalf("published %v", got)
	}
	ev, _ := message.Decode(pub.recs[0])
	if ev.Reason == "" {
		t.Fatal("a refusal without a reason")
	}
}

func TestBadEventsAreDeadLettered(t *testing.T) {
	p, _, _ := inventoryParticipant(t, 1)
	cmd, err := message.FromCommand(sagaCommand(), "x", "", message.ReleasePayload{OrderID: "o"}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	asCmd, _ := message.Encode(message.TopicOrderEvents, cmd)
	for name, rec := range map[string]message.Record{
		"garbage":   {Topic: message.TopicOrderEvents, Value: []byte("{")},
		"a command": asCmd,
	} {
		if err := p.HandleEvent(context.Background(), rec); !kafka.IsPermanent(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestOrdersSettleFromEvents(t *testing.T) {
	store := postgres.NewStore(testdb.New(t, postgres.Migrate))
	o := NewOrders(store, quiet)
	ctx := context.Background()
	spec := order.Spec{CustomerID: "c", Currency: "VND", Items: []order.Item{{SKU: "TEA", Quantity: 2, UnitPriceMinor: 10_000}}}

	placed, err := o.PlaceOrder(ctx, spec)
	if err != nil || placed.Saga != nil || placed.Order.Status != order.StatusPending {
		t.Fatalf("placed %+v, %v", placed, err)
	}
	if n, _, _ := store.OutboxBacklog(ctx); n != 1 {
		t.Fatalf("outbox %d, want order.placed", n)
	}
	p := tea
	p.OrderID = placed.Order.ID
	status := func() order.Status {
		got, _, err := o.Order(ctx, placed.Order.ID)
		if err != nil {
			t.Fatal(err)
		}
		return got.Status
	}
	// Reserved changes nothing; authorized confirms; a late rejection
	// (out of order, or a bug) cannot undo a settled order.
	for _, step := range []struct {
		typ  string
		want order.Status
	}{
		{message.EventInventoryReserved, order.StatusPending},
		{message.EventPaymentAuthorized, order.StatusConfirmed},
		{message.EventInventoryReleased, order.StatusConfirmed},
	} {
		rec := event(t, step.typ, p)
		if err := o.HandleEvent(ctx, rec); err != nil {
			t.Fatal(err)
		}
		if err := o.HandleEvent(ctx, rec); err != nil { // redelivered
			t.Fatal(err)
		}
		if got := status(); got != step.want {
			t.Fatalf("after %s: %s, want %s", step.typ, got, step.want)
		}
	}

	keyed := spec
	keyed.IdempotencyKey = "k"
	first, err := o.PlaceOrder(ctx, keyed)
	if err != nil {
		t.Fatal(err)
	}
	again, err := o.PlaceOrder(ctx, keyed)
	if err != nil || !again.Existing || again.Order.ID != first.Order.ID {
		t.Fatalf("retry %+v, %v", again, err)
	}
	keyed.Items[0].Quantity = 3
	if _, err := o.PlaceOrder(ctx, keyed); !errors.Is(err, orchestrator.ErrKeyReused) {
		t.Fatalf("reused key: %v", err)
	}
}

func sagaCommand() saga.Command {
	return saga.Command{SagaID: "o", Subject: "o", Step: "reserve", Attempt: 1, Kind: saga.KindCompensate, Name: message.InventoryRelease}
}
