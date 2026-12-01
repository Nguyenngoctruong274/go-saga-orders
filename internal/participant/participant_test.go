package participant_test

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/inventory"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/participant"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/testdb"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// capture records published replies; failing makes Publish fail.
type capture struct {
	mu      sync.Mutex
	recs    []message.Record
	failing bool
}

func (c *capture) Publish(_ context.Context, recs ...message.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failing {
		return errors.New("broker unavailable")
	}
	c.recs = append(c.recs, recs...)
	return nil
}

func (c *capture) all() []message.Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]message.Record(nil), c.recs...)
}

// counting wraps a handler and counts its runs.
type counting struct {
	mu    sync.Mutex
	calls int
	h     participant.Handler
	err   error
}

func (c *counting) handle(ctx context.Context, tx *sql.Tx, cmd message.Envelope) (participant.Result, error) {
	c.mu.Lock()
	c.calls++
	err := c.err
	c.mu.Unlock()
	if err != nil {
		return participant.Result{}, err
	}
	return c.h(ctx, tx, cmd)
}

func setup(t *testing.T) (*sql.DB, *participant.Runtime, *capture, *counting) {
	t.Helper()
	db := testdb.New(t, inventory.Migrate)
	if err := inventory.Restock(context.Background(), db, map[string]int{"TEA": 10}); err != nil {
		t.Fatal(err)
	}
	pub := &capture{}
	c := &counting{h: inventory.Handlers()[message.InventoryReserve]}
	rt := participant.New(db, pub, "inventoryd", map[string]participant.Handler{message.InventoryReserve: c.handle}, quiet)
	return db, rt, pub, c
}

func reserveRecord(t *testing.T) message.Record {
	t.Helper()
	env, err := message.FromCommand(saga.Command{SagaID: "saga-1", Subject: "o1", Step: "reserve", Attempt: 1,
		Name: message.InventoryReserve, Deadline: time.Now().Add(time.Minute)}, "ordersd", "",
		message.ReservePayload{OrderID: "o1", Items: []message.Item{{SKU: "TEA", Quantity: 2}}}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	rec, err := message.Encode(message.TopicInventoryCommands, env)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func reserved(t *testing.T, db *sql.DB) int {
	t.Helper()
	l, err := inventory.Levels(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	return l["TEA"].Reserved
}

func TestOneEffectAndTheSameReplyPerCommand(t *testing.T) {
	db, rt, pub, c := setup(t)
	rec := reserveRecord(t)
	for range 3 {
		if err := rt.HandleCommand(context.Background(), rec); err != nil {
			t.Fatal(err)
		}
	}
	got := pub.all()
	if c.calls != 1 || len(got) != 3 {
		t.Fatalf("handler ran %d times, %d replies published; want 1 and 3", c.calls, len(got))
	}
	// Every delivery gets the very same reply, id included, so the
	// orchestrator's inbox drops the copies.
	for _, r := range got[1:] {
		if string(r.Value) != string(got[0].Value) || r.Topic != message.TopicSagaReplies {
			t.Fatal("a duplicate got a different reply")
		}
	}
	env, err := message.Decode(got[0])
	if err != nil {
		t.Fatal(err)
	}
	r, err := env.Reply()
	cmd, _ := message.Decode(rec)
	if err != nil || r.Outcome != saga.OutcomeSucceeded || env.CausationID != cmd.ID || env.Source != "inventoryd" {
		t.Fatalf("reply %+v, %v", env, err)
	}
	if n := reserved(t, db); n != 2 {
		t.Fatalf("reserved %d, want 2", n)
	}
}

func TestHandlerErrorsLeaveNoTrace(t *testing.T) {
	db, rt, pub, c := setup(t)
	c.err = errors.New("deadlock detected")
	if err := rt.HandleCommand(context.Background(), reserveRecord(t)); err == nil {
		t.Fatal("handler error swallowed")
	}
	c.err = nil
	if err := rt.HandleCommand(context.Background(), reserveRecord(t)); err != nil {
		t.Fatal(err)
	}
	if c.calls != 2 || len(pub.all()) != 1 || reserved(t, db) != 2 {
		t.Fatalf("calls %d, replies %d, reserved %d", c.calls, len(pub.all()), reserved(t, db))
	}
}

func TestLostReplyIsResentNotRedone(t *testing.T) {
	db, rt, pub, c := setup(t)
	rec := reserveRecord(t)
	pub.failing = true
	if err := rt.HandleCommand(context.Background(), rec); err == nil {
		t.Fatal("a reply that was not published was reported as handled")
	}
	pub.failing = false
	if err := rt.HandleCommand(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	if c.calls != 1 || len(pub.all()) != 1 || reserved(t, db) != 2 {
		t.Fatalf("calls %d, replies %d, reserved %d: the redelivery must resend, not reserve again", c.calls, len(pub.all()), reserved(t, db))
	}
}

func TestInjectedFaults(t *testing.T) {
	db, rt, pub, c := setup(t)
	rec := reserveRecord(t)

	rt.InjectFaults(participant.Faults{FailBefore: 1})
	if err := rt.HandleCommand(context.Background(), rec); !errors.Is(err, participant.ErrInjected) {
		t.Fatalf("fail before: %v", err)
	}
	if c.calls != 0 || reserved(t, db) != 0 {
		t.Fatal("a failure on receipt had an effect")
	}

	rt.InjectFaults(participant.Faults{DropReply: 1})
	if err := rt.HandleCommand(context.Background(), rec); !errors.Is(err, participant.ErrInjected) {
		t.Fatalf("drop reply: %v", err)
	}
	if c.calls != 1 || reserved(t, db) != 2 || len(pub.all()) != 0 {
		t.Fatal("the effect should be committed and the reply lost")
	}
	// The redelivery finds the command handled and resends its reply,
	// even with drops still on: duplicates are not dice-rolled.
	if err := rt.HandleCommand(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	if c.calls != 1 || len(pub.all()) != 1 {
		t.Fatalf("calls %d, replies %d", c.calls, len(pub.all()))
	}

	rt.InjectFaults(participant.Faults{FailBefore: 0.5, Rand: rand.New(rand.NewPCG(1, 2))})
	failed := 0
	for range 200 {
		if err := rt.HandleCommand(context.Background(), rec); errors.Is(err, participant.ErrInjected) {
			failed++
		}
	}
	if failed < 70 || failed > 130 {
		t.Fatalf("%d of 200 failed at a rate of 0.5", failed)
	}
}

func TestCommandsItCannotHandleAreDeadLettered(t *testing.T) {
	_, rt, _, _ := setup(t)
	if err := rt.HandleCommand(context.Background(), message.Record{Value: []byte("nope")}); !kafka.IsPermanent(err) {
		t.Fatalf("garbage: %v", err)
	}
	env, _ := message.FromCommand(saga.Command{SagaID: "s", Subject: "o", Step: "pay", Attempt: 1, Name: message.PaymentVoid,
		Deadline: time.Now()}, "ordersd", "", message.VoidPayload{OrderID: "o"}, time.Now())
	rec, _ := message.Encode(message.TopicInventoryCommands, env)
	if err := rt.HandleCommand(context.Background(), rec); !kafka.IsPermanent(err) {
		t.Fatalf("a payment command at inventoryd: %v", err)
	}
	reply, _ := message.NewReply(env, "x", saga.OutcomeSucceeded, "", nil, time.Now())
	rec, _ = message.Encode(message.TopicInventoryCommands, reply)
	if err := rt.HandleCommand(context.Background(), rec); !kafka.IsPermanent(err) {
		t.Fatalf("a reply on a command topic: %v", err)
	}
}

func TestPruneInbox(t *testing.T) {
	db, rt, _, _ := setup(t)
	if err := rt.HandleCommand(context.Background(), reserveRecord(t)); err != nil {
		t.Fatal(err)
	}
	if n, err := participant.PruneInbox(context.Background(), db, time.Hour); err != nil || n != 0 {
		t.Fatalf("pruned %d, %v", n, err)
	}
	if n, err := participant.PruneInbox(context.Background(), db, -time.Hour); err != nil || n != 1 {
		t.Fatalf("pruned %d, %v", n, err)
	}
}
