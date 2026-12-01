package orchestrator

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/testdb"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

var spec = order.Spec{CustomerID: "cust-1", Currency: "VND", Items: []order.Item{
	{SKU: "TEA-1", Quantity: 2, UnitPriceMinor: 45_000},
}}

type fixture struct {
	db    *sql.DB
	store *postgres.Store
	orch  *Orchestrator
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	db := testdb.New(t, postgres.Migrate)
	st := postgres.NewStore(db)
	return &fixture{db: db, store: st, orch: New(st, quiet)}
}

// held asserts that nothing is due in the outbox but n commands wait out
// their backoff, then ends the wait, as if the backoff had passed.
func (f *fixture) held(t *testing.T, n int) {
	t.Helper()
	if got := f.sent(t); len(got) != 0 {
		t.Fatalf("%d commands sent at once, want them held back for their backoff", len(got))
	}
	res, err := f.db.ExecContext(context.Background(),
		`UPDATE outbox SET available_at = now() WHERE published_at IS NULL AND available_at > now()`)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := res.RowsAffected(); got != int64(n) {
		t.Fatalf("%d commands held back, want %d", got, n)
	}
}

// sent drains the outbox and returns the commands queued since the last
// call, decoded.
func (f *fixture) sent(t *testing.T) []message.Envelope {
	t.Helper()
	var out []message.Envelope
	_, err := f.store.RelayOutbox(context.Background(), 100, func(_ context.Context, recs []message.Record) []error {
		for _, r := range recs {
			e, err := message.Decode(r)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, e)
		}
		return make([]error, len(recs))
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// only asserts that exactly one command was sent and returns it.
func (f *fixture) only(t *testing.T, wantType string) message.Envelope {
	t.Helper()
	got := f.sent(t)
	if len(got) != 1 || got[0].Type != wantType {
		types := []string{}
		for _, e := range got {
			types = append(types, e.Type)
		}
		t.Fatalf("sent %v, want exactly one %s", types, wantType)
	}
	return got[0]
}

// answer builds the participant's reply to cmd as a record on saga.replies.
func answer(t *testing.T, cmd message.Envelope, outcome saga.Outcome, reason string) message.Record {
	t.Helper()
	env, err := message.NewReply(cmd, "participant", outcome, reason, nil, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	rec, err := message.Encode(message.TopicSagaReplies, env)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func (f *fixture) place(t *testing.T) order.Order {
	t.Helper()
	p, err := f.orch.PlaceOrder(context.Background(), spec)
	o := p.Order
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func (f *fixture) handle(t *testing.T, rec message.Record) {
	t.Helper()
	if err := f.orch.HandleReply(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) status(t *testing.T, id string) (order.Status, *saga.Saga) {
	t.Helper()
	o, err := f.store.GetOrder(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	sg, err := f.store.SagaOf(context.Background(), order.Saga.Name, id)
	if err != nil {
		t.Fatal(err)
	}
	return o.Status, sg
}

func TestHappyPathConfirmsTheOrder(t *testing.T) {
	f := newFixture(t)
	p, err := f.orch.PlaceOrder(context.Background(), spec)
	ord, sg := p.Order, p.Saga
	if err != nil {
		t.Fatal(err)
	}
	if ord.AmountMinor != 90_000 || sg.Subject != ord.ID {
		t.Fatalf("placed %+v, saga about %s", ord, sg.Subject)
	}

	reserve := f.only(t, message.InventoryReserve)
	if reserve.CausationID != "" || reserve.Subject != ord.ID {
		t.Fatalf("reserve = %+v", reserve)
	}
	r1 := answer(t, reserve, saga.OutcomeSucceeded, "")
	f.handle(t, r1)

	authorize := f.only(t, message.PaymentAuthorize)
	r1env, _ := message.Decode(r1)
	if authorize.CausationID != r1env.ID || authorize.CorrelationID != sg.ID {
		t.Fatalf("authorize causation %s correlation %s; want the reply %s and the saga %s",
			authorize.CausationID, authorize.CorrelationID, r1env.ID, sg.ID)
	}
	var pay message.AuthorizePayload
	if err := authorize.DecodePayload(&pay); err != nil || pay.AmountMinor != 90_000 || pay.Currency != "VND" {
		t.Fatalf("authorize payload = %+v, %v", pay, err)
	}
	f.handle(t, answer(t, authorize, saga.OutcomeSucceeded, ""))

	// Confirm is local: nothing is sent, the saga completes, the order is
	// confirmed, all in the transaction of the payment reply.
	if got := f.sent(t); len(got) != 0 {
		t.Fatalf("sent %d records after the last reply, want none", len(got))
	}
	st, sg2 := f.status(t, ord.ID)
	if st != order.StatusConfirmed || sg2.State != saga.StateCompleted {
		t.Fatalf("order %s saga %s", st, sg2.State)
	}
}

func TestDeclinedPaymentReleasesTheStock(t *testing.T) {
	f := newFixture(t)
	p, err := f.orch.PlaceOrder(context.Background(), spec)
	ord := p.Order
	if err != nil {
		t.Fatal(err)
	}
	f.handle(t, answer(t, f.only(t, message.InventoryReserve), saga.OutcomeSucceeded, ""))
	f.handle(t, answer(t, f.only(t, message.PaymentAuthorize), saga.OutcomeFailed, "card declined"))

	release := f.only(t, message.InventoryRelease)
	if !release.Compensate {
		t.Fatal("release is not marked as a compensation")
	}
	if st, sg := f.status(t, ord.ID); st != order.StatusPending || sg.State != saga.StateCompensating {
		t.Fatalf("while compensating: order %s saga %s", st, sg.State)
	}
	f.handle(t, answer(t, release, saga.OutcomeSucceeded, ""))
	st, sg := f.status(t, ord.ID)
	if st != order.StatusRejected || sg.State != saga.StateCompensated || sg.Reason != "step pay failed: card declined" {
		t.Fatalf("order %s saga %s reason %q", st, sg.State, sg.Reason)
	}
}

func TestDuplicateAndStaleRepliesChangeNothing(t *testing.T) {
	f := newFixture(t)
	ord := f.place(t)
	reserve := f.only(t, message.InventoryReserve)
	retry := answer(t, reserve, saga.OutcomeRetry, "busy")
	f.handle(t, retry)
	f.held(t, 1)
	second := f.only(t, message.InventoryReserve)
	if second.Attempt != 2 {
		t.Fatalf("retry sent attempt %d", second.Attempt)
	}
	_, before := f.status(t, ord.ID)

	// The same reply delivered again: dropped by the inbox, not even
	// looked at by the saga (which would otherwise also find it stale).
	f.handle(t, retry)
	// A late success for attempt 1: a different message, stale for the saga.
	f.handle(t, answer(t, reserve, saga.OutcomeSucceeded, ""))
	_, after := f.status(t, ord.ID)
	if after.Version != before.Version || len(after.Timeline) != len(before.Timeline) {
		t.Fatalf("version %d -> %d, timeline %d -> %d", before.Version, after.Version, len(before.Timeline), len(after.Timeline))
	}
	if got := f.sent(t); len(got) != 0 {
		t.Fatalf("sent %d records for ignored replies", len(got))
	}
	// The live attempt still moves it.
	f.handle(t, answer(t, second, saga.OutcomeSucceeded, ""))
	f.only(t, message.PaymentAuthorize)
}

func TestConcurrentDeliveriesOfOneReplyApplyOnce(t *testing.T) {
	f := newFixture(t)
	f.place(t)
	rec := answer(t, f.only(t, message.InventoryReserve), saga.OutcomeSucceeded, "")
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f.orch.HandleReply(context.Background(), rec); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got := f.sent(t); len(got) != 1 {
		t.Fatalf("8 deliveries of one reply sent %d commands, want 1", len(got))
	}
}

func TestConcurrentRepliesToOneSagaAreSerialised(t *testing.T) {
	// Two orchestrators get two different replies for the same saga at
	// once: the live one and a stale one. The row lock makes them take
	// turns instead of one failing on the version check and retrying.
	f := newFixture(t)
	other := New(f.store, quiet)
	f.place(t)
	reserve := f.only(t, message.InventoryReserve)
	f.handle(t, answer(t, reserve, saga.OutcomeRetry, ""))
	f.held(t, 1)
	second := f.only(t, message.InventoryReserve)

	var wg sync.WaitGroup
	for i, rec := range []message.Record{answer(t, second, saga.OutcomeSucceeded, ""), answer(t, reserve, saga.OutcomeFailed, "late")} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o := f.orch
			if i == 1 {
				o = other
			}
			if err := o.HandleReply(context.Background(), rec); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	f.only(t, message.PaymentAuthorize) // the live reply won, the stale one was ignored
}

func TestBadRepliesAreDeadLettered(t *testing.T) {
	f := newFixture(t)
	if err := f.orch.HandleReply(context.Background(), message.Record{Value: []byte("{")}); !kafka.IsPermanent(err) {
		t.Fatalf("garbage: %v", err)
	}
	f.place(t)
	reserve := f.only(t, message.InventoryReserve)
	if err := f.orch.HandleReply(context.Background(), mustEncode(t, reserve, message.TopicSagaReplies)); !kafka.IsPermanent(err) {
		t.Fatalf("a command on the replies topic: %v", err)
	}
	ghost := reserve
	ghost.SagaID, ghost.CorrelationID = "saga-that-never-was", "saga-that-never-was"
	if err := f.orch.HandleReply(context.Background(), answer(t, ghost, saga.OutcomeSucceeded, "")); !kafka.IsPermanent(err) || !errors.Is(err, postgres.ErrNotFound) {
		t.Fatalf("reply for an unknown saga: %v", err)
	}
}

func mustEncode(t *testing.T, e message.Envelope, topic string) message.Record {
	t.Helper()
	r, err := message.Encode(topic, e)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestStateLivesInTheDatabase(t *testing.T) {
	// Two orchestrators, as two ordersd instances or one restarted: each
	// reply of one saga goes to a different one, and the saga still
	// completes, because neither keeps anything in memory.
	f := newFixture(t)
	second := New(f.store, quiet)
	ord := f.place(t)
	f.handle(t, answer(t, f.only(t, message.InventoryReserve), saga.OutcomeSucceeded, ""))
	if err := second.HandleReply(context.Background(), answer(t, f.only(t, message.PaymentAuthorize), saga.OutcomeSucceeded, "")); err != nil {
		t.Fatal(err)
	}
	if st, _ := f.status(t, ord.ID); st != order.StatusConfirmed {
		t.Fatalf("order %s", st)
	}
}

func TestInvalidOrdersAreRefusedWithoutWriting(t *testing.T) {
	f := newFixture(t)
	if _, err := f.orch.PlaceOrder(context.Background(), order.Spec{}); !errors.Is(err, order.ErrInvalid) {
		t.Fatalf("empty spec: %v", err)
	}
	if got := f.sent(t); len(got) != 0 {
		t.Fatal("an invalid order queued a command")
	}
}

func TestPruneInbox(t *testing.T) {
	f := newFixture(t)
	f.place(t)
	f.handle(t, answer(t, f.only(t, message.InventoryReserve), saga.OutcomeRetry, ""))
	if n, err := f.store.PruneInbox(context.Background(), time.Hour); err != nil || n != 0 {
		t.Fatalf("pruned %d, %v: the entry is fresh", n, err)
	}
	if n, err := f.store.PruneInbox(context.Background(), -time.Hour); err != nil || n != 1 {
		t.Fatalf("pruned %d, %v", n, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	f.orch.PruneInbox(ctx, time.Hour, 10*time.Millisecond) // returns when ctx ends
}
