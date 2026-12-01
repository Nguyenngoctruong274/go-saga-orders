package payment

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/participant"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/testdb"
)

const limit = 1_000_000

func run(t *testing.T, db *sql.DB, name string, p message.Payload) participant.Result {
	t.Helper()
	env, err := message.FromCommand(saga.Command{SagaID: "s", Subject: "o", Step: "pay", Attempt: 1,
		Name: name, Deadline: time.Now().Add(time.Minute)}, "ordersd", "", p, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	res, err := Handlers(limit)[name](context.Background(), tx, env)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return res
}

func auth(orderID string, amount int64) message.AuthorizePayload {
	return message.AuthorizePayload{OrderID: orderID, AmountMinor: amount, Currency: "VND"}
}

func TestAuthorizeVoidAndTheirRepeats(t *testing.T) {
	db := testdb.New(t, Migrate)
	ctx := context.Background()
	if res := run(t, db, message.PaymentAuthorize, auth("o1", 90_000)); res.Outcome != saga.OutcomeSucceeded {
		t.Fatalf("authorize = %+v", res)
	}
	// A retried attempt for the same order and amount succeeds; another
	// amount for the same order is refused.
	if res := run(t, db, message.PaymentAuthorize, auth("o1", 90_000)); res.Outcome != saga.OutcomeSucceeded {
		t.Fatalf("repeat = %+v", res)
	}
	if res := run(t, db, message.PaymentAuthorize, auth("o1", 95_000)); res.Outcome != saga.OutcomeFailed {
		t.Fatalf("different amount = %+v", res)
	}
	a, ok, err := Get(ctx, db, "o1")
	if err != nil || !ok || a != (Authorization{90_000, "VND", "authorized"}) {
		t.Fatalf("authorization = %+v, %v, %v", a, ok, err)
	}
	for range 2 {
		if res := run(t, db, message.PaymentVoid, message.VoidPayload{OrderID: "o1"}); res.Outcome != saga.OutcomeSucceeded {
			t.Fatalf("void = %+v", res)
		}
	}
	if a, _, _ := Get(ctx, db, "o1"); a.Status != "voided" || a.AmountMinor != 90_000 {
		t.Fatalf("after void %+v", a)
	}
}

func TestDeclinesOverTheLimit(t *testing.T) {
	db := testdb.New(t, Migrate)
	res := run(t, db, message.PaymentAuthorize, auth("o1", limit+1))
	if res.Outcome != saga.OutcomeFailed || !strings.Contains(res.Reason, "declined") {
		t.Fatalf("over the limit = %+v", res)
	}
	if _, ok, _ := Get(context.Background(), db, "o1"); ok {
		t.Fatal("a declined authorization was stored")
	}
	if res := run(t, db, message.PaymentAuthorize, auth("o2", limit)); res.Outcome != saga.OutcomeSucceeded {
		t.Fatalf("at the limit = %+v", res)
	}
}

func TestVoidBeforeAuthorizeBlocksTheLateAuthorize(t *testing.T) {
	db := testdb.New(t, Migrate)
	if res := run(t, db, message.PaymentVoid, message.VoidPayload{OrderID: "o1"}); res.Outcome != saga.OutcomeSucceeded {
		t.Fatalf("void of nothing = %+v", res)
	}
	res := run(t, db, message.PaymentAuthorize, auth("o1", 10))
	if res.Outcome != saga.OutcomeFailed || !strings.Contains(res.Reason, "already voided") {
		t.Fatalf("late authorize = %+v", res)
	}
	if a, _, _ := Get(context.Background(), db, "o1"); a.Status != "voided" || a.AmountMinor != 0 {
		t.Fatalf("tombstone = %+v", a)
	}
}
