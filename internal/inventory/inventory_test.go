package inventory

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/participant"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/testdb"
)

func newDB(t *testing.T, stock map[string]int) *sql.DB {
	t.Helper()
	db := testdb.New(t, Migrate)
	if err := Restock(context.Background(), db, stock); err != nil {
		t.Fatal(err)
	}
	return db
}

// command builds a reserve or release envelope for order.
func command(t *testing.T, name, orderID string, p message.Payload) message.Envelope {
	t.Helper()
	kind := saga.KindAction
	if name == message.InventoryRelease {
		kind = saga.KindCompensate
	}
	env, err := message.FromCommand(saga.Command{SagaID: "saga-" + orderID, Subject: orderID, Step: "reserve",
		Attempt: 1, Kind: kind, Name: name, Deadline: time.Now().Add(time.Minute)}, "ordersd", "", p, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return env
}

// run applies one command in its own transaction, as the runtime does.
func run(t *testing.T, db *sql.DB, cmd message.Envelope) participant.Result {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	res, err := Handlers()[cmd.Type](context.Background(), tx, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return res
}

func reserveCmd(t *testing.T, orderID string, items ...message.Item) message.Envelope {
	return command(t, message.InventoryReserve, orderID, message.ReservePayload{OrderID: orderID, Items: items})
}

func releaseCmd(t *testing.T, orderID string) message.Envelope {
	return command(t, message.InventoryRelease, orderID, message.ReleasePayload{OrderID: orderID})
}

func levels(t *testing.T, db *sql.DB) map[string]Level {
	t.Helper()
	l, err := Levels(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestReserveHoldsEveryLineOrNone(t *testing.T) {
	db := newDB(t, map[string]int{"TEA": 10, "CUP": 1})
	res := run(t, db, reserveCmd(t, "o1", message.Item{SKU: "TEA", Quantity: 3}, message.Item{SKU: "CUP", Quantity: 1}))
	if res.Outcome != saga.OutcomeSucceeded || res.Reference == "" {
		t.Fatalf("reserve = %+v", res)
	}
	if l := levels(t, db); l["TEA"] != (Level{10, 3}) || l["CUP"] != (Level{1, 1}) {
		t.Fatalf("levels %+v", l)
	}

	// One line short: nothing is held for this order, not even the lines
	// that would fit.
	res = run(t, db, reserveCmd(t, "o2", message.Item{SKU: "TEA", Quantity: 2}, message.Item{SKU: "CUP", Quantity: 1}, message.Item{SKU: "MUG", Quantity: 1}))
	if res.Outcome != saga.OutcomeFailed || !strings.Contains(res.Reason, "CUP (0 available, 1 asked)") || !strings.Contains(res.Reason, "MUG (unknown)") {
		t.Fatalf("short reserve = %+v", res)
	}
	if l := levels(t, db); l["TEA"].Reserved != 3 {
		t.Fatalf("a failed reserve held stock: %+v", l)
	}

	// The same SKU on two lines counts once, summed.
	res = run(t, db, reserveCmd(t, "o3", message.Item{SKU: "TEA", Quantity: 4}, message.Item{SKU: "TEA", Quantity: 4}))
	if res.Outcome != saga.OutcomeFailed {
		t.Fatalf("8 TEA with 7 available = %+v", res)
	}
}

func TestReserveIsIdempotentPerOrder(t *testing.T) {
	db := newDB(t, map[string]int{"TEA": 10})
	first := run(t, db, reserveCmd(t, "o1", message.Item{SKU: "TEA", Quantity: 4}))
	// A second attempt (a new message, after a timeout) for the same order.
	again := run(t, db, reserveCmd(t, "o1", message.Item{SKU: "TEA", Quantity: 4}))
	if first.Outcome != saga.OutcomeSucceeded || again.Outcome != saga.OutcomeSucceeded {
		t.Fatalf("%+v, %+v", first, again)
	}
	if l := levels(t, db); l["TEA"].Reserved != 4 {
		t.Fatalf("reserved %d after a repeated reserve, want 4", l["TEA"].Reserved)
	}
}

func TestReleaseFreesAndLeavesATombstone(t *testing.T) {
	db := newDB(t, map[string]int{"TEA": 10})
	run(t, db, reserveCmd(t, "o1", message.Item{SKU: "TEA", Quantity: 4}))
	if res := run(t, db, releaseCmd(t, "o1")); res.Outcome != saga.OutcomeSucceeded {
		t.Fatalf("release = %+v", res)
	}
	if l := levels(t, db); l["TEA"].Reserved != 0 {
		t.Fatalf("after release: %+v", l)
	}
	if res := run(t, db, releaseCmd(t, "o1")); res.Outcome != saga.OutcomeSucceeded {
		t.Fatalf("second release = %+v", res)
	}
	// A release that overtook its reserve (the orchestrator timed the
	// reserve out and compensated): it succeeds, and the reserve that
	// arrives afterwards is refused rather than holding stock forever.
	if res := run(t, db, releaseCmd(t, "o2")); res.Outcome != saga.OutcomeSucceeded {
		t.Fatalf("release of nothing = %+v", res)
	}
	if res := run(t, db, reserveCmd(t, "o2", message.Item{SKU: "TEA", Quantity: 1})); res.Outcome != saga.OutcomeFailed || !strings.Contains(res.Reason, "already released") {
		t.Fatalf("late reserve = %+v", res)
	}
	if l := levels(t, db); l["TEA"].Reserved != 0 {
		t.Fatalf("a late reserve held stock: %+v", l)
	}
}

func TestTheLastUnitGoesToExactlyOneOrder(t *testing.T) {
	db := newDB(t, map[string]int{"LAST": 1})
	const buyers = 10
	var (
		wg  sync.WaitGroup
		mu  sync.Mutex
		won int
	)
	cmds := make([]message.Envelope, buyers)
	for i := range buyers {
		cmds[i] = reserveCmd(t, fmt.Sprintf("o%d", i), message.Item{SKU: "LAST", Quantity: 1})
	}
	for _, cmd := range cmds {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, err := db.BeginTx(context.Background(), nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer func() { _ = tx.Rollback() }()
			res, err := reserve(context.Background(), tx, cmd)
			if err != nil {
				t.Error(err)
				return
			}
			if err := tx.Commit(); err != nil {
				t.Error(err)
				return
			}
			if res.Outcome == saga.OutcomeSucceeded {
				mu.Lock()
				won++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if won != 1 {
		t.Fatalf("%d of %d orders got the last unit", won, buyers)
	}
	if l := levels(t, db); l["LAST"] != (Level{1, 1}) {
		t.Fatalf("levels %+v", l)
	}
}

func TestSchemaKeepsReservedWithinOnHand(t *testing.T) {
	db := newDB(t, map[string]int{"TEA": 5})
	run(t, db, reserveCmd(t, "o1", message.Item{SKU: "TEA", Quantity: 5}))
	if _, err := db.ExecContext(context.Background(), `UPDATE stock SET reserved = 6`); err == nil {
		t.Fatal("reserved above on hand accepted")
	}
	if err := Restock(context.Background(), db, map[string]int{"TEA": 4}); err == nil {
		t.Fatal("restocked below what is reserved")
	}
	if err := Restock(context.Background(), db, map[string]int{"TEA": 9, "NEW": 2}); err != nil {
		t.Fatal(err)
	}
	if l := levels(t, db); l["TEA"] != (Level{9, 5}) || l["NEW"] != (Level{2, 0}) {
		t.Fatalf("levels %+v", l)
	}
}

func TestMalformedPayloadIsAFailureNotARetry(t *testing.T) {
	db := newDB(t, map[string]int{"TEA": 5})
	cmd := reserveCmd(t, "o1", message.Item{SKU: "TEA", Quantity: 1})
	cmd.Payload = []byte(`{"order_id":"o1","items":[]}`)
	if res := run(t, db, cmd); res.Outcome != saga.OutcomeFailed {
		t.Fatalf("empty reserve = %+v", res)
	}
}
