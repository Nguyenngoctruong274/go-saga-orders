package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// placedWith creates an order from spec with id n, at created.
func placedWith(t *testing.T, s *Store, spec order.Spec, n int, created time.Time) error {
	t.Helper()
	o, err := order.New(spec, fmt.Sprintf("order-%d", n), created)
	if err != nil {
		t.Fatal(err)
	}
	sg, recs, err := order.Start(o, fmt.Sprintf("saga-%d", n), created)
	if err != nil {
		t.Fatal(err)
	}
	return s.CreateOrder(context.Background(), o, sg, recs)
}

func TestIdempotencyKeys(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	keyed := spec
	keyed.IdempotencyKey = "checkout-1"
	if err := placedWith(t, s, keyed, 1, t0); err != nil {
		t.Fatal(err)
	}
	got, err := s.OrderByKey(ctx, "cust-1", "checkout-1")
	if err != nil || got.ID != "order-1" || got.IdempotencyKey != "checkout-1" || got.Fingerprint != keyed.Fingerprint() {
		t.Fatalf("order by key = %+v, %v", got, err)
	}
	// The same key again, for the same customer: refused by the index.
	if err := placedWith(t, s, keyed, 2, t0); !errors.Is(err, ErrDuplicateKey) {
		t.Fatalf("second order with the key: %v", err)
	}
	// Keys are scoped to the customer; orders without a key never clash.
	other := keyed
	other.CustomerID = "cust-2"
	for i, sp := range []order.Spec{other, spec, spec} {
		if err := placedWith(t, s, sp, 3+i, t0); err != nil {
			t.Fatalf("order %d: %v", 3+i, err)
		}
	}
	if o, err := s.GetOrder(ctx, "order-4"); err != nil || o.IdempotencyKey != "" || o.Fingerprint != "" {
		t.Fatalf("order without a key = %+v, %v", o, err)
	}
	if _, err := s.OrderByKey(ctx, "cust-1", "nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown key: %v", err)
	}
	// The schema keeps a key and its fingerprint together.
	if _, err := s.db.ExecContext(ctx, `UPDATE orders SET fingerprint = NULL WHERE id = 'order-1'`); err == nil {
		t.Fatal("a key without its fingerprint was stored")
	}
}

func TestListSagas(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	// Five sagas, one second apart; saga-2 and saga-3 share a creation
	// time, so the id breaks the tie.
	created := []time.Time{t0, t0.Add(time.Second), t0.Add(time.Second), t0.Add(3 * time.Second), t0.Add(4 * time.Second)}
	for i, at := range created {
		if err := placedWith(t, s, spec, i+1, at); err != nil {
			t.Fatal(err)
		}
	}
	failedSaga(t, s, 9, t0.Add(10*time.Second)) // created at t0 like saga-1; the id breaks the tie

	var all []string
	var cur SagaCursor
	for page := 0; ; page++ {
		got, next, err := s.ListSagas(ctx, SagaFilter{After: cur, Limit: 2})
		if err != nil {
			t.Fatal(err)
		}
		for _, sm := range got {
			all = append(all, sm.ID)
		}
		if next == (SagaCursor{}) {
			break
		}
		if page > 5 {
			t.Fatal("pagination does not end")
		}
		cur = next
	}
	want := []string{"saga-5", "saga-4", "saga-3", "saga-2", "saga-9", "saga-1"}
	if fmt.Sprint(all) != fmt.Sprint(want) {
		t.Fatalf("pages = %v, want %v", all, want)
	}

	got, next, err := s.ListSagas(ctx, SagaFilter{State: saga.StateRunning, Limit: 10})
	if err != nil || len(got) != 5 || next != (SagaCursor{}) {
		t.Fatalf("running = %d, %+v, %v", len(got), next, err)
	}
	if sm := got[0]; sm.ID != "saga-5" || sm.Step != "reserve" || sm.OrderID != "order-5" || sm.Definition != order.Saga.Name || sm.Version != 1 {
		t.Fatalf("summary %+v", sm)
	}
	got, _, err = s.ListSagas(ctx, SagaFilter{State: saga.StateFailed, Limit: 10})
	if err != nil || len(got) != 1 || got[0].Step != "" || got[0].Reason == "" {
		t.Fatalf("failed = %+v, %v", got, err)
	}
	for _, bad := range []SagaFilter{{Limit: 0}, {Limit: 501}, {Limit: 1, State: "bogus"}} {
		if _, _, err := s.ListSagas(ctx, bad); err == nil {
			t.Errorf("filter %+v accepted", bad)
		}
	}
}
