package order

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

var t0 = time.Date(2026, 11, 12, 9, 0, 0, 0, time.UTC)

var tea = Spec{CustomerID: "cust-1", Currency: "VND", Items: []Item{
	{SKU: "TEA-1", Quantity: 2, UnitPriceMinor: 45_000},
	{SKU: "CUP-9", Quantity: 1, UnitPriceMinor: 30_000},
}}

func TestNewComputesTheTotal(t *testing.T) {
	o, err := New(tea, "order-1", t0)
	if err != nil {
		t.Fatal(err)
	}
	if o.AmountMinor != 120_000 || o.Status != StatusPending || o.Currency != "VND" || len(o.Items) != 2 {
		t.Fatalf("order = %+v", o)
	}
	// The order owns its items: changing the spec afterwards changes nothing.
	tea.Items[0].Quantity = 99
	defer func() { tea.Items[0].Quantity = 2 }()
	if o.Items[0].Quantity != 2 {
		t.Fatal("order shares its items with the spec")
	}
}

func TestNewRejects(t *testing.T) {
	big := Spec{CustomerID: "c", Currency: "USD", Items: []Item{
		{SKU: "A", Quantity: 2, UnitPriceMinor: math.MaxInt64 / 2},
		{SKU: "B", Quantity: 1, UnitPriceMinor: 2},
	}}
	tests := []struct {
		name string
		spec Spec
		id   string
		want []string
	}{
		{"empty", Spec{}, "", []string{"id is required", "customer id", "currency", "1 to 100 items"}},
		{"bad lines", Spec{CustomerID: "c", Currency: "VND", Items: []Item{{SKU: "", Quantity: 0}, {SKU: "X", Quantity: 1, UnitPriceMinor: 0}}}, "o",
			[]string{"item 0: sku is required", "item 0: quantity", "item 1: unit price"}},
		{"duplicate sku", Spec{CustomerID: "c", Currency: "VND", Items: []Item{{"A", 1, 1}, {"A", 1, 1}}}, "o", []string{"appears twice"}},
		{"too many", Spec{CustomerID: "c", Currency: "VND", Items: make([]Item, MaxItems+1)}, "o", []string{"1 to 100 items"}},
		{"overflow", big, "o", []string{"64 bits"}},
		{"line overflow", Spec{CustomerID: "c", Currency: "USD", Items: []Item{{"A", 3, math.MaxInt64 / 2}}}, "o", []string{"64 bits"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New(tt.spec, tt.id, t0)
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("error = %v", err)
			}
			for _, w := range tt.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q lacks %q", err, w)
				}
			}
		})
	}
	// Right at the limit is fine.
	ok := Spec{CustomerID: "c", Currency: "USD", Items: []Item{{"A", 1, math.MaxInt64 - 1}, {"B", 1, 1}}}
	if o, err := New(ok, "o", t0); err != nil || o.AmountMinor != math.MaxInt64 {
		t.Fatalf("at the limit: %+v, %v", o, err)
	}
}

func TestStartSendsTheReservation(t *testing.T) {
	o, _ := New(tea, "order-1", t0)
	s, recs, err := Start(o, "saga-1", t0)
	if err != nil {
		t.Fatal(err)
	}
	if s.State != saga.StateRunning || s.Subject != "order-1" || len(recs) != 1 {
		t.Fatalf("saga %s subject %s, %d records", s.State, s.Subject, len(recs))
	}
	if recs[0].Topic != message.TopicInventoryCommands {
		t.Fatalf("topic %s", recs[0].Topic)
	}
	env, err := message.Decode(recs[0])
	if err != nil {
		t.Fatal(err)
	}
	var p message.ReservePayload
	if err := env.DecodePayload(&p); err != nil || p.OrderID != "order-1" || len(p.Items) != 2 || p.Items[1] != (message.Item{SKU: "CUP-9", Quantity: 1}) {
		t.Fatalf("reserve payload = %+v, %v", p, err)
	}
}

func TestRetriedCommandsAreHeldBack(t *testing.T) {
	o, _ := New(tea, "order-1", t0)
	s, recs, err := Start(o, "saga-1", t0)
	if err != nil {
		t.Fatal(err)
	}
	if recs[0].Delay != 0 {
		t.Fatalf("first reservation held back %v", recs[0].Delay)
	}
	cmd, err := s.Apply(saga.Reply{SagaID: "saga-1", Step: "reserve", Attempt: 1, Outcome: saga.OutcomeRetry}, t0)
	if err != nil {
		t.Fatal(err)
	}
	recs, err = Records(*cmd, o, "reply-1", t0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].Delay != Saga.Steps[0].Backoff || recs[0].Delay == 0 {
		t.Fatalf("retry records %+v, want one held back for the reserve's backoff", recs)
	}
}

func TestEveryCommandHasItsPayload(t *testing.T) {
	o, _ := New(tea, "order-1", t0)
	for _, st := range Saga.Steps {
		for _, name := range []string{st.Action, st.Compensation} {
			if name == "" || name == ConfirmCommand {
				continue
			}
			recs, err := Records(saga.Command{SagaID: "s", Subject: o.ID, Step: st.Name, Attempt: 1, Name: name}, o, "cause", t0)
			if err != nil || len(recs) != 1 {
				t.Fatalf("%s: %v", name, err)
			}
			env, err := message.Decode(recs[0])
			if err != nil || env.CausationID != "cause" || env.Type != name {
				t.Fatalf("%s: %+v, %v", name, env, err)
			}
		}
	}
	auth, _ := Payload(saga.Command{Name: message.PaymentAuthorize}, o)
	if a := auth.(message.AuthorizePayload); a.AmountMinor != 120_000 || a.Currency != "VND" {
		t.Fatalf("authorize = %+v", a)
	}
	if recs, err := Records(saga.Command{Name: ConfirmCommand}, o, "", t0); err != nil || recs != nil {
		t.Fatal("the local confirm step must not produce records")
	}
	if _, err := Payload(saga.Command{Name: "shipping.book"}, o); err == nil {
		t.Fatal("unknown command accepted")
	}
	if err := Saga.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestStatusOf(t *testing.T) {
	for st, want := range map[saga.State]Status{
		saga.StatePending: StatusPending, saga.StateRunning: StatusPending, saga.StateCompensating: StatusPending,
		saga.StateCompleted: StatusConfirmed, saga.StateCompensated: StatusRejected, saga.StateFailed: StatusFailed,
	} {
		if got := StatusOf(st); got != want {
			t.Errorf("StatusOf(%s) = %s, want %s", st, got, want)
		}
	}
}
