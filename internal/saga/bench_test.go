package saga

import (
	"testing"
	"time"
)

// BenchmarkHappyPath is a whole saga in memory: created, started, and its
// three steps answered. It is what the orchestrator spends deciding,
// before any I/O.
func BenchmarkHappyPath(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		s, err := New(placeOrder, "saga-1", "order-1", t0)
		if err != nil {
			b.Fatal(err)
		}
		cmd, err := s.Start(t0)
		if err != nil {
			b.Fatal(err)
		}
		next := &cmd
		for next != nil {
			next, err = s.Apply(Reply{SagaID: next.SagaID, Step: next.Step, Attempt: next.Attempt, Outcome: OutcomeSucceeded}, t0.Add(time.Second))
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}

// BenchmarkCompensation declines the payment and undoes the reservation.
func BenchmarkCompensation(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		s, _ := New(placeOrder, "saga-1", "order-1", t0)
		cmd, _ := s.Start(t0)
		next, _ := s.Apply(Reply{SagaID: cmd.SagaID, Step: cmd.Step, Attempt: cmd.Attempt, Outcome: OutcomeSucceeded}, t0)
		next, _ = s.Apply(Reply{SagaID: next.SagaID, Step: next.Step, Attempt: next.Attempt, Outcome: OutcomeFailed, Reason: "declined"}, t0)
		if _, err := s.Apply(Reply{SagaID: next.SagaID, Step: next.Step, Attempt: next.Attempt, Outcome: OutcomeSucceeded}, t0); err != nil || s.State != StateCompensated {
			b.Fatal(err, s.State)
		}
	}
}
