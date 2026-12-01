package message

import (
	"testing"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// BenchmarkCommandRoundTrip is one command's trip through the contracts:
// wrapped, encoded as a record, decoded and read back as a command, as
// the orchestrator and a participant do for every step.
func BenchmarkCommandRoundTrip(b *testing.B) {
	s, err := saga.New(orderSaga, "saga-1", "order-42", t0)
	if err != nil {
		b.Fatal(err)
	}
	cmd, err := s.Start(t0)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		env, err := FromCommand(cmd, "ordersd", "", reserve, t0)
		if err != nil {
			b.Fatal(err)
		}
		rec, err := Encode(TopicInventoryCommands, env)
		if err != nil {
			b.Fatal(err)
		}
		back, err := Decode(rec)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := back.Command(); err != nil {
			b.Fatal(err)
		}
	}
}
