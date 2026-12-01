package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/config"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/inventory"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/participant"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// records counts what was written to topics, waiting until nothing new
// has arrived for quiet.
func (s *system) records(t testing.TB, quiet time.Duration, topics ...string) map[string]int {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(s.brokers...), kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	byType := map[string]int{}
	for {
		ctx, cancel := context.WithTimeout(context.Background(), quiet)
		fs := cl.PollFetches(ctx)
		cancel()
		recs := fs.Records()
		if len(recs) == 0 {
			return byType
		}
		for _, r := range recs {
			byType[r.Topic]++
		}
	}
}

// outcome is what one mode made of the workload.
type outcome struct {
	statuses []order.Status
	stock    inventory.Level
	messages int
	sagas    int
}

// workload places the three kinds of order and waits for them to settle:
// one confirmed, one declined by paymentd after its stock was held, one
// short of stock.
func workload(t *testing.T, mode config.Mode) outcome {
	s := startIn(t, mode, map[string]int{"TEA": 3})
	ids := []string{
		s.place(t, "ok", order.Item{SKU: "TEA", Quantity: 1, UnitPriceMinor: 10_000}).ID,
		s.place(t, "rich", order.Item{SKU: "TEA", Quantity: 1, UnitPriceMinor: paymentLimit + 1}).ID,
		s.place(t, "greedy", order.Item{SKU: "TEA", Quantity: 5, UnitPriceMinor: 10}).ID,
	}
	var out outcome
	for _, id := range ids {
		st, sg := s.settled(t, id)
		out.statuses = append(out.statuses, st)
		if sg != nil {
			out.sagas++
		}
	}
	// Settled is not quite done in choreography mode: inventoryd's release
	// is what settles the declined order, so everything has happened by now
	// in both modes. Count what crossed Kafka.
	topics := []string{message.TopicInventoryCommands, message.TopicPaymentCommands, message.TopicSagaReplies, message.TopicOrderEvents}
	for _, n := range s.records(t, 300*time.Millisecond, topics...) {
		out.messages += n
	}
	out.stock = s.stock(t, "TEA")
	return out
}

// TestOrchestrationAndChoreographyAgree runs one workload in both modes,
// on the same participants' code: the business outcome is the same, and
// the difference is in what it took.
func TestOrchestrationAndChoreographyAgree(t *testing.T) {
	orch := workload(t, config.Orchestration)
	chor := workload(t, config.Choreography)
	want := fmt.Sprint([]order.Status{order.StatusConfirmed, order.StatusRejected, order.StatusRejected})
	for name, o := range map[string]outcome{"orchestration": orch, "choreography": chor} {
		if fmt.Sprint(o.statuses) != want {
			t.Errorf("%s: orders %v, want %s", name, o.statuses, want)
		}
		if o.stock != (inventory.Level{OnHand: 3, Reserved: 1}) {
			t.Errorf("%s: stock %+v, want the confirmed order's unit held and nothing else", name, o.stock)
		}
	}
	// Orchestration: a command and a reply per step taken (4 to confirm,
	// 6 to decline and release, 2 to run out of stock). Choreography: one
	// event per step (3, 4 and 2).
	if orch.messages != 12 || chor.messages != 9 {
		t.Errorf("messages: orchestration %d, choreography %d; want 12 and 9", orch.messages, chor.messages)
	}
	if orch.sagas != 3 || chor.sagas != 0 {
		t.Errorf("sagas to inspect: orchestration %d, choreography %d", orch.sagas, chor.sagas)
	}
	t.Logf("orchestration: %d messages, %d sagas with a timeline; choreography: %d messages, no saga",
		orch.messages, orch.sagas, chor.messages)
}

// TestOutageWithoutAnOrchestrator takes paymentd down for good while an
// order waits for its payment. With an orchestrator the deadlines pass,
// the attempts run out, the payment is voided (it may have been taken),
// and since that cannot complete either the saga fails and is
// dead-lettered: the order says failed and an alert pages someone. In a
// choreography nobody is waiting for paymentd: the order stays pending
// with its stock held, and the only trace is paymentd's consumer retrying
// in place (kafka_handler_retries_total).
func TestOutageWithoutAnOrchestrator(t *testing.T) {
	for _, mode := range []config.Mode{config.Orchestration, config.Choreography} {
		t.Run(string(mode), func(t *testing.T) {
			s := startIn(t, mode, map[string]int{"TEA": 3})
			s.payment.InjectFaults(participant.Faults{FailBefore: 1})
			o := s.place(t, "cust", order.Item{SKU: "TEA", Quantity: 2, UnitPriceMinor: 10_000})
			for deadline := time.Now().Add(10 * time.Second); s.stock(t, "TEA").Reserved != 2; time.Sleep(5 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the stock was never reserved")
				}
			}

			if mode == config.Orchestration {
				// The reserve's reply must have been applied first, or the
				// first jump would time out the reserve instead.
				for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
					sg, err := s.orders.SagaOf(context.Background(), order.Saga.Name, o.ID)
					if err != nil {
						t.Fatal(err)
					}
					if sg.Current == 1 {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("payment never went in flight")
					}
				}
				// Jump past each deadline instead of waiting for it: three
				// attempts at the authorization, then three at the void.
				for i := 0; i < 20; i++ {
					sg, err := s.orders.SagaOf(context.Background(), order.Saga.Name, o.ID)
					if err != nil {
						t.Fatal(err)
					}
					if sg.Terminal() {
						break
					}
					d, _ := sg.Deadline()
					s.skew.Store(int64(d.Sub(time.Now().UTC())) + int64(time.Millisecond))
					if _, err := s.orch.SweepTimeouts(context.Background()); err != nil {
						t.Fatal(err)
					}
				}
				// The payment's outcome is unknown and paymentd never answers
				// the void either, so the saga cannot finish safely on its own:
				// it fails, the order says so, and SagaDeadLettered pages
				// someone, who replays it once paymentd is back.
				st, sg := s.settled(t, o.ID)
				if st != order.StatusFailed || sg.State != saga.StateFailed || sg.Steps[1].Status != saga.StepCompensationFailed {
					t.Fatalf("order %s, saga %s, pay %+v", st, sg.State, sg.Steps[1])
				}
				if v := value(t, s.ordersMetrics, "saga_failed"); v != "1" {
					t.Fatalf("saga_failed = %q", v)
				}
				return
			}

			time.Sleep(time.Second)
			got, err := s.orders.GetOrder(context.Background(), o.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got.Status != order.StatusPending || s.stock(t, "TEA").Reserved != 2 {
				t.Fatalf("order %s, stock %+v: expected it stuck", got.Status, s.stock(t, "TEA"))
			}
			if v := value(t, s.paymentMetrics, `kafka_handler_retries_total{topic="order.events"}`); v == "" || v == "0" {
				t.Fatalf("paymentd's retries metric %q: the only signal should be there", v)
			}
		})
	}
}
