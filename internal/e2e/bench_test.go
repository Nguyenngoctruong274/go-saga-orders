package e2e

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/config"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
)

// BenchmarkOrdersEndToEnd places b.N orders from 8 concurrent clients and
// waits until every one is confirmed: ordersd, inventoryd and paymentd
// wired as in production on PostgreSQL, over an in-memory Kafka. It
// reports orders per second and the messages each order took, in both
// modes. The numbers measure this code on one machine, not Kafka.
func BenchmarkOrdersEndToEnd(b *testing.B) {
	for _, mode := range []config.Mode{config.Orchestration, config.Choreography} {
		b.Run(string(mode), func(b *testing.B) {
			s := startIn(b, mode, map[string]int{"TEA": 1 << 30})
			const clients = 8
			b.ResetTimer()
			s.throughput(b, clients)
		})
	}
}

// BenchmarkOrderLatency places one order at a time and waits for it to be
// confirmed: ns/op is the time from POST to confirmed, through every hop.
func BenchmarkOrderLatency(b *testing.B) {
	for _, mode := range []config.Mode{config.Orchestration, config.Choreography} {
		b.Run(string(mode), func(b *testing.B) {
			s := startIn(b, mode, map[string]int{"TEA": 1 << 30})
			b.ResetTimer()
			for i := range b.N {
				o := s.place(b, fmt.Sprintf("cust-%d", i), order.Item{SKU: "TEA", Quantity: 1, UnitPriceMinor: 1000})
				for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
					got, err := s.orders.GetOrder(context.Background(), o.ID)
					if err != nil {
						b.Fatal(err)
					}
					if got.Status == order.StatusConfirmed {
						break
					}
					if time.Now().After(deadline) {
						b.Fatalf("order %s is %s", o.ID, got.Status)
					}
				}
			}
		})
	}
}

// throughput places b.N orders from clients concurrent clients and waits
// until all are confirmed; it reports orders per second and messages per
// order.
func (s *system) throughput(b *testing.B, clients int) {
	start := time.Now()
	var wg sync.WaitGroup
	for c := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := c; i < b.N; i += clients {
				s.place(b, fmt.Sprintf("cust-%d", i), order.Item{SKU: "TEA", Quantity: 1, UnitPriceMinor: 1000})
			}
		}()
	}
	wg.Wait()
	for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(5 * time.Millisecond) {
		var settled int
		if err := s.ordersDB.QueryRowContext(context.Background(),
			`SELECT count(*) FROM orders WHERE status = 'confirmed'`).Scan(&settled); err != nil {
			b.Fatal(err)
		}
		if settled == b.N {
			break
		}
		if time.Now().After(deadline) {
			b.Fatalf("%d of %d orders confirmed", settled, b.N)
		}
	}
	elapsed := time.Since(start)
	b.StopTimer()
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "orders/s")
	msgs := 0
	for _, n := range s.records(b, 200*time.Millisecond, message.TopicInventoryCommands, message.TopicPaymentCommands,
		message.TopicSagaReplies, message.TopicOrderEvents) {
		msgs += n
	}
	b.ReportMetric(float64(msgs)/float64(b.N), "msgs/order")
}
