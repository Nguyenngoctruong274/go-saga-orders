package metrics

import (
	"context"
	"io"
	"testing"
)

// BenchmarkCounterInc is the cost on a hot path (a reply handled, a
// request served), from every core at once.
func BenchmarkCounterInc(b *testing.B) {
	c := NewRegistry(nil).Counter("x_total", "x", "type", "outcome")
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.Inc("inventory.reserve", "succeeded")
		}
	})
}

func BenchmarkHistogramObserve(b *testing.B) {
	h := NewRegistry(nil).Histogram("x_seconds", "x", DurationBuckets, "route")
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			h.Observe(0.042, "GET /v1/orders/{id}")
		}
	})
}

// BenchmarkScrape writes a registry the size of ordersd's.
func BenchmarkScrape(b *testing.B) {
	r := NewRegistry(nil)
	c := r.Counter("saga_replies_total", "x", "step", "kind", "outcome")
	h := r.Histogram("http_request_duration_seconds", "x", DurationBuckets, "route")
	for _, step := range []string{"reserve", "pay"} {
		for _, o := range []string{"succeeded", "failed", "retry"} {
			c.Inc(step, "action", o)
			c.Inc(step, "compensate", o)
		}
	}
	for _, route := range []string{"POST /v1/orders", "GET /v1/orders/{id}", "GET /v1/sagas", "GET /metrics"} {
		h.Observe(0.01, route)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := r.Write(context.Background(), io.Discard); err != nil {
			b.Fatal(err)
		}
	}
}
