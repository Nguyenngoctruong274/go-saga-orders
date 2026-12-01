package metrics

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func scrape(t *testing.T, r *Registry) string {
	t.Helper()
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("content type %q", ct)
	}
	return rec.Body.String()
}

func TestExposition(t *testing.T) {
	r := NewRegistry(nil)
	c := r.Counter("saga_finished_total", "Sagas finished, by state.", "state")
	c.Inc("completed")
	c.Add(2, "compensated")
	c.Inc("completed")
	plain := r.Counter("dead_letters_total", "Records dead-lettered.")
	plain.Inc()
	r.GaugeFunc("outbox_backlog", "Rows waiting.\nSecond line \\ here.", func(context.Context) (float64, error) { return 7, nil })
	r.GaugeFunc("broken", "Fails.", func(context.Context) (float64, error) { return 0, errors.New("db down") })
	h := r.Histogram("saga_duration_seconds", "Saga duration.", []float64{0.1, 1, 10}, "state")
	for _, v := range []float64{0.05, 0.1, 0.5, 3, 100} {
		h.Observe(v, "completed")
	}

	want := `# HELP dead_letters_total Records dead-lettered.
# TYPE dead_letters_total counter
dead_letters_total 1
# HELP outbox_backlog Rows waiting.\nSecond line \\ here.
# TYPE outbox_backlog gauge
outbox_backlog 7
# HELP saga_duration_seconds Saga duration.
# TYPE saga_duration_seconds histogram
saga_duration_seconds_bucket{state="completed",le="0.1"} 2
saga_duration_seconds_bucket{state="completed",le="1"} 3
saga_duration_seconds_bucket{state="completed",le="10"} 4
saga_duration_seconds_bucket{state="completed",le="+Inf"} 5
saga_duration_seconds_sum{state="completed"} 103.65
saga_duration_seconds_count{state="completed"} 5
# HELP saga_finished_total Sagas finished, by state.
# TYPE saga_finished_total counter
saga_finished_total{state="compensated"} 2
saga_finished_total{state="completed"} 2
`
	if got := scrape(t, r); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
	if c.Value("completed") != 2 || h.Count("completed") != 5 {
		t.Fatal("accessors disagree with the exposition")
	}
	if got := r.Names(); strings.Join(got, ",") != "broken,dead_letters_total,outbox_backlog,saga_duration_seconds,saga_finished_total" {
		t.Fatalf("names %v", got)
	}
}

func TestLabelValuesAreEscaped(t *testing.T) {
	r := NewRegistry(nil)
	c := r.Counter("x_total", "x", "reason")
	c.Inc("say \"no\"\nback\\slash")
	if got := scrape(t, r); !strings.Contains(got, `x_total{reason="say \"no\"\nback\\slash"} 1`) {
		t.Fatalf("got %s", got)
	}
}

func TestMisuseIsCaughtAtTheCallSite(t *testing.T) {
	for name, f := range map[string]func(r *Registry){
		"bad metric name":   func(r *Registry) { r.Counter("saga-total", "x") },
		"bad label name":    func(r *Registry) { r.Counter("x_total", "x", "step-name") },
		"reserved label":    func(r *Registry) { r.Histogram("h", "x", []float64{1}, "le") },
		"registered twice":  func(r *Registry) { r.Counter("x_total", "x"); r.Counter("x_total", "x") },
		"wrong label count": func(r *Registry) { r.Counter("x_total", "x", "a").Inc() },
		"negative add":      func(r *Registry) { r.Counter("x_total", "x").Add(-1) },
		"unsorted buckets":  func(r *Registry) { r.Histogram("h", "x", []float64{2, 1}) },
		"duplicate bucket":  func(r *Registry) { r.Histogram("h", "x", []float64{1, 1}) },
		"infinite bucket":   func(r *Registry) { r.Histogram("h", "x", []float64{1, math.Inf(1)}) },
		"too many labels":   func(r *Registry) { r.Counter("x_total", "x", "a", "b", "c", "d", "e") },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("no panic")
				}
			}()
			f(NewRegistry(nil))
		})
	}
}

func TestConcurrentUpdates(t *testing.T) {
	r := NewRegistry(nil)
	c := r.Counter("x_total", "x", "k")
	h := r.Histogram("h_seconds", "x", DurationBuckets, "k")
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 300 {
				c.Inc("a")
				h.Observe(float64(i)/10, "a")
				_ = scrape(t, r)
			}
		}()
	}
	wg.Wait()
	if c.Value("a") != 2400 || h.Count("a") != 2400 {
		t.Fatalf("counter %v, histogram %d", c.Value("a"), h.Count("a"))
	}
}
