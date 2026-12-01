// Package metrics exposes counters, gauges and histograms in the
// Prometheus text format (version 0.0.4). It is small on purpose: the
// three daemons need a handful of series, and writing the format is a
// few dozen lines, so they carry no client library and its dependency
// tree.
//
// Metric and label names are checked when a metric is registered, label
// values are escaped when written, and a registry refuses two metrics
// with one name, so a scrape is always well-formed.
package metrics

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	metricName = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)
	labelName  = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
)

// Registry holds the metrics of a process and serves them.
type Registry struct {
	mu      sync.Mutex
	metrics []writer
	names   map[string]bool
	logger  *slog.Logger
}

type writer interface {
	name() string
	write(ctx context.Context, w io.Writer) error
}

// NewRegistry returns an empty registry. logger reports gauges that fail
// to collect; nil discards.
func NewRegistry(logger *slog.Logger) *Registry {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Registry{names: map[string]bool{}, logger: logger}
}

func (r *Registry) add(m writer, labels []string) {
	if !metricName.MatchString(m.name()) {
		panic(fmt.Sprintf("metrics: invalid metric name %q", m.name()))
	}
	if len(labels) > maxLabels {
		panic(fmt.Sprintf("metrics: %s: at most %d labels", m.name(), maxLabels))
	}
	for _, l := range labels {
		if !labelName.MatchString(l) || strings.HasPrefix(l, "__") || l == "le" {
			panic(fmt.Sprintf("metrics: %s: invalid label name %q", m.name(), l))
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.names[m.name()] {
		panic(fmt.Sprintf("metrics: %s registered twice", m.name()))
	}
	r.names[m.name()] = true
	r.metrics = append(r.metrics, m)
}

// Names returns the names of the registered metrics, sorted.
func (r *Registry) Names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.names))
	for n := range r.names {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// ServeHTTP writes every metric. Gauges that read a database get the
// request's context, bounded to five seconds.
func (r *Registry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
	defer cancel()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_ = r.Write(ctx, w)
}

// Write writes every metric in the text format.
func (r *Registry) Write(ctx context.Context, w io.Writer) error {
	r.mu.Lock()
	ms := slices.Clone(r.metrics)
	r.mu.Unlock()
	sort.Slice(ms, func(i, j int) bool { return ms[i].name() < ms[j].name() })
	for _, m := range ms {
		if err := m.write(ctx, w); err != nil {
			if ctx.Err() != nil {
				return err
			}
			// One gauge failing to collect leaves it out of this scrape;
			// the others are still worth having.
			r.logger.WarnContext(ctx, "collecting a metric failed", slog.String("metric", m.name()), slog.Any("error", err))
		}
	}
	return nil
}

// series is the value of one label combination.
type series struct {
	values []string
	v      float64
	// histogram only
	counts []uint64
	sum    float64
	count  uint64
}

// maxLabels bounds the labels of one metric. The series are keyed by an
// array of that size, so finding one allocates nothing.
const maxLabels = 4

type seriesKey [maxLabels]string

type vec struct {
	nm, help string
	labels   []string
	mu       sync.Mutex
	series   map[seriesKey]*series
}

func newVec(name, help string, labels []string) *vec {
	return &vec{nm: name, help: help, labels: labels, series: map[seriesKey]*series{}}
}

// get returns the series for values, creating it. It panics on a wrong
// number of values: that is a bug at the call site, not a runtime input.
func (v *vec) get(values []string, buckets int) *series {
	if len(values) != len(v.labels) {
		panic(fmt.Sprintf("metrics: %s takes %d label values, got %d", v.nm, len(v.labels), len(values)))
	}
	var key seriesKey
	copy(key[:], values)
	s, ok := v.series[key]
	if !ok {
		s = &series{values: slices.Clone(values)}
		if buckets > 0 {
			s.counts = make([]uint64, buckets)
		}
		v.series[key] = s
	}
	return s
}

func (v *vec) sorted() []*series {
	out := make([]*series, 0, len(v.series))
	for _, s := range v.series {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return slices.Compare(out[i].values, out[j].values) < 0 })
	return out
}

func header(w io.Writer, name, help, typ string) error {
	_, err := fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, escapeHelp(help), name, typ)
	return err
}

// labelPairs renders {a="x",b="y"}, with extra pairs appended.
func labelPairs(names, values []string, extra ...string) string {
	if len(names) == 0 && len(extra) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, n := range names {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%s=\"%s\"", n, escapeValue(values[i]))
	}
	for i := 0; i+1 < len(extra); i += 2 {
		if b.Len() > 1 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%s=\"%s\"", extra[i], escapeValue(extra[i+1]))
	}
	b.WriteByte('}')
	return b.String()
}

var (
	valueEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)
	helpEscaper  = strings.NewReplacer(`\`, `\\`, "\n", `\n`)
)

func escapeValue(s string) string { return valueEscaper.Replace(s) }

func escapeHelp(s string) string { return helpEscaper.Replace(s) }

func formatFloat(f float64) string {
	switch {
	case math.IsInf(f, 1):
		return "+Inf"
	case math.IsInf(f, -1):
		return "-Inf"
	case math.IsNaN(f):
		return "NaN"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

// Counter counts events, by label values.
type Counter struct{ v *vec }

// Counter registers a counter. By convention its name ends in _total.
func (r *Registry) Counter(name, help string, labels ...string) *Counter {
	c := &Counter{v: newVec(name, help, labels)}
	r.add(c, labels)
	return c
}

// Inc adds one to the series of values.
func (c *Counter) Inc(values ...string) { c.Add(1, values...) }

// Add adds n, which must not be negative, to the series of values.
func (c *Counter) Add(n float64, values ...string) {
	if n < 0 || math.IsNaN(n) {
		panic(fmt.Sprintf("metrics: %s: counters only go up, got %v", c.v.nm, n))
	}
	c.v.mu.Lock()
	defer c.v.mu.Unlock()
	c.v.get(values, 0).v += n
}

// Value returns the current value of the series of values, for tests.
func (c *Counter) Value(values ...string) float64 {
	c.v.mu.Lock()
	defer c.v.mu.Unlock()
	return c.v.get(values, 0).v
}

func (c *Counter) name() string { return c.v.nm }

func (c *Counter) write(_ context.Context, w io.Writer) error {
	c.v.mu.Lock()
	defer c.v.mu.Unlock()
	if err := header(w, c.v.nm, c.v.help, "counter"); err != nil {
		return err
	}
	for _, s := range c.v.sorted() {
		if _, err := fmt.Fprintf(w, "%s%s %s\n", c.v.nm, labelPairs(c.v.labels, s.values), formatFloat(s.v)); err != nil {
			return err
		}
	}
	return nil
}

// GaugeFunc is a gauge read when scraped, from a database for example.
type GaugeFunc struct {
	nm, help string
	fn       func(context.Context) (float64, error)
}

// GaugeFunc registers a gauge whose value fn returns at each scrape.
func (r *Registry) GaugeFunc(name, help string, fn func(context.Context) (float64, error)) {
	r.add(&GaugeFunc{nm: name, help: help, fn: fn}, nil)
}

func (g *GaugeFunc) name() string { return g.nm }

func (g *GaugeFunc) write(ctx context.Context, w io.Writer) error {
	v, err := g.fn(ctx)
	if err != nil {
		return err
	}
	if err := header(w, g.nm, g.help, "gauge"); err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "%s %s\n", g.nm, formatFloat(v))
	return err
}

// Histogram counts observations into cumulative buckets, by label values.
type Histogram struct {
	v       *vec
	buckets []float64
}

// DurationBuckets suit latencies from a millisecond to a minute, in
// seconds.
var DurationBuckets = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60}

// Histogram registers a histogram with upper bounds buckets, which must
// be increasing; +Inf is implied.
func (r *Registry) Histogram(name, help string, buckets []float64, labels ...string) *Histogram {
	if len(buckets) == 0 || !slices.IsSorted(buckets) || slices.Contains(buckets, math.Inf(1)) {
		panic(fmt.Sprintf("metrics: %s: buckets must be increasing and finite", name))
	}
	for i := 1; i < len(buckets); i++ {
		if buckets[i] == buckets[i-1] {
			panic(fmt.Sprintf("metrics: %s: duplicate bucket %v", name, buckets[i]))
		}
	}
	h := &Histogram{v: newVec(name, help, labels), buckets: slices.Clone(buckets)}
	r.add(h, labels)
	return h
}

// Observe records v in the series of values.
func (h *Histogram) Observe(v float64, values ...string) {
	h.v.mu.Lock()
	defer h.v.mu.Unlock()
	s := h.v.get(values, len(h.buckets))
	if i, _ := slices.BinarySearch(h.buckets, v); i < len(h.buckets) {
		s.counts[i]++
	}
	s.sum += v
	s.count++
}

// Count returns how many observations the series of values has, for
// tests.
func (h *Histogram) Count(values ...string) uint64 {
	h.v.mu.Lock()
	defer h.v.mu.Unlock()
	return h.v.get(values, len(h.buckets)).count
}

func (h *Histogram) name() string { return h.v.nm }

func (h *Histogram) write(_ context.Context, w io.Writer) error {
	h.v.mu.Lock()
	defer h.v.mu.Unlock()
	if err := header(w, h.v.nm, h.v.help, "histogram"); err != nil {
		return err
	}
	for _, s := range h.v.sorted() {
		var cum uint64
		for i, b := range h.buckets {
			cum += s.counts[i]
			if _, err := fmt.Fprintf(w, "%s_bucket%s %d\n", h.v.nm, labelPairs(h.v.labels, s.values, "le", formatFloat(b)), cum); err != nil {
				return err
			}
		}
		lp := labelPairs(h.v.labels, s.values)
		if _, err := fmt.Fprintf(w, "%s_bucket%s %d\n%s_sum%s %s\n%s_count%s %d\n",
			h.v.nm, labelPairs(h.v.labels, s.values, "le", "+Inf"), s.count,
			h.v.nm, lp, formatFloat(s.sum), h.v.nm, lp, s.count); err != nil {
			return err
		}
	}
	return nil
}

// RegisterProcess adds the process gauges every daemon exports: when it
// started (for restart alerts) and how many goroutines it runs (for
// leaks).
func RegisterProcess(reg *Registry, started time.Time) {
	start := float64(started.UnixNano()) / 1e9
	reg.GaugeFunc("process_start_time_seconds", "Start time of the process since the Unix epoch, in seconds.",
		func(context.Context) (float64, error) { return start, nil })
	reg.GaugeFunc("go_goroutines", "Goroutines that currently exist.",
		func(context.Context) (float64, error) { return float64(runtime.NumGoroutine()), nil })
}
