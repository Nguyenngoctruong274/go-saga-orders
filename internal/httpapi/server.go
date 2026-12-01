// Package httpapi exposes a daemon over HTTP: the probes for the platform
// and, in ordersd, the order and saga API under /v1.
package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/metrics"
)

// RequestIDHeader carries the request id in and out of the service.
const RequestIDHeader = "X-Request-Id"

// Options configures the handler. Zero values are valid.
type Options struct {
	// Ready reports whether the service can take traffic (dependencies up,
	// not draining). nil means always ready.
	Ready func(context.Context) error
	// Orders serves the /v1 API; nil serves only the probes (the
	// participants).
	Orders Orders
	// Sagas serves the operators' /v1/sagas routes, guarded by AdminToken,
	// sent as a bearer token; without either the routes are left out.
	Sagas      Sagas
	AdminToken string
	// Metrics, when set, is served on GET /metrics, and requests are
	// counted in it by route and status.
	Metrics *metrics.Registry
}

type api struct {
	logger *slog.Logger
	ready  func(context.Context) error
	orders Orders
	sagas  Sagas

	requests *metrics.Counter
	latency  *metrics.Histogram
}

// NewHandler returns the root handler of a daemon.
func NewHandler(logger *slog.Logger, opts Options) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	a := &api{logger: logger, ready: opts.Ready}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", a.healthz)
	mux.HandleFunc("GET /readyz", a.readyz)
	if opts.Orders != nil {
		a.routes(mux, opts.Orders, opts.Sagas, opts.AdminToken)
	}
	if opts.Metrics != nil {
		a.requests = opts.Metrics.Counter("http_requests_total", "HTTP requests, by route pattern and status code.", "route", "code")
		a.latency = opts.Metrics.Histogram("http_request_duration_seconds", "HTTP request latency, by route pattern.",
			metrics.DurationBuckets, "route")
		mux.Handle("GET /metrics", opts.Metrics)
	}
	return a.withRequestID(a.logRequests(mux))
}

// healthz answers as long as the process is serving: it is a liveness probe
// and must not depend on PostgreSQL or Kafka, or a dependency blip would
// restart every pod.
func (a *api) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// readyz fails while a dependency is unreachable or the process is
// draining, so the load balancer stops sending traffic without the pod
// being restarted.
func (a *api) readyz(w http.ResponseWriter, r *http.Request) {
	if a.ready != nil {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := a.ready(ctx); err != nil {
			a.logger.WarnContext(ctx, "not ready", slog.Any("error", err))
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

type ctxKey struct{}

// RequestID returns the id assigned to the request, or "".
func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(ctxKey{}).(string)
	return id
}

// withRequestID keeps a caller's request id when it is a plausible one and
// mints a fresh id otherwise, so every log line and reply can be matched.
func (a *api) withRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(RequestIDHeader)
		if id == "" || len(id) > 128 {
			id = newRequestID()
		}
		w.Header().Set(RequestIDHeader, id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, id)))
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (a *api) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		if a.requests != nil {
			// The mux records the pattern it matched on r; the label is the
			// pattern, never the raw path, so ids do not explode the series.
			route := r.Pattern
			if route == "" {
				route = "unmatched"
			}
			a.requests.Inc(route, strconv.Itoa(rec.status))
			a.latency.Observe(time.Since(start).Seconds(), route)
		}
		a.logger.DebugContext(r.Context(), "request",
			slog.String("request_id", RequestID(r.Context())),
			slog.String("method", r.Method), slog.String("path", r.URL.Path),
			slog.Int("status", rec.status), slog.Duration("duration", time.Since(start)))
	})
}

func newRequestID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
