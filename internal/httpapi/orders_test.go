package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/metrics"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/orchestrator"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

const token = "0123456789abcdef0123456789abcdef"

var t0 = time.Date(2026, 11, 20, 9, 0, 0, 0, time.UTC)

// fakeOrders records what the API asked for and answers what it is told.
type fakeOrders struct {
	spec   order.Spec
	placed orchestrator.Placed
	filter postgres.SagaFilter
	page   []postgres.SagaSummary
	next   postgres.SagaCursor
	called string
	text   string
	err    error
}

func testSaga() *saga.Saga {
	return &saga.Saga{
		ID: "saga-1", Subject: "order-1", Definition: order.Saga, State: saga.StateRunning, Version: 2, Current: 1,
		CreatedAt: t0, UpdatedAt: t0.Add(time.Second),
		Steps: []saga.Step{
			{Name: "reserve", Status: saga.StepSucceeded, Attempt: 1},
			{Name: "pay", Status: saga.StepRunning, Attempt: 1, Deadline: t0.Add(11 * time.Second)},
			{Name: "confirm", Status: saga.StepPending},
		},
		Timeline: []saga.Event{
			{At: t0, Kind: saga.EventStarted},
			{At: t0, Kind: saga.EventStepSent, Step: "reserve", Attempt: 1},
		},
	}
}

func testOrder() order.Order {
	return order.Order{ID: "order-1", CustomerID: "cust-1", Items: []order.Item{{SKU: "TEA-1", Quantity: 2, UnitPriceMinor: 45_000}},
		AmountMinor: 90_000, Currency: "VND", Status: order.StatusPending, CreatedAt: t0, UpdatedAt: t0}
}

func (f *fakeOrders) PlaceOrder(_ context.Context, spec order.Spec) (orchestrator.Placed, error) {
	f.called, f.spec = "place", spec
	return f.placed, f.err
}

func (f *fakeOrders) Order(_ context.Context, id string) (order.Order, *saga.Saga, error) {
	f.called, f.text = "order", id
	return testOrder(), testSaga(), f.err
}

func (f *fakeOrders) Saga(_ context.Context, id string) (*saga.Saga, error) {
	f.called, f.text = "saga", id
	return testSaga(), f.err
}

func (f *fakeOrders) Sagas(_ context.Context, filter postgres.SagaFilter) ([]postgres.SagaSummary, postgres.SagaCursor, error) {
	f.called, f.filter = "sagas", filter
	return f.page, f.next, f.err
}

func (f *fakeOrders) Abort(_ context.Context, id, reason string) (*saga.Saga, error) {
	f.called, f.text = "abort "+id, reason
	return testSaga(), f.err
}

func (f *fakeOrders) Replay(_ context.Context, id, note string) (*saga.Saga, error) {
	f.called, f.text = "replay "+id, note
	return testSaga(), f.err
}

func serve(t *testing.T, f *fakeOrders, adminToken string, logs io.Writer) http.Handler {
	t.Helper()
	if logs == nil {
		logs = io.Discard
	}
	return NewHandler(slog.New(slog.NewJSONHandler(logs, nil)), Options{Orders: f, Sagas: f, AdminToken: adminToken})
}

func do(t *testing.T, h http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var e errorJSON
	if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
		t.Fatalf("error body %q: %v", rec.Body, err)
	}
	return e.Error.Code
}

const orderBody = `{"customer_id":"cust-1","currency":"VND","items":[{"sku":"TEA-1","quantity":2,"unit_price_minor":45000}]}`

func TestPlaceOrder(t *testing.T) {
	f := &fakeOrders{placed: orchestrator.Placed{Order: testOrder(), Saga: testSaga()}}
	h := serve(t, f, "", nil)
	rec := do(t, h, http.MethodPost, "/v1/orders", orderBody, map[string]string{IdempotencyKeyHeader: "checkout-1"})
	if rec.Code != http.StatusCreated || rec.Header().Get("Location") != "/v1/orders/order-1" || rec.Header().Get(ReplayedHeader) != "" {
		t.Fatalf("status %d, headers %v, body %s", rec.Code, rec.Header(), rec.Body)
	}
	want := order.Spec{CustomerID: "cust-1", Currency: "VND", IdempotencyKey: "checkout-1",
		Items: []order.Item{{SKU: "TEA-1", Quantity: 2, UnitPriceMinor: 45_000}}}
	if fmt.Sprint(f.spec) != fmt.Sprint(want) {
		t.Fatalf("spec %+v, want %+v", f.spec, want)
	}
	var got orderJSON
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.ID != "order-1" || got.AmountMinor != 90_000 || got.Status != "pending" || got.Saga == nil ||
		got.Saga.Steps[1].Deadline == nil || got.Saga.Steps[0].Deadline != nil || len(got.Saga.Timeline) != 2 {
		t.Fatalf("body %+v", got)
	}

	// A retry with the same key: 200 and the earlier order.
	f.placed.Existing = true
	rec = do(t, h, http.MethodPost, "/v1/orders", orderBody, map[string]string{IdempotencyKeyHeader: "checkout-1"})
	if rec.Code != http.StatusOK || rec.Header().Get(ReplayedHeader) != "true" {
		t.Fatalf("retry: status %d, headers %v", rec.Code, rec.Header())
	}
}

func TestPlaceOrderErrors(t *testing.T) {
	tests := []struct {
		name   string
		body   string
		ctype  string
		err    error
		status int
		code   string
	}{
		{"malformed", `{"customer_id":`, "", nil, 400, "bad_request"},
		{"unknown field", `{"customer":"x"}`, "", nil, 400, "bad_request"},
		{"two objects", orderBody + orderBody, "", nil, 400, "bad_request"},
		{"wrong type", `{"items":[{"quantity":"two"}]}`, "", nil, 400, "bad_request"},
		{"not json", orderBody, "text/plain", nil, 415, "unsupported_media_type"},
		{"too large", `{"customer_id":"` + strings.Repeat("x", maxBody) + `"}`, "", nil, 413, "too_large"},
		{"invalid order", orderBody, "", fmt.Errorf("%w: currency", order.ErrInvalid), 422, "invalid_order"},
		{"key reused", orderBody, "", orchestrator.ErrKeyReused, 422, "idempotency_key_reused"},
		{"database down", orderBody, "", errors.New("dial tcp: connection refused"), 500, "internal"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeOrders{err: tc.err}
			var logs strings.Builder
			h := serve(t, f, "", &logs)
			headers := map[string]string{RequestIDHeader: "req-42"}
			if tc.ctype != "" {
				headers["Content-Type"] = tc.ctype
			}
			rec := do(t, h, http.MethodPost, "/v1/orders", tc.body, headers)
			if rec.Code != tc.status || errorCode(t, rec) != tc.code {
				t.Fatalf("status %d code %q, want %d %q; body %s", rec.Code, errorCode(t, rec), tc.status, tc.code, rec.Body)
			}
			if tc.status >= 400 && tc.status < 500 && tc.err == nil && f.called != "" {
				t.Fatal("a bad request reached the orchestrator")
			}
			if tc.status == 500 {
				// Internal errors are logged with the request id, not shown.
				if strings.Contains(rec.Body.String(), "dial tcp") || !strings.Contains(logs.String(), "req-42") {
					t.Fatalf("body %s, logs %s", rec.Body, logs.String())
				}
			}
		})
	}
}

func TestGetOrder(t *testing.T) {
	f := &fakeOrders{}
	h := serve(t, f, "", nil)
	rec := do(t, h, http.MethodGet, "/v1/orders/order-1", "", nil)
	if rec.Code != 200 || f.text != "order-1" || !strings.Contains(rec.Body.String(), `"kind":"step_sent"`) {
		t.Fatalf("status %d, asked %q, body %s", rec.Code, f.text, rec.Body)
	}
	f.err = fmt.Errorf("order x: %w", postgres.ErrNotFound)
	if rec := do(t, h, http.MethodGet, "/v1/orders/x", "", nil); rec.Code != 404 || errorCode(t, rec) != "not_found" {
		t.Fatalf("unknown order: %d %s", rec.Code, rec.Body)
	}
}

func TestAdminRoutesNeedTheToken(t *testing.T) {
	routes := []struct{ method, path, body string }{
		{"GET", "/v1/sagas", ""},
		{"GET", "/v1/sagas/saga-1", ""},
		{"POST", "/v1/sagas/saga-1/abort", `{"reason":"x"}`},
		{"POST", "/v1/sagas/saga-1/replay", `{"note":"x"}`},
	}
	// Without a configured token the routes do not exist.
	off := serve(t, &fakeOrders{}, "", nil)
	on := serve(t, &fakeOrders{}, token, nil)
	for _, r := range routes {
		if rec := do(t, off, r.method, r.path, r.body, map[string]string{"Authorization": "Bearer " + token}); rec.Code != 404 {
			t.Errorf("%s %s without an admin token configured: %d", r.method, r.path, rec.Code)
		}
		for _, auth := range []string{"", token, "Bearer", "Bearer " + token[:31], "Bearer " + token + "x", "Basic " + token} {
			rec := do(t, on, r.method, r.path, r.body, map[string]string{"Authorization": auth})
			if rec.Code != 401 || rec.Header().Get("WWW-Authenticate") == "" {
				t.Errorf("%s %s with %q: %d", r.method, r.path, auth, rec.Code)
			}
		}
		if rec := do(t, on, r.method, r.path, r.body, map[string]string{"Authorization": "Bearer " + token}); rec.Code != 200 {
			t.Errorf("%s %s with the token: %d %s", r.method, r.path, rec.Code, rec.Body)
		}
	}
}

func TestListSagas(t *testing.T) {
	f := &fakeOrders{
		page: []postgres.SagaSummary{{ID: "saga-2", OrderID: "order-2", State: saga.StateFailed, Reason: "r", CreatedAt: t0}},
		next: postgres.SagaCursor{CreatedAt: t0.Add(123456 * time.Microsecond), ID: "saga-2"},
	}
	h := serve(t, f, token, nil)
	auth := map[string]string{"Authorization": "Bearer " + token}
	rec := do(t, h, "GET", "/v1/sagas?state=failed&limit=1", "", auth)
	var page sagaPageJSON
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil || rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if f.filter.State != saga.StateFailed || f.filter.Limit != 1 || len(page.Sagas) != 1 || page.Sagas[0].State != "failed" || page.NextCursor == "" {
		t.Fatalf("filter %+v, page %+v", f.filter, page)
	}
	// The cursor comes back as the same position.
	f.next = postgres.SagaCursor{}
	rec = do(t, h, "GET", "/v1/sagas?cursor="+page.NextCursor, "", auth)
	if rec.Code != 200 || f.filter.After.ID != "saga-2" || !f.filter.After.CreatedAt.Equal(t0.Add(123456*time.Microsecond)) || f.filter.Limit != defaultPageSize {
		t.Fatalf("%d, filter %+v", rec.Code, f.filter)
	}
	if strings.Contains(rec.Body.String(), "next_cursor") {
		t.Fatalf("last page has a cursor: %s", rec.Body)
	}
	for _, q := range []string{"limit=0", "limit=501", "limit=x", "state=bogus", "cursor=!!", "cursor=bm9waXBl"} {
		f.called = ""
		if rec := do(t, h, "GET", "/v1/sagas?"+q, "", auth); rec.Code != 400 || f.called != "" {
			t.Errorf("%s: %d, called %q", q, rec.Code, f.called)
		}
	}
}

func TestAbortAndReplay(t *testing.T) {
	auth := map[string]string{"Authorization": "Bearer " + token}
	tests := []struct {
		name, path, body string
		err              error
		status           int
		call, text       string
	}{
		{"abort", "/v1/sagas/s1/abort", `{"reason":"support: cancelled by phone"}`, nil, 200, "abort s1", "support: cancelled by phone"},
		{"abort finished", "/v1/sagas/s1/abort", `{"reason":"x"}`, orchestrator.ErrNotAbortable, 409, "abort s1", "x"},
		{"abort without a reason", "/v1/sagas/s1/abort", `{"reason":"  "}`, nil, 422, "", ""},
		{"abort with a long reason", "/v1/sagas/s1/abort", `{"reason":"` + strings.Repeat("x", maxReasonLength+1) + `"}`, nil, 422, "", ""},
		{"replay", "/v1/sagas/s1/replay", `{"note":"ops: db fixed"}`, nil, 200, "replay s1", "ops: db fixed"},
		{"replay not failed", "/v1/sagas/s1/replay", `{"note":"x"}`, orchestrator.ErrNotFailed, 409, "replay s1", "x"},
		{"replay unknown", "/v1/sagas/nope/replay", `{"note":"x"}`, postgres.ErrNotFound, 404, "replay nope", "x"},
		{"replay with the wrong field", "/v1/sagas/s1/replay", `{"reason":"x"}`, nil, 400, "", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeOrders{err: tc.err}
			rec := do(t, serve(t, f, token, nil), "POST", tc.path, tc.body, auth)
			if rec.Code != tc.status || f.called != tc.call || f.text != tc.text {
				t.Fatalf("status %d called %q with %q; want %d %q %q; body %s", rec.Code, f.called, f.text, tc.status, tc.call, tc.text, rec.Body)
			}
			if tc.status == 200 && !strings.Contains(rec.Body.String(), `"id":"saga-1"`) {
				t.Fatalf("body %s", rec.Body)
			}
		})
	}
}

func TestProbesOnlyWithoutOrders(t *testing.T) {
	h := newTestHandler(t, nil)
	if rec := do(t, h, "POST", "/v1/orders", orderBody, nil); rec.Code != 404 {
		t.Fatalf("a participant serves /v1/orders: %d", rec.Code)
	}
}

func TestMetricsEndpointAndRequestCounts(t *testing.T) {
	reg := metrics.NewRegistry(nil)
	h := NewHandler(slog.New(slog.DiscardHandler), Options{Orders: &fakeOrders{err: postgres.ErrNotFound}, Metrics: reg})
	do(t, h, "GET", "/v1/orders/a", "", nil)
	do(t, h, "GET", "/v1/orders/b", "", nil)
	do(t, h, "GET", "/nope", "", nil)
	rec := do(t, h, "GET", "/metrics", "", nil)
	body := rec.Body.String()
	for _, want := range []string{
		`http_requests_total{route="GET /v1/orders/{id}",code="404"} 2`,
		`http_requests_total{route="unmatched",code="404"} 1`,
		`http_request_duration_seconds_count{route="GET /v1/orders/{id}"} 2`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics lack %s:\n%s", want, body)
		}
	}
	if strings.Contains(body, "/v1/orders/a") {
		t.Fatal("a raw path became a label value")
	}
}

// onlyOrders is the choreography side: orders, no sagas.
type onlyOrders struct{ fakeOrders }

func TestNoSagaRoutesWithoutSagas(t *testing.T) {
	h := NewHandler(slog.New(slog.DiscardHandler), Options{Orders: &onlyOrders{}, AdminToken: token})
	if rec := do(t, h, "GET", "/v1/sagas", "", map[string]string{"Authorization": "Bearer " + token}); rec.Code != 404 {
		t.Fatalf("saga routes without sagas: %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/orders/order-1", "", nil); rec.Code != 200 {
		t.Fatalf("orders: %d", rec.Code)
	}
}
