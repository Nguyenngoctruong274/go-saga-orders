package e2e

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/httpapi"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/inventory"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/participant"
)

const adminToken = "e2e-admin-token-0123456789abcdef"

// client talks to ordersd's API as a client would.
type client struct {
	t   *testing.T
	url string
}

func (s *system) api(t *testing.T) *client {
	t.Helper()
	srv := httptest.NewServer(httpapi.NewHandler(quiet, httpapi.Options{Orders: s.orch, Sagas: s.orch, AdminToken: adminToken, Metrics: s.ordersMetrics}))
	t.Cleanup(srv.Close)
	return &client{t: t, url: srv.URL}
}

// answer is what call keeps of a response; the body is decoded and
// closed by then.
type answer struct {
	StatusCode int
	Header     http.Header
}

// call sends body (if any) and decodes the JSON answer into out.
func (c *client) call(method, path string, body any, headers map[string]string, out any) answer {
	c.t.Helper()
	var r *bytes.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			c.t.Fatal(err)
		}
		r = bytes.NewReader(b)
	} else {
		r = bytes.NewReader(nil)
	}
	req, err := http.NewRequestWithContext(c.t.Context(), method, c.url+path, r)
	if err != nil {
		c.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			c.t.Fatalf("%s %s: %d, decoding: %v", method, path, resp.StatusCode, err)
		}
	}
	return answer{StatusCode: resp.StatusCode, Header: resp.Header}
}

type apiOrder struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Saga   struct {
		ID       string `json:"id"`
		State    string `json:"state"`
		Reason   string `json:"reason"`
		Steps    []struct{ Name, Status string }
		Timeline []struct{ Kind, Step string }
	} `json:"saga"`
}

// settle polls GET /v1/orders/{id} until the order is no longer pending.
func (c *client) settle(id string) apiOrder {
	c.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		var o apiOrder
		if resp := c.call("GET", "/v1/orders/"+id, nil, nil, &o); resp.StatusCode != 200 {
			c.t.Fatalf("GET order: %d", resp.StatusCode)
		}
		if o.Status != "pending" {
			return o
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("order %s still pending: saga %s", id, o.Saga.State)
		}
	}
}

var teaOrder = map[string]any{
	"customer_id": "cust-http", "currency": "VND",
	"items": []map[string]any{{"sku": "TEA", "quantity": 2, "unit_price_minor": 45_000}},
}

func TestOrderOverHTTP(t *testing.T) {
	s := start(t, map[string]int{"TEA": 10})
	c := s.api(t)
	key := map[string]string{httpapi.IdempotencyKeyHeader: "checkout-1"}

	var placed apiOrder
	resp := c.call("POST", "/v1/orders", teaOrder, key, &placed)
	if resp.StatusCode != 201 || resp.Header.Get("Location") != "/v1/orders/"+placed.ID || placed.Status != "pending" {
		t.Fatalf("POST: %d %v %+v", resp.StatusCode, resp.Header, placed)
	}
	o := c.settle(placed.ID)
	if o.Status != "confirmed" || o.Saga.State != "completed" {
		t.Fatalf("order %+v", o)
	}
	kinds := map[string]int{}
	for _, e := range o.Saga.Timeline {
		kinds[e.Kind]++
	}
	if kinds["step_sent"] != 3 || kinds["step_succeeded"] != 3 || kinds["completed"] != 1 {
		t.Fatalf("timeline %v", kinds)
	}

	// The client retries the POST (its first answer was lost): same order,
	// nothing reserved twice.
	var again apiOrder
	resp = c.call("POST", "/v1/orders", teaOrder, key, &again)
	if resp.StatusCode != 200 || resp.Header.Get(httpapi.ReplayedHeader) != "true" || again.ID != placed.ID || again.Status != "confirmed" {
		t.Fatalf("retry: %d %+v", resp.StatusCode, again)
	}
	if l := s.stock(t, "TEA"); l.Reserved != 2 {
		t.Fatalf("stock %+v after a retried POST", l)
	}
	// The key with another order is refused.
	other := map[string]any{"customer_id": "cust-http", "currency": "VND",
		"items": []map[string]any{{"sku": "TEA", "quantity": 3, "unit_price_minor": 45_000}}}
	if resp := c.call("POST", "/v1/orders", other, key, nil); resp.StatusCode != 422 {
		t.Fatalf("reused key: %d", resp.StatusCode)
	}

	// Operators see it in the saga list.
	var page struct {
		Sagas []struct{ ID, State, OrderID string } `json:"sagas"`
	}
	auth := map[string]string{"Authorization": "Bearer " + adminToken}
	if resp := c.call("GET", "/v1/sagas?state=completed", nil, auth, &page); resp.StatusCode != 200 ||
		len(page.Sagas) != 1 || page.Sagas[0].ID != o.Saga.ID {
		t.Fatalf("sagas: %d %+v", resp.StatusCode, page)
	}
}

// TestAbortOverHTTP: paymentd is down while an order waits for payment;
// an operator aborts it through the API. The payment's outcome is
// unknown, so it is voided before the stock is released; when paymentd
// comes back the late authorization is undone by the void behind it.
func TestAbortOverHTTP(t *testing.T) {
	s := start(t, map[string]int{"TEA": 10})
	c := s.api(t)
	s.payment.InjectFaults(participant.Faults{FailBefore: 1})

	var placed apiOrder
	if resp := c.call("POST", "/v1/orders", teaOrder, nil, &placed); resp.StatusCode != 201 {
		t.Fatalf("POST: %d", resp.StatusCode)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		var o apiOrder
		c.call("GET", "/v1/orders/"+placed.ID, nil, nil, &o)
		if len(o.Saga.Steps) == 3 && o.Saga.Steps[1].Status == "running" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("payment never went in flight")
		}
	}

	auth := map[string]string{"Authorization": "Bearer " + adminToken}
	if resp := c.call("POST", "/v1/sagas/"+placed.Saga.ID+"/abort", map[string]string{"reason": "x"}, nil, nil); resp.StatusCode != 401 {
		t.Fatalf("abort without the token: %d", resp.StatusCode)
	}
	var aborted struct{ State string }
	if resp := c.call("POST", "/v1/sagas/"+placed.Saga.ID+"/abort", map[string]string{"reason": "support: customer cancelled"}, auth, &aborted); resp.StatusCode != 200 || aborted.State != "compensating" {
		t.Fatalf("abort: %d %+v", resp.StatusCode, aborted)
	}
	if resp := c.call("POST", "/v1/sagas/"+placed.Saga.ID+"/abort", map[string]string{"reason": "twice"}, auth, nil); resp.StatusCode != 409 {
		t.Fatalf("second abort: %d", resp.StatusCode)
	}

	s.payment.InjectFaults(participant.Faults{})
	o := c.settle(placed.ID)
	if o.Status != "rejected" || o.Saga.Reason != "aborted: support: customer cancelled" {
		t.Fatalf("order %+v", o)
	}
	if a, ok := s.authorization(t, placed.ID); !ok || a.Status != "voided" {
		t.Fatalf("authorization %+v %v", a, ok)
	}
	if l := s.stock(t, "TEA"); l != (inventory.Level{OnHand: 10}) {
		t.Fatalf("stock %+v", l)
	}
	// Replaying a saga that did not fail is refused.
	if resp := c.call("POST", "/v1/sagas/"+placed.Saga.ID+"/replay", map[string]string{"note": "x"}, auth, nil); resp.StatusCode != 409 {
		t.Fatalf("replay: %d", resp.StatusCode)
	}
}
