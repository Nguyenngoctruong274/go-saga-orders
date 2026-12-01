package httpapi

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/orchestrator"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// Orders is what the public /v1 API needs from ordersd. Both modes
// implement it: *orchestrator.Orchestrator, which returns each order with
// its saga, and *choreography.Orders, which has no saga to return.
type Orders interface {
	PlaceOrder(ctx context.Context, spec order.Spec) (orchestrator.Placed, error)
	Order(ctx context.Context, id string) (order.Order, *saga.Saga, error)
}

// Sagas is what the operators' routes need; only the orchestrator has
// sagas to show and act on.
type Sagas interface {
	Saga(ctx context.Context, id string) (*saga.Saga, error)
	Sagas(ctx context.Context, f postgres.SagaFilter) ([]postgres.SagaSummary, postgres.SagaCursor, error)
	Abort(ctx context.Context, sagaID, reason string) (*saga.Saga, error)
	Replay(ctx context.Context, sagaID, note string) (*saga.Saga, error)
}

// Header names of the order API.
const (
	// IdempotencyKeyHeader makes POST /v1/orders safe to retry.
	IdempotencyKeyHeader = "Idempotency-Key"
	// ReplayedHeader is "true" on a response that returns an order placed
	// by an earlier request with the same idempotency key.
	ReplayedHeader = "Idempotent-Replayed"
)

const (
	maxBody          = 1 << 20
	defaultPageSize  = 50
	maxPageSize      = 500
	maxReasonLength  = 500
	adminTokenPrefix = "Bearer "
)

// routes registers the /v1 API. The saga routes are for operators and
// exist only with sagas to show and an admin token configured.
func (a *api) routes(mux *http.ServeMux, orders Orders, sagas Sagas, adminToken string) {
	a.orders, a.sagas = orders, sagas
	mux.HandleFunc("POST /v1/orders", a.placeOrder)
	mux.HandleFunc("GET /v1/orders/{id}", a.getOrder)
	if sagas == nil || adminToken == "" {
		return
	}
	digest := sha256.Sum256([]byte(adminToken))
	admin := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			// Comparing digests keeps the comparison constant-time whatever
			// the length of what was sent.
			got, ok := strings.CutPrefix(r.Header.Get("Authorization"), adminTokenPrefix)
			sum := sha256.Sum256([]byte(got))
			if !ok || subtle.ConstantTimeCompare(sum[:], digest[:]) != 1 {
				w.Header().Set("WWW-Authenticate", `Bearer realm="ordersd-admin"`)
				writeError(w, http.StatusUnauthorized, "unauthorized", "a valid admin bearer token is required")
				return
			}
			h(w, r)
		}
	}
	mux.HandleFunc("GET /v1/sagas", admin(a.listSagas))
	mux.HandleFunc("GET /v1/sagas/{id}", admin(a.getSaga))
	mux.HandleFunc("POST /v1/sagas/{id}/abort", admin(a.abortSaga))
	mux.HandleFunc("POST /v1/sagas/{id}/replay", admin(a.replaySaga))
}

// Wire types. Money is an integer of minor units, times are RFC 3339 in
// UTC.

type itemJSON struct {
	SKU            string `json:"sku"`
	Quantity       int    `json:"quantity"`
	UnitPriceMinor int64  `json:"unit_price_minor"`
}

type placeOrderRequest struct {
	CustomerID string     `json:"customer_id"`
	Currency   string     `json:"currency"`
	Items      []itemJSON `json:"items"`
}

type orderJSON struct {
	ID          string     `json:"id"`
	CustomerID  string     `json:"customer_id"`
	Status      string     `json:"status"`
	AmountMinor int64      `json:"amount_minor"`
	Currency    string     `json:"currency"`
	Items       []itemJSON `json:"items"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	Saga        *sagaJSON  `json:"saga,omitempty"`
}

type stepJSON struct {
	Name     string     `json:"name"`
	Status   string     `json:"status"`
	Attempt  int        `json:"attempt"`
	Deadline *time.Time `json:"deadline,omitempty"`
	Reason   string     `json:"reason,omitempty"`
}

type eventJSON struct {
	At      time.Time `json:"at"`
	Kind    string    `json:"kind"`
	Step    string    `json:"step,omitempty"`
	Attempt int       `json:"attempt,omitempty"`
	Reason  string    `json:"reason,omitempty"`
}

type sagaJSON struct {
	ID         string      `json:"id"`
	Definition string      `json:"definition"`
	OrderID    string      `json:"order_id"`
	State      string      `json:"state"`
	Reason     string      `json:"reason,omitempty"`
	Version    int         `json:"version"`
	CreatedAt  time.Time   `json:"created_at"`
	UpdatedAt  time.Time   `json:"updated_at"`
	Steps      []stepJSON  `json:"steps"`
	Timeline   []eventJSON `json:"timeline"`
}

type sagaSummaryJSON struct {
	ID         string    `json:"id"`
	Definition string    `json:"definition"`
	OrderID    string    `json:"order_id"`
	State      string    `json:"state"`
	Step       string    `json:"step,omitempty"`
	Reason     string    `json:"reason,omitempty"`
	Version    int       `json:"version"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type sagaPageJSON struct {
	Sagas      []sagaSummaryJSON `json:"sagas"`
	NextCursor string            `json:"next_cursor,omitempty"`
}

func toOrderJSON(o order.Order, sg *saga.Saga) orderJSON {
	items := make([]itemJSON, len(o.Items))
	for i, it := range o.Items {
		items[i] = itemJSON(it)
	}
	out := orderJSON{
		ID: o.ID, CustomerID: o.CustomerID, Status: string(o.Status), AmountMinor: o.AmountMinor,
		Currency: o.Currency, Items: items, CreatedAt: o.CreatedAt.UTC(), UpdatedAt: o.UpdatedAt.UTC(),
	}
	if sg != nil {
		s := toSagaJSON(sg)
		out.Saga = &s
	}
	return out
}

func toSagaJSON(sg *saga.Saga) sagaJSON {
	out := sagaJSON{
		ID: sg.ID, Definition: sg.Definition.Name, OrderID: sg.Subject, State: string(sg.State),
		Reason: sg.Reason, Version: sg.Version, CreatedAt: sg.CreatedAt.UTC(), UpdatedAt: sg.UpdatedAt.UTC(),
		Steps: make([]stepJSON, len(sg.Steps)), Timeline: make([]eventJSON, len(sg.Timeline)),
	}
	for i, st := range sg.Steps {
		out.Steps[i] = stepJSON{Name: st.Name, Status: string(st.Status), Attempt: st.Attempt, Reason: st.Reason}
		if !st.Deadline.IsZero() {
			d := st.Deadline.UTC()
			out.Steps[i].Deadline = &d
		}
	}
	for i, e := range sg.Timeline {
		out.Timeline[i] = eventJSON{At: e.At.UTC(), Kind: string(e.Kind), Step: e.Step, Attempt: e.Attempt, Reason: e.Reason}
	}
	return out
}

func (a *api) placeOrder(w http.ResponseWriter, r *http.Request) {
	var req placeOrderRequest
	if !a.decode(w, r, &req) {
		return
	}
	spec := order.Spec{
		CustomerID: req.CustomerID, Currency: req.Currency,
		IdempotencyKey: r.Header.Get(IdempotencyKeyHeader),
	}
	for _, it := range req.Items {
		spec.Items = append(spec.Items, order.Item(it))
	}
	p, err := a.orders.PlaceOrder(r.Context(), spec)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.Header().Set("Location", "/v1/orders/"+p.Order.ID)
	status := http.StatusCreated
	if p.Existing {
		w.Header().Set(ReplayedHeader, "true")
		status = http.StatusOK
	}
	writeJSON(w, status, toOrderJSON(p.Order, p.Saga))
}

func (a *api) getOrder(w http.ResponseWriter, r *http.Request) {
	o, sg, err := a.orders.Order(r.Context(), r.PathValue("id"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toOrderJSON(o, sg))
}

func (a *api) getSaga(w http.ResponseWriter, r *http.Request) {
	sg, err := a.sagas.Saga(r.Context(), r.PathValue("id"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toSagaJSON(sg))
}

func (a *api) listSagas(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := postgres.SagaFilter{State: saga.State(q.Get("state")), Limit: defaultPageSize}
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > maxPageSize {
			writeError(w, http.StatusBadRequest, "bad_request", fmt.Sprintf("limit must be an integer from 1 to %d", maxPageSize))
			return
		}
		f.Limit = n
	}
	if f.State != "" && !validState(f.State) {
		writeError(w, http.StatusBadRequest, "bad_request", "unknown state "+strconv.Quote(string(f.State)))
		return
	}
	if raw := q.Get("cursor"); raw != "" {
		c, err := decodeCursor(raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", "invalid cursor")
			return
		}
		f.After = c
	}
	page, next, err := a.sagas.Sagas(r.Context(), f)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	out := sagaPageJSON{Sagas: make([]sagaSummaryJSON, len(page))}
	for i, sm := range page {
		out.Sagas[i] = sagaSummaryJSON{
			ID: sm.ID, Definition: sm.Definition, OrderID: sm.OrderID, State: string(sm.State), Step: sm.Step,
			Reason: sm.Reason, Version: sm.Version, CreatedAt: sm.CreatedAt.UTC(), UpdatedAt: sm.UpdatedAt.UTC(),
		}
	}
	if next != (postgres.SagaCursor{}) {
		out.NextCursor = encodeCursor(next)
	}
	writeJSON(w, http.StatusOK, out)
}

func validState(s saga.State) bool {
	switch s {
	case saga.StatePending, saga.StateRunning, saga.StateCompensating,
		saga.StateCompleted, saga.StateCompensated, saga.StateFailed:
		return true
	}
	return false
}

// A cursor is opaque to clients: base64url of the last saga's creation
// time and id.
func encodeCursor(c postgres.SagaCursor) string {
	return base64.RawURLEncoding.EncodeToString([]byte(c.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + c.ID))
}

func decodeCursor(raw string) (postgres.SagaCursor, error) {
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return postgres.SagaCursor{}, err
	}
	at, id, ok := strings.Cut(string(b), "|")
	if !ok || id == "" {
		return postgres.SagaCursor{}, errors.New("cursor: malformed")
	}
	t, err := time.Parse(time.RFC3339Nano, at)
	if err != nil {
		return postgres.SagaCursor{}, err
	}
	return postgres.SagaCursor{CreatedAt: t, ID: id}, nil
}

type reasonRequest struct {
	Reason string `json:"reason"`
}

type noteRequest struct {
	Note string `json:"note"`
}

func (a *api) abortSaga(w http.ResponseWriter, r *http.Request) {
	var req reasonRequest
	if !a.decode(w, r, &req) || !textField(w, "reason", req.Reason) {
		return
	}
	sg, err := a.sagas.Abort(r.Context(), r.PathValue("id"), req.Reason)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toSagaJSON(sg))
}

func (a *api) replaySaga(w http.ResponseWriter, r *http.Request) {
	var req noteRequest
	if !a.decode(w, r, &req) || !textField(w, "note", req.Note) {
		return
	}
	sg, err := a.sagas.Replay(r.Context(), r.PathValue("id"), req.Note)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toSagaJSON(sg))
}

// textField requires a short, non-blank operator text.
func textField(w http.ResponseWriter, name, v string) bool {
	if strings.TrimSpace(v) == "" || len(v) > maxReasonLength {
		writeError(w, http.StatusUnprocessableEntity, "invalid_request",
			fmt.Sprintf("%s is required, at most %d bytes: say who and why", name, maxReasonLength))
		return false
	}
	return true
}

// decode reads one JSON object, refusing unknown fields, trailing data
// and bodies over maxBody.
func (a *api) decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if ct := r.Header.Get("Content-Type"); ct != "" && !strings.HasPrefix(ct, "application/json") {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "send application/json")
		return false
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("the body is limited to %d bytes", maxBody))
			return false
		}
		writeError(w, http.StatusBadRequest, "bad_request", "malformed JSON: "+err.Error())
		return false
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "bad_request", "one JSON object expected")
		return false
	}
	return true
}

// fail answers an error from the orchestrator. Errors the client can act
// on are explained; anything else is logged with the request id and
// reported without detail.
func (a *api) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, order.ErrInvalid):
		writeError(w, http.StatusUnprocessableEntity, "invalid_order", err.Error())
	case errors.Is(err, orchestrator.ErrKeyReused):
		writeError(w, http.StatusUnprocessableEntity, "idempotency_key_reused",
			"this idempotency key was used for a different order")
	case errors.Is(err, postgres.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "no such resource")
	case errors.Is(err, orchestrator.ErrNotAbortable):
		writeError(w, http.StatusConflict, "not_abortable", "the saga is already compensating or finished")
	case errors.Is(err, orchestrator.ErrNotFailed):
		writeError(w, http.StatusConflict, "not_failed", "only a failed saga can be replayed")
	case errors.Is(err, context.Canceled):
		// The client went away; nobody reads the answer.
		writeError(w, 499, "canceled", "request canceled")
	default:
		a.logger.ErrorContext(r.Context(), "request failed", slog.String("request_id", RequestID(r.Context())),
			slog.String("method", r.Method), slog.String("path", r.URL.Path), slog.Any("error", err))
		writeError(w, http.StatusInternalServerError, "internal", "internal error; quote the request id")
	}
}

type errorJSON struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	var e errorJSON
	e.Error.Code, e.Error.Message = code, msg
	writeJSON(w, status, e)
}
