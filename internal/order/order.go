// Package order is the orders domain: an order, the saga that places it,
// and what each of the saga's commands carries. Like internal/saga it has
// no I/O: ordersd's store persists what it decides.
package order

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// Status is the business outcome of an order, derived from its saga.
type Status string

// Order statuses.
const (
	// StatusPending: the saga is still running or compensating.
	StatusPending Status = "pending"
	// StatusConfirmed: stock reserved, payment authorized, order confirmed.
	StatusConfirmed Status = "confirmed"
	// StatusRejected: a step failed and everything was undone.
	StatusRejected Status = "rejected"
	// StatusFailed: a compensation failed; an operator must look.
	StatusFailed Status = "failed"
)

// StatusOf maps a saga state to the order status it implies.
func StatusOf(s saga.State) Status {
	switch s {
	case saga.StateCompleted:
		return StatusConfirmed
	case saga.StateCompensated:
		return StatusRejected
	case saga.StateFailed:
		return StatusFailed
	default:
		return StatusPending
	}
}

// Item is one order line. Prices are integers in the currency's minor
// unit.
type Item struct {
	SKU            string `json:"sku"`
	Quantity       int    `json:"quantity"`
	UnitPriceMinor int64  `json:"unit_price_minor"`
}

// Spec is what a client asks for.
type Spec struct {
	CustomerID string
	Items      []Item
	Currency   string
	// IdempotencyKey, when set, makes placing the order safe to repeat:
	// a second request from the same customer with the same key returns
	// the first order instead of placing another. Keys are scoped to the
	// customer.
	IdempotencyKey string
}

// MaxIdempotencyKey bounds the length of an idempotency key.
const MaxIdempotencyKey = 200

// Fingerprint identifies what a spec asks for, so a repeated idempotency
// key can be told apart from a key reused for a different order: the
// customer, the currency and the items, in order, hashed. The key itself
// is not part of it.
func (s Spec) Fingerprint() string {
	h := sha256.New()
	// Length-prefixed fields: no two different specs share an encoding.
	field := func(v string) { fmt.Fprintf(h, "%d:%s;", len(v), v) }
	field(s.CustomerID)
	field(s.Currency)
	for _, it := range s.Items {
		field(it.SKU)
		field(strconv.Itoa(it.Quantity))
		field(strconv.FormatInt(it.UnitPriceMinor, 10))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Order is a placed order.
type Order struct {
	ID          string
	CustomerID  string
	Items       []Item
	AmountMinor int64
	Currency    string
	Status      Status
	// IdempotencyKey and Fingerprint are the request's, when it named a
	// key; both empty otherwise.
	IdempotencyKey string
	Fingerprint    string
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// Limits on an order, so that one request cannot make an absurd one.
const (
	MaxItems    = 100
	MaxQuantity = 10_000
)

var (
	// ErrInvalid marks a spec that cannot become an order.
	ErrInvalid   = errors.New("invalid order")
	currencyCode = regexp.MustCompile(`^[A-Z]{3}$`)
)

// New validates spec and returns a pending order with its total. Every
// problem is reported at once. The total is checked for overflow: prices
// are int64 minor units, and a sum that wraps would charge a negative
// amount.
func New(spec Spec, id string, now time.Time) (Order, error) {
	var errs []error
	if id == "" {
		errs = append(errs, errors.New("id is required"))
	}
	if spec.CustomerID == "" {
		errs = append(errs, errors.New("customer id is required"))
	}
	if len(spec.IdempotencyKey) > MaxIdempotencyKey || strings.TrimFunc(spec.IdempotencyKey, unicode.IsPrint) != "" {
		errs = append(errs, fmt.Errorf("idempotency key must be at most %d printable characters", MaxIdempotencyKey))
	}
	if !currencyCode.MatchString(spec.Currency) {
		errs = append(errs, fmt.Errorf("currency %q is not an ISO 4217 code", spec.Currency))
	}
	if len(spec.Items) == 0 || len(spec.Items) > MaxItems {
		errs = append(errs, fmt.Errorf("an order has 1 to %d items, got %d", MaxItems, len(spec.Items)))
	}
	var total int64
	overflow := false
	seen := map[string]bool{}
	for i, it := range spec.Items {
		switch {
		case it.SKU == "":
			errs = append(errs, fmt.Errorf("item %d: sku is required", i))
		case seen[it.SKU]:
			errs = append(errs, fmt.Errorf("item %d: sku %s appears twice; use the quantity", i, it.SKU))
		}
		seen[it.SKU] = true
		if it.Quantity < 1 || it.Quantity > MaxQuantity {
			errs = append(errs, fmt.Errorf("item %d: quantity must be 1 to %d, got %d", i, MaxQuantity, it.Quantity))
			continue
		}
		if it.UnitPriceMinor < 1 {
			errs = append(errs, fmt.Errorf("item %d: unit price must be positive, got %d", i, it.UnitPriceMinor))
			continue
		}
		line := int64(it.Quantity)
		if it.UnitPriceMinor > math.MaxInt64/line || total > math.MaxInt64-it.UnitPriceMinor*line {
			overflow = true
			continue
		}
		total += it.UnitPriceMinor * line
	}
	if overflow {
		errs = append(errs, errors.New("the total does not fit in 64 bits"))
	}
	if err := errors.Join(errs...); err != nil {
		return Order{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	o := Order{
		ID: id, CustomerID: spec.CustomerID, Items: append([]Item(nil), spec.Items...),
		AmountMinor: total, Currency: spec.Currency, Status: StatusPending,
		CreatedAt: now, UpdatedAt: now,
	}
	if spec.IdempotencyKey != "" {
		o.IdempotencyKey, o.Fingerprint = spec.IdempotencyKey, spec.Fingerprint()
	}
	return o, nil
}

// ConfirmCommand is the action of the saga's last step. It is local to
// ordersd (marking the order confirmed cannot be undone, so it is the
// pivot and goes last) and is never published.
const ConfirmCommand = "order.confirm"

// Saga is the definition of the place-order saga.
var Saga = saga.Definition{
	Name: "place_order",
	Steps: []saga.StepDef{
		{Name: "reserve", Action: message.InventoryReserve, Compensation: message.InventoryRelease, Timeout: 10 * time.Second, MaxAttempts: 3,
			Backoff: 500 * time.Millisecond, MaxBackoff: 5 * time.Second},
		{Name: "pay", Action: message.PaymentAuthorize, Compensation: message.PaymentVoid, Timeout: 10 * time.Second, MaxAttempts: 3,
			Backoff: 500 * time.Millisecond, MaxBackoff: 5 * time.Second},
		{Name: "confirm", Action: ConfirmCommand, Timeout: 10 * time.Second, MaxAttempts: 3},
	},
}

// Start creates the order's saga and starts it. It returns the saga and
// the records of the commands to publish, in one piece for the store to
// write in one transaction.
func Start(o Order, sagaID string, now time.Time) (*saga.Saga, []message.Record, error) {
	s, err := saga.New(Saga, sagaID, o.ID, now)
	if err != nil {
		return nil, nil, err
	}
	cmd, err := s.Start(now)
	if err != nil {
		return nil, nil, err
	}
	recs, err := Records(cmd, o, "", now)
	if err != nil {
		return nil, nil, err
	}
	return s, recs, nil
}

// Records turns a command of the order's saga into the records to
// publish: none for the local confirm step, one otherwise. causationID is
// the id of the message that led to the command.
func Records(cmd saga.Command, o Order, causationID string, now time.Time) ([]message.Record, error) {
	if cmd.Name == ConfirmCommand {
		return nil, nil
	}
	p, err := Payload(cmd, o)
	if err != nil {
		return nil, err
	}
	env, err := message.FromCommand(cmd, "ordersd", causationID, p, now)
	if err != nil {
		return nil, err
	}
	topic, err := message.CommandTopic(cmd.Name)
	if err != nil {
		return nil, err
	}
	rec, err := message.Encode(topic, env)
	if err != nil {
		return nil, err
	}
	rec.Delay = cmd.Delay
	return []message.Record{rec}, nil
}

// Payload is what a command of the order's saga carries.
func Payload(cmd saga.Command, o Order) (message.Payload, error) {
	switch cmd.Name {
	case message.InventoryReserve:
		items := make([]message.Item, len(o.Items))
		for i, it := range o.Items {
			items[i] = message.Item{SKU: it.SKU, Quantity: it.Quantity}
		}
		return message.ReservePayload{OrderID: o.ID, Items: items}, nil
	case message.InventoryRelease:
		return message.ReleasePayload{OrderID: o.ID}, nil
	case message.PaymentAuthorize:
		return message.AuthorizePayload{OrderID: o.ID, AmountMinor: o.AmountMinor, Currency: o.Currency}, nil
	case message.PaymentVoid:
		return message.VoidPayload{OrderID: o.ID}, nil
	}
	return nil, fmt.Errorf("order saga: no payload for command %q", cmd.Name)
}
