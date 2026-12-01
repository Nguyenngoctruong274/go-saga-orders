package message

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// KindEvent says that something happened. Events are what the services
// exchange in choreography mode, where nobody sends commands: each
// service reacts to the events it cares about and announces what it did.
const KindEvent Kind = "event"

// TopicOrderEvents carries every event of choreography mode, keyed by
// order id, so the events of one order stay in order on one partition.
// Each service reads all of it with its own consumer group and ignores
// what it does not react to.
const TopicOrderEvents = "order.events"

// The events of the place-order choreography, in the order they happen.
const (
	EventOrderPlaced       = "order.placed"       // ordersd: an order exists, nothing is held
	EventInventoryReserved = "inventory.reserved" // inventoryd: stock held
	EventInventoryRejected = "inventory.rejected" // inventoryd: not enough stock, nothing held
	EventPaymentAuthorized = "payment.authorized" // paymentd: amount held
	EventPaymentDeclined   = "payment.declined"   // paymentd: refused, nothing held
	EventInventoryReleased = "inventory.released" // inventoryd: stock given back after a decline
)

// OrderEventPayload is carried by every event of an order: what the next
// service needs to act without asking anyone. In a choreography there is
// no orchestrator holding the order, so the events carry it forward.
type OrderEventPayload struct {
	OrderID     string `json:"order_id"`
	Items       []Item `json:"items"`
	AmountMinor int64  `json:"amount_minor"`
	Currency    string `json:"currency"`
}

// Validate implements Payload.
func (p OrderEventPayload) Validate() error {
	var errs []error
	if err := (ReservePayload{OrderID: p.OrderID, Items: p.Items}).Validate(); err != nil {
		errs = append(errs, err)
	}
	if err := (AuthorizePayload{OrderID: p.OrderID, AmountMinor: p.AmountMinor, Currency: p.Currency}).Validate(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// NewEvent builds an event of type typ about an order. causation is the
// event that led to it, empty for order.placed; reason explains a
// refusal.
func NewEvent(typ, source, causation, reason string, p OrderEventPayload, now time.Time) (Envelope, error) {
	if err := p.Validate(); err != nil {
		return Envelope{}, fmt.Errorf("%w: %s payload: %w", ErrInvalid, typ, err)
	}
	body, err := json.Marshal(p)
	if err != nil {
		return Envelope{}, fmt.Errorf("%w: %s payload: %w", ErrInvalid, typ, err)
	}
	e := Envelope{
		Version: Version, ID: NewID(), Kind: KindEvent, Type: typ, Source: source,
		// An event is not part of a saga; the order id plays the part, and
		// the type names the stage.
		SagaID: p.OrderID, Step: typ, Attempt: 1, Subject: p.OrderID,
		CorrelationID: p.OrderID, CausationID: causation, OccurredAt: now.UTC(),
		Reason: reason, Payload: body,
	}
	return e, e.Validate()
}
