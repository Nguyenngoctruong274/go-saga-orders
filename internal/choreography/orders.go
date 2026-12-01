package choreography

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/orchestrator"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// OrdersGroup is ordersd's consumer group on order.events.
const OrdersGroup = "ordersd" + GroupSuffix

// Store is what ordersd needs in choreography mode; *postgres.Store
// implements it.
type Store interface {
	CreateOrderWithEvent(ctx context.Context, o order.Order, event message.Record) error
	OrderByKey(ctx context.Context, customerID, key string) (order.Order, error)
	GetOrder(ctx context.Context, id string) (order.Order, error)
	SettleOrder(ctx context.Context, eventID, orderID string, status order.Status, at time.Time) (bool, error)
}

// Outcome maps the events ordersd listens to onto the order status they
// settle. The order is rejected only once the stock it held is back
// (inventory.released), as in orchestration mode.
var Outcome = map[string]order.Status{
	message.EventInventoryRejected: order.StatusRejected,
	message.EventPaymentAuthorized: order.StatusConfirmed,
	message.EventInventoryReleased: order.StatusRejected,
}

// Orders is ordersd in choreography mode: it places orders by announcing
// them and settles them from what the other services announce. It has no
// saga, so no deadline, retry, timeline or operator action: if an event
// never comes, the order stays pending and nothing here notices.
type Orders struct {
	store  Store
	logger *slog.Logger
	now    func() time.Time
}

// NewOrders returns ordersd's choreography side.
func NewOrders(store Store, logger *slog.Logger) *Orders {
	if logger == nil {
		logger = slog.Default()
	}
	return &Orders{store: store, logger: logger, now: func() time.Time { return time.Now().UTC().Truncate(time.Microsecond) }}
}

// PlaceOrder stores the order and order.placed in one transaction; the
// relay publishes the event. An idempotency key works as in
// orchestration mode.
func (o *Orders) PlaceOrder(ctx context.Context, spec order.Spec) (orchestrator.Placed, error) {
	ord, err := order.New(spec, message.NewID(), o.now())
	if err != nil {
		return orchestrator.Placed{}, err
	}
	if spec.IdempotencyKey != "" {
		if p, found, err := o.existing(ctx, ord); found || err != nil {
			return p, err
		}
	}
	items := make([]message.Item, len(ord.Items))
	for i, it := range ord.Items {
		items[i] = message.Item{SKU: it.SKU, Quantity: it.Quantity}
	}
	ev, err := message.NewEvent(message.EventOrderPlaced, "ordersd", "", "",
		message.OrderEventPayload{OrderID: ord.ID, Items: items, AmountMinor: ord.AmountMinor, Currency: ord.Currency}, ord.CreatedAt)
	if err != nil {
		return orchestrator.Placed{}, err
	}
	rec, err := message.Encode(message.TopicOrderEvents, ev)
	if err != nil {
		return orchestrator.Placed{}, err
	}
	if err := o.store.CreateOrderWithEvent(ctx, ord, rec); err != nil {
		if errors.Is(err, postgres.ErrDuplicateKey) {
			if p, found, err := o.existing(ctx, ord); found || err != nil {
				return p, err
			}
		}
		return orchestrator.Placed{}, err
	}
	o.logger.InfoContext(ctx, "order placed", slog.String("order_id", ord.ID), slog.String("mode", "choreography"))
	return orchestrator.Placed{Order: ord}, nil
}

func (o *Orders) existing(ctx context.Context, ord order.Order) (orchestrator.Placed, bool, error) {
	prev, err := o.store.OrderByKey(ctx, ord.CustomerID, ord.IdempotencyKey)
	switch {
	case errors.Is(err, postgres.ErrNotFound):
		return orchestrator.Placed{}, false, nil
	case err != nil:
		return orchestrator.Placed{}, false, err
	case prev.Fingerprint != ord.Fingerprint:
		return orchestrator.Placed{}, true, fmt.Errorf("%w: key %q", orchestrator.ErrKeyReused, ord.IdempotencyKey)
	}
	return orchestrator.Placed{Order: prev, Existing: true}, true, nil
}

// Order returns an order. There is no saga to return with it.
func (o *Orders) Order(ctx context.Context, id string) (order.Order, *saga.Saga, error) {
	ord, err := o.store.GetOrder(ctx, id)
	return ord, nil, err
}

// HandleEvent is ordersd's kafka.Handler for order.events.
func (o *Orders) HandleEvent(ctx context.Context, rec message.Record) error {
	ev, err := message.Decode(rec)
	if err != nil {
		return kafka.Permanent(err)
	}
	status, ok := Outcome[ev.Type]
	if !ok || ev.Kind != message.KindEvent {
		return nil
	}
	moved, err := o.store.SettleOrder(ctx, ev.ID, ev.Subject, status, o.now())
	switch {
	case errors.Is(err, postgres.ErrDuplicate):
		return nil
	case err != nil:
		return fmt.Errorf("settle order %s on %s: %w", ev.Subject, ev.Type, err)
	}
	if moved {
		o.logger.InfoContext(ctx, "order settled", slog.String("order_id", ev.Subject), slog.String("status", string(status)),
			slog.String("event", ev.Type), slog.String("reason", ev.Reason))
	}
	return nil
}
