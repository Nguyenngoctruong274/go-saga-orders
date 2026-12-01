// Package choreography runs the place-order saga without an orchestrator:
// ordersd announces an order, and each service reacts to the events it
// cares about and announces what it did. It reuses the participants'
// domains and runtime unchanged (the same handlers, the same inbox, the
// same exactly-once effect per message); only who decides what happens
// next moves, from ordersd's saga into the reaction tables below.
//
// It exists to compare the two styles on the same code and the same
// tests: what the orchestrator buys (deadlines, retries, a timeline, an
// operator's abort and replay) and what it costs (a reply per step).
package choreography

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/participant"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// GroupSuffix is appended to a service's name for its consumer group on
// order.events, so its offsets never mix with those of its command topic.
const GroupSuffix = "-choreography"

// Reaction is what a participant does when it sees an event: run the
// handler of Command (the same one the orchestrator's command would run),
// then announce OnSuccess, or OnFailure when the handler refuses.
type Reaction struct {
	Command   string
	OnSuccess string
	// OnFailure is "" when a refusal ends the order's story here.
	OnFailure string
}

// The reaction tables are the whole saga, spread over the services: there
// is no other place where "after the stock is held, take the payment" is
// written down.
var (
	InventoryReactions = map[string]Reaction{
		message.EventOrderPlaced:     {Command: message.InventoryReserve, OnSuccess: message.EventInventoryReserved, OnFailure: message.EventInventoryRejected},
		message.EventPaymentDeclined: {Command: message.InventoryRelease, OnSuccess: message.EventInventoryReleased},
	}
	PaymentReactions = map[string]Reaction{
		message.EventInventoryReserved: {Command: message.PaymentAuthorize, OnSuccess: message.EventPaymentAuthorized, OnFailure: message.EventPaymentDeclined},
	}
)

// errRetry rolls back a handler that asked to be retried: with nobody to
// resend a command later, the event itself is retried in place.
var errRetry = errors.New("participant asked to retry")

// Participant reacts to order events with a participant's handlers.
type Participant struct {
	rt        *participant.Runtime
	source    string
	handlers  map[string]participant.Handler
	reactions map[string]Reaction
	now       func() time.Time
}

// NewParticipant returns the choreography side of a participant: rt and
// handlers are the ones its command consumer uses.
func NewParticipant(rt *participant.Runtime, source string, handlers map[string]participant.Handler, reactions map[string]Reaction) *Participant {
	return &Participant{rt: rt, source: source, handlers: handlers, reactions: reactions,
		now: func() time.Time { return time.Now().UTC() }}
}

// HandleEvent is the kafka.Handler for order.events. Events the
// participant does not react to are skipped without a trace.
func (p *Participant) HandleEvent(ctx context.Context, rec message.Record) error {
	ev, err := message.Decode(rec)
	if err != nil {
		return kafka.Permanent(err)
	}
	if ev.Kind != message.KindEvent {
		return kafka.Permanent(fmt.Errorf("%s on order.events is a %s, not an event", ev.ID, ev.Kind))
	}
	r, ok := p.reactions[ev.Type]
	if !ok {
		return nil
	}
	h, ok := p.handlers[r.Command]
	if !ok {
		return kafka.Permanent(fmt.Errorf("%s has no handler for %s", p.source, r.Command))
	}
	var order message.OrderEventPayload
	if err := ev.DecodePayload(&order); err != nil {
		return kafka.Permanent(err)
	}
	if err := order.Validate(); err != nil {
		return kafka.Permanent(fmt.Errorf("%s: %w", ev.ID, err))
	}
	cmd, err := p.command(ev, r.Command, order)
	if err != nil {
		return kafka.Permanent(err)
	}
	respond := func(_ message.Envelope, res participant.Result) (message.Record, error) {
		next := r.OnSuccess
		switch res.Outcome {
		case saga.OutcomeSucceeded:
		case saga.OutcomeFailed:
			next = r.OnFailure
		default:
			return message.Record{}, fmt.Errorf("%s for %s: %w: %s", r.Command, ev.ID, errRetry, res.Reason)
		}
		if next == "" {
			return message.Record{}, nil
		}
		out, err := message.NewEvent(next, p.source, ev.ID, res.Reason, order, p.now())
		if err != nil {
			return message.Record{}, err
		}
		return message.Encode(message.TopicOrderEvents, out)
	}
	return p.rt.Handle(ctx, cmd, h, respond)
}

// command is the command the orchestrator would have sent, built from
// the event. Its id is the event's: the participant's inbox then admits
// one reaction per event, however often the event is delivered.
func (p *Participant) command(ev message.Envelope, name string, o message.OrderEventPayload) (message.Envelope, error) {
	var (
		payload message.Payload
		kind    = saga.KindAction
	)
	switch name {
	case message.InventoryReserve:
		payload = message.ReservePayload{OrderID: o.OrderID, Items: o.Items}
	case message.InventoryRelease:
		payload, kind = message.ReleasePayload{OrderID: o.OrderID}, saga.KindCompensate
	case message.PaymentAuthorize:
		payload = message.AuthorizePayload{OrderID: o.OrderID, AmountMinor: o.AmountMinor, Currency: o.Currency}
	case message.PaymentVoid:
		payload, kind = message.VoidPayload{OrderID: o.OrderID}, saga.KindCompensate
	default:
		return message.Envelope{}, fmt.Errorf("no payload for %s", name)
	}
	cmd, err := message.FromCommand(saga.Command{
		SagaID: o.OrderID, Subject: o.OrderID, Step: name, Attempt: 1, Kind: kind, Name: name,
	}, p.source, ev.ID, payload, p.now())
	if err != nil {
		return message.Envelope{}, err
	}
	cmd.ID = ev.ID
	return cmd, nil
}
