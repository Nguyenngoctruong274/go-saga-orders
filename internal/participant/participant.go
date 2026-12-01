// Package participant is what inventoryd and paymentd share: a runtime
// that turns a command from Kafka into exactly one local effect and one
// reply, however many times Kafka delivers the command.
//
// For each command, in one transaction on the participant's own
// database: the message id goes into the inbox, the domain handler makes
// its change, and the reply it decided is stored next to the inbox
// entry. Only then is the reply published. A crash before the commit
// leaves nothing, and the redelivered command is handled anew; a crash
// after it (the reply lost) brings the command back as a duplicate, and
// the stored reply, the same message with the same id, is published
// again instead of running the handler a second time.
package participant

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// Result is a handler's answer to a command.
type Result struct {
	Outcome saga.Outcome
	// Reason explains a failure or a retry, for the saga's timeline.
	Reason string
	// Reference is the participant's own id for what it did (a
	// reservation, an authorization), sent back on success.
	Reference string
}

// Succeeded, Failed and Retry build results.
func Succeeded(ref string) Result     { return Result{Outcome: saga.OutcomeSucceeded, Reference: ref} }
func Failed(reason string) Result     { return Result{Outcome: saga.OutcomeFailed, Reason: reason} }
func RetryLater(reason string) Result { return Result{Outcome: saga.OutcomeRetry, Reason: reason} }

// Handler applies one command inside tx. A returned error rolls the
// transaction back and the command is retried; a business refusal (out
// of stock, card declined) is a Failed result, not an error.
type Handler func(ctx context.Context, tx *sql.Tx, cmd message.Envelope) (Result, error)

// Publisher sends replies; *kafka.Client implements it.
type Publisher interface {
	Publish(ctx context.Context, recs ...message.Record) error
}

// Faults injects failures, for tests and chaos runs. Rates are
// probabilities from 0 to 1.
type Faults struct {
	// FailBefore is the chance that handling fails before the transaction
	// starts, as if the process died on receipt.
	FailBefore float64
	// DropReply is the chance that the reply is not published after the
	// transaction committed, as if the process died between the two.
	DropReply float64
	// Rand is the source of the dice; nil means a random seed.
	Rand *rand.Rand
}

// ErrInjected marks a failure injected by Faults.
var ErrInjected = errors.New("injected fault")

// Runtime handles a participant's commands.
type Runtime struct {
	db       *sql.DB
	pub      Publisher
	source   string
	handlers map[string]Handler
	logger   *slog.Logger
	now      func() time.Time

	faultsMu sync.Mutex
	faults   Faults

	metrics *runtimeMetrics
}

// New returns a Runtime for the service named source, with one handler
// per command name.
func New(db *sql.DB, pub Publisher, source string, handlers map[string]Handler, logger *slog.Logger) *Runtime {
	if logger == nil {
		logger = slog.Default()
	}
	return &Runtime{db: db, pub: pub, source: source, handlers: handlers, logger: logger,
		now: func() time.Time { return time.Now().UTC() }}
}

// InjectFaults turns fault injection on (or off, with a zero Faults).
func (r *Runtime) InjectFaults(f Faults) {
	if f.Rand == nil {
		f.Rand = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())) //nolint:gosec // dice for chaos tests, not security
	}
	r.faultsMu.Lock()
	r.faults = f
	r.faultsMu.Unlock()
}

func (r *Runtime) roll(p float64) bool {
	if p <= 0 {
		return false
	}
	r.faultsMu.Lock()
	defer r.faultsMu.Unlock()
	return r.faults.Rand.Float64() < p
}

func (r *Runtime) faultRates() (before, drop float64) {
	r.faultsMu.Lock()
	defer r.faultsMu.Unlock()
	return r.faults.FailBefore, r.faults.DropReply
}

// HandleCommand is the kafka.Handler for the participant's command topic.
func (r *Runtime) HandleCommand(ctx context.Context, rec message.Record) error {
	cmd, err := message.Decode(rec)
	if err != nil {
		return kafka.Permanent(err)
	}
	if _, err := cmd.Command(); err != nil {
		return kafka.Permanent(err)
	}
	h, ok := r.handlers[cmd.Type]
	if !ok {
		return kafka.Permanent(fmt.Errorf("%s does not handle %q", r.source, cmd.Type))
	}
	return r.Handle(ctx, cmd, h, r.reply)
}

// Respond builds the record that answers cmd with res: a reply to the
// orchestrator, or (in a choreography) the event the outcome leads to. A
// record without a topic publishes nothing. An error rolls the handler's
// transaction back and the message is retried.
type Respond func(cmd message.Envelope, res Result) (message.Record, error)

// reply answers a command on saga.replies.
func (r *Runtime) reply(cmd message.Envelope, res Result) (message.Record, error) {
	var payload message.Payload
	if res.Outcome == saga.OutcomeSucceeded && res.Reference != "" {
		payload = message.ResultPayload{Reference: res.Reference}
	}
	env, err := message.NewReply(cmd, r.source, res.Outcome, res.Reason, payload, r.now())
	if err != nil {
		return message.Record{}, err
	}
	return message.Encode(message.TopicSagaReplies, env)
}

// Handle runs h for cmd once per message id and publishes what respond
// builds from the result, after the commit; a redelivered cmd publishes
// the stored record again. Faults and metrics apply here, so commands
// and reactions to events get the same guarantees.
func (r *Runtime) Handle(ctx context.Context, cmd message.Envelope, h Handler, respond Respond) error {
	log := r.logger.With(slog.String("message_id", cmd.ID), slog.String("type", cmd.Type),
		slog.String("saga_id", cmd.SagaID), slog.Int("attempt", cmd.Attempt))

	before, drop := r.faultRates()
	if r.roll(before) {
		r.metrics.fault("fail_on_receipt")
		return fmt.Errorf("%w: failed on receipt", ErrInjected)
	}

	out, res, duplicate, err := r.process(ctx, cmd, h, respond)
	if err != nil {
		return err
	}
	if duplicate {
		log.InfoContext(ctx, "duplicate; publishing the stored answer again")
	} else if r.roll(drop) {
		r.metrics.fault("drop_reply")
		return fmt.Errorf("%w: reply dropped after commit", ErrInjected)
	}
	if out.Topic != "" {
		if err := r.pub.Publish(ctx, out); err != nil {
			// The message is redelivered, found in the inbox, and its stored
			// answer published again.
			return fmt.Errorf("publish answer to %s: %w", cmd.ID, err)
		}
	}
	if duplicate {
		r.metrics.duplicate(cmd.Type)
	} else {
		r.metrics.handled(cmd.Type, res.Outcome)
		log.InfoContext(ctx, "handled", slog.String("outcome", string(res.Outcome)))
	}
	return nil
}

// process runs h for cmd once and returns the record to publish: the new
// one, or the one stored the first time if cmd was seen before.
func (r *Runtime) process(ctx context.Context, cmd message.Envelope, h Handler, respond Respond) (message.Record, Result, bool, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return message.Record{}, Result{}, false, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
		INSERT INTO inbox (message_id, command, saga_id) VALUES ($1, $2, $3) ON CONFLICT (message_id) DO NOTHING`,
		cmd.ID, cmd.Type, cmd.SagaID)
	if err != nil {
		return message.Record{}, Result{}, false, fmt.Errorf("inbox: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		rec, err := storedReply(ctx, tx, cmd.ID)
		return rec, Result{}, true, err
	}

	result, err := h(ctx, tx, cmd)
	if err != nil {
		return message.Record{}, Result{}, false, fmt.Errorf("%s: %w", cmd.Type, err)
	}
	rec, err := respond(cmd, result)
	if err != nil {
		return message.Record{}, Result{}, false, err
	}
	var key, value, headers []byte
	if rec.Topic != "" {
		if headers, err = json.Marshal(rec.Headers); err != nil {
			return message.Record{}, Result{}, false, err
		}
		key, value = rec.Key, rec.Value
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE inbox SET outcome = $2, reply_topic = $3, reply_key = $4, reply_value = $5, reply_headers = $6 WHERE message_id = $1`,
		cmd.ID, string(result.Outcome), rec.Topic, key, value, headers); err != nil {
		return message.Record{}, Result{}, false, fmt.Errorf("store reply: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return message.Record{}, Result{}, false, fmt.Errorf("commit: %w", err)
	}
	return rec, result, false, nil
}

// storedReply returns what was published for message id the first time;
// a record without a topic if nothing was.
func storedReply(ctx context.Context, tx *sql.Tx, id string) (message.Record, error) {
	var (
		rec     message.Record
		headers []byte
	)
	err := tx.QueryRowContext(ctx, `SELECT reply_topic, reply_key, reply_value, reply_headers FROM inbox WHERE message_id = $1`, id).
		Scan(&rec.Topic, &rec.Key, &rec.Value, &headers)
	if err != nil {
		return rec, fmt.Errorf("stored reply of %s: %w", id, err)
	}
	if rec.Topic == "" {
		return message.Record{}, nil
	}
	if err := json.Unmarshal(headers, &rec.Headers); err != nil {
		return rec, fmt.Errorf("stored reply of %s: %w", id, err)
	}
	return rec, nil
}

// PruneInbox deletes entries older than olderThan. They must outlive the
// retention of the command topics.
func PruneInbox(ctx context.Context, db *sql.DB, olderThan time.Duration) (int64, error) {
	res, err := db.ExecContext(ctx, `DELETE FROM inbox WHERE processed_at < now() - $1 * interval '1 microsecond'`,
		olderThan.Microseconds())
	if err != nil {
		return 0, fmt.Errorf("prune inbox: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}
