package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// ErrDuplicate: the message was processed before. Dropping it is the
// correct handling.
var ErrDuplicate = errors.New("duplicate message")

// Decide is given a saga, locked for the rest of the transaction, and its
// order. It may change the saga and return the records to publish; if it
// leaves the saga's version as it was, nothing but the inbox entry is
// written. An error rolls everything back, inbox entry included, so the
// message is processed again when it is redelivered.
type Decide func(sg *saga.Saga, o order.Order) ([]message.Record, error)

// ProcessReply runs decide on saga sagaID for the message messageID,
// exactly once per message id, in one transaction with:
//
//   - the inbox entry for messageID (if one exists, ErrDuplicate is
//     returned and nothing else happens),
//   - a row lock on the saga, so replies to one saga are processed one at
//     a time, by any number of orchestrators, rather than racing and
//     losing on the version check,
//   - the transition decide made and the records it returned.
//
// The message is the cause of the transition: a crash anywhere before the
// commit leaves no trace and the redelivered message is processed anew; a
// crash after it leaves the inbox entry, and the redelivery is dropped.
func (s *Store) ProcessReply(ctx context.Context, messageID, sagaID string, decide Decide) error {
	var out []message.Record
	err := s.inTxDeferred(ctx, "process reply", func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			INSERT INTO inbox (message_id, saga_id) VALUES ($1, $2) ON CONFLICT (message_id) DO NOTHING`,
			messageID, sagaID)
		if err != nil {
			return fmt.Errorf("process reply %s: inbox: %w", messageID, err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return fmt.Errorf("process reply %s: %w", messageID, ErrDuplicate)
		}
		out, err = decideLocked(ctx, tx, s, sagaID, decide)
		if err != nil {
			return fmt.Errorf("process reply %s: %w", messageID, err)
		}
		return nil
	})
	if err == nil && len(out) > 0 && s.onOutbox != nil {
		s.onOutbox()
	}
	return err
}

// UpdateSaga runs decide on saga sagaID under a row lock, in one
// transaction with the transition it makes and the records it returns.
// It is ProcessReply for transitions that no message caused: a timeout
// found by the sweeper, an operator's replay. An error from decide rolls
// back and is returned as is.
func (s *Store) UpdateSaga(ctx context.Context, sagaID string, decide Decide) error {
	var out []message.Record
	err := s.inTxDeferred(ctx, "update saga", func(tx *sql.Tx) error {
		var err error
		out, err = decideLocked(ctx, tx, s, sagaID, decide)
		return err
	})
	if err == nil && len(out) > 0 && s.onOutbox != nil {
		s.onOutbox()
	}
	return err
}

// decideLocked locks saga sagaID, hands it with its order to decide and
// saves the transition, if decide made one.
func decideLocked(ctx context.Context, tx *sql.Tx, s *Store, sagaID string, decide Decide) ([]message.Record, error) {
	sg, err := s.loadSaga(ctx, tx, `WHERE id = $1 FOR UPDATE`, sagaID)
	if err != nil {
		return nil, err
	}
	o, err := getOrder(ctx, tx, sg.Subject, "")
	if err != nil {
		return nil, err
	}
	read := sg.Version
	out, err := decide(sg, o)
	if err != nil {
		return nil, err
	}
	if sg.Version == read {
		if len(out) > 0 {
			return nil, fmt.Errorf("saga %s: %d records without a transition", sagaID, len(out))
		}
		return nil, nil
	}
	if err := saveSagaTx(ctx, tx, sg, read, out); err != nil {
		return nil, err
	}
	return out, nil
}

// PruneInbox deletes inbox entries older than olderThan and returns how
// many.
func (s *Store) PruneInbox(ctx context.Context, olderThan time.Duration) (int64, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM inbox WHERE received_at < now() - $1 * interval '1 microsecond'`,
		olderThan.Microseconds())
	if err != nil {
		return 0, fmt.Errorf("prune inbox: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// inTxDeferred is inTx without the outbox wake-up, for callers that only
// know after fn whether records were queued.
func (s *Store) inTxDeferred(ctx context.Context, op string, fn func(tx *sql.Tx) error) error {
	return s.inTx(ctx, op, nil, fn)
}
