package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// DueSagas returns the ids of up to limit sagas whose command in flight
// passed its deadline at now, the most overdue first. Locked sagas are
// skipped: another orchestrator is applying a reply or a timeout to them
// right now and will have moved them on by the next sweep.
func (s *Store) DueSagas(ctx context.Context, now time.Time, limit int) ([]string, error) {
	if limit < 1 {
		return nil, errors.New("due sagas: limit must be positive")
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id FROM sagas WHERE deadline <= $1 ORDER BY deadline LIMIT $2 FOR UPDATE SKIP LOCKED`, now, limit)
	if err != nil {
		return nil, fmt.Errorf("due sagas: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("due sagas: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("due sagas: %w", err)
	}
	return ids, nil
}

// DeadLetter is a failed saga waiting for an operator.
type DeadLetter struct {
	SagaID   string
	OrderID  string
	Reason   string
	FailedAt time.Time
}

// FailedSagas returns up to limit failed sagas, the longest waiting
// first.
func (s *Store) FailedSagas(ctx context.Context, limit int) ([]DeadLetter, error) {
	if limit < 1 {
		return nil, errors.New("failed sagas: limit must be positive")
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, subject, reason, updated_at FROM sagas WHERE state = 'failed' ORDER BY updated_at, id LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("failed sagas: %w", err)
	}
	defer rows.Close()
	var out []DeadLetter
	for rows.Next() {
		var d DeadLetter
		if err := rows.Scan(&d.SagaID, &d.OrderID, &d.Reason, &d.FailedAt); err != nil {
			return nil, fmt.Errorf("failed sagas: %w", err)
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed sagas: %w", err)
	}
	return out, nil
}
