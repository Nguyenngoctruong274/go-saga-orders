package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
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

// SagaSummary is a saga as a list shows it: no steps, no timeline.
type SagaSummary struct {
	ID         string
	Definition string
	OrderID    string
	State      saga.State
	// Step is the name of the step in flight, "" when none is.
	Step      string
	Reason    string
	Version   int
	CreatedAt time.Time
	UpdatedAt time.Time
}

// SagaCursor is where a page of sagas ends; the next page starts after
// it. The zero value starts at the newest saga.
type SagaCursor struct {
	CreatedAt time.Time
	ID        string
}

// SagaFilter selects sagas for ListSagas.
type SagaFilter struct {
	// State, when set, keeps only sagas in that state.
	State saga.State
	// After continues a listing after the last saga of a previous page.
	After SagaCursor
	// Limit is the page size, 1 to 500.
	Limit int
}

// ListSagas returns a page of sagas, newest first, and the cursor of the
// next page; the cursor is zero when there is no next page. Pages are
// keyset-paginated on (created_at, id), so sagas started while a client
// pages are never seen twice or skipped among the older ones.
func (s *Store) ListSagas(ctx context.Context, f SagaFilter) ([]SagaSummary, SagaCursor, error) {
	if f.Limit < 1 || f.Limit > 500 {
		return nil, SagaCursor{}, errors.New("list sagas: limit must be 1 to 500")
	}
	if f.State != "" && !knownState(f.State) {
		return nil, SagaCursor{}, fmt.Errorf("list sagas: unknown state %q", f.State)
	}
	q := `SELECT s.id, s.definition, s.subject, s.state, coalesce(st.name, ''), s.reason, s.version, s.created_at, s.updated_at
		FROM sagas s LEFT JOIN saga_steps st ON st.saga_id = s.id AND st.idx = s.current_step
		WHERE ($1 = '' OR s.state = $1)`
	args := []any{string(f.State)}
	if !f.After.CreatedAt.IsZero() {
		q += ` AND (s.created_at, s.id) < ($2, $3)`
		args = append(args, f.After.CreatedAt, f.After.ID)
	}
	// One more than asked tells whether there is a next page.
	q += fmt.Sprintf(` ORDER BY s.created_at DESC, s.id DESC LIMIT %d`, f.Limit+1)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, SagaCursor{}, fmt.Errorf("list sagas: %w", err)
	}
	defer rows.Close()
	var out []SagaSummary
	for rows.Next() {
		var (
			sm    SagaSummary
			state string
		)
		if err := rows.Scan(&sm.ID, &sm.Definition, &sm.OrderID, &state, &sm.Step, &sm.Reason, &sm.Version,
			&sm.CreatedAt, &sm.UpdatedAt); err != nil {
			return nil, SagaCursor{}, fmt.Errorf("list sagas: %w", err)
		}
		sm.State = saga.State(state)
		out = append(out, sm)
	}
	if err := rows.Err(); err != nil {
		return nil, SagaCursor{}, fmt.Errorf("list sagas: %w", err)
	}
	if len(out) <= f.Limit {
		return out, SagaCursor{}, nil
	}
	out = out[:f.Limit]
	last := out[len(out)-1]
	return out, SagaCursor{CreatedAt: last.CreatedAt, ID: last.ID}, nil
}

func knownState(s saga.State) bool {
	switch s {
	case saga.StatePending, saga.StateRunning, saga.StateCompensating,
		saga.StateCompleted, saga.StateCompensated, saga.StateFailed:
		return true
	}
	return false
}

// CountSagas returns how many sagas are in state.
func (s *Store) CountSagas(ctx context.Context, state saga.State) (int, error) {
	var n int
	if err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM sagas WHERE state = $1`, string(state)).Scan(&n); err != nil {
		return 0, fmt.Errorf("count sagas: %w", err)
	}
	return n, nil
}
