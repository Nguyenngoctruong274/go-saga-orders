package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

type fakeOperator struct {
	dead      []postgres.DeadLetter
	limit     int
	replayed  []string
	replayErr error
}

func (f *fakeOperator) DeadLetters(_ context.Context, limit int) ([]postgres.DeadLetter, error) {
	f.limit = limit
	return f.dead, nil
}

func (f *fakeOperator) Replay(_ context.Context, id, note string) (*saga.Saga, error) {
	if f.replayErr != nil {
		return nil, f.replayErr
	}
	f.replayed = append(f.replayed, id+"|"+note)
	return &saga.Saga{ID: id, Subject: "order-1", State: saga.StateCompensating}, nil
}

func TestAdminCommands(t *testing.T) {
	at := time.Date(2026, 11, 18, 9, 30, 0, 0, time.FixedZone("ICT", 7*3600))
	tests := []struct {
		name    string
		op      *fakeOperator
		args    []string
		want    []string // substrings of the output
		wantErr string
		check   func(t *testing.T, op *fakeOperator)
	}{
		{name: "nothing failed", op: &fakeOperator{}, args: []string{"sagas", "failed"}, want: []string{"no failed sagas"},
			check: func(t *testing.T, op *fakeOperator) {
				if op.limit != 50 {
					t.Fatalf("default limit %d", op.limit)
				}
			}},
		{name: "failed sagas as a table", op: &fakeOperator{dead: []postgres.DeadLetter{
			{SagaID: "saga-1", OrderID: "order-1", Reason: "compensation of reserve failed: db read-only", FailedAt: at},
		}}, args: []string{"sagas", "failed", "5"},
			want: []string{"SAGA", "REASON", "saga-1", "order-1", "2026-11-18T02:30:00Z", "db read-only"},
			check: func(t *testing.T, op *fakeOperator) {
				if op.limit != 5 {
					t.Fatalf("limit %d", op.limit)
				}
			}},
		{name: "bad limit", op: &fakeOperator{}, args: []string{"sagas", "failed", "0"}, wantErr: "limit"},
		{name: "replay", op: &fakeOperator{}, args: []string{"sagas", "replay", "saga-1", "truong:", "inventory", "db", "fixed"},
			want: []string{"saga saga-1 replayed", "compensating", "order-1"},
			check: func(t *testing.T, op *fakeOperator) {
				if len(op.replayed) != 1 || op.replayed[0] != "saga-1|truong: inventory db fixed" {
					t.Fatalf("replayed %v", op.replayed)
				}
			}},
		{name: "replay without a note", op: &fakeOperator{}, args: []string{"sagas", "replay", "saga-1"}, wantErr: errUsage.Error()},
		{name: "replay refused", op: &fakeOperator{replayErr: errors.New("saga is not failed")}, args: []string{"sagas", "replay", "s", "n"}, wantErr: "not failed"},
		{name: "unknown", op: &fakeOperator{}, args: []string{"orders", "list"}, wantErr: errUsage.Error()},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var out strings.Builder
			err := runAdmin(context.Background(), tc.op, tc.args, &out)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, w := range tc.want {
				if !strings.Contains(out.String(), w) {
					t.Errorf("output %q lacks %q", out.String(), w)
				}
			}
			if tc.check != nil {
				tc.check(t, tc.op)
			}
		})
	}
}
