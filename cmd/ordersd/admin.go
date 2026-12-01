package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

// operator is what the admin commands need; *orchestrator.Orchestrator
// implements it.
type operator interface {
	DeadLetters(ctx context.Context, limit int) ([]postgres.DeadLetter, error)
	Replay(ctx context.Context, sagaID, note string) (*saga.Saga, error)
}

const adminUsage = `usage:
  ordersd                              run the daemon
  ordersd sagas failed [limit]         list dead-lettered (failed) sagas, oldest first (default 50)
  ordersd sagas replay <saga-id> <note...>
                                       send a failed saga's failed compensation again
                                       once its cause is fixed; the note (who, why) goes
                                       on the saga's timeline`

// errUsage is returned for a command line the admin commands do not
// understand; the usage text is printed with it.
var errUsage = errors.New("unknown command")

// runAdmin runs one admin command against the database the daemon uses.
// The daemon itself need not be stopped: a replay is an ordinary saga
// transition, and the running relay publishes the command it queues.
func runAdmin(ctx context.Context, op operator, args []string, w io.Writer) error {
	if len(args) < 2 || args[0] != "sagas" {
		return errUsage
	}
	switch args[1] {
	case "failed":
		limit := 50
		switch len(args) {
		case 2:
		case 3:
			n, err := strconv.Atoi(args[2])
			if err != nil || n < 1 || n > 10_000 {
				return fmt.Errorf("limit %q: must be an integer from 1 to 10000", args[2])
			}
			limit = n
		default:
			return errUsage
		}
		dead, err := op.DeadLetters(ctx, limit)
		if err != nil {
			return err
		}
		if len(dead) == 0 {
			_, err := fmt.Fprintln(w, "no failed sagas")
			return err
		}
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "SAGA\tORDER\tFAILED AT\tREASON")
		for _, d := range dead {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", d.SagaID, d.OrderID, d.FailedAt.UTC().Format(time.RFC3339), d.Reason)
		}
		return tw.Flush()
	case "replay":
		if len(args) < 4 {
			return errUsage
		}
		note := strings.TrimSpace(strings.Join(args[3:], " "))
		sg, err := op.Replay(ctx, args[2], note)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(w, "saga %s replayed: now %s, order %s goes back to pending until it finishes\n",
			sg.ID, sg.State, sg.Subject)
		return err
	}
	return errUsage
}
