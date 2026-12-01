// Package payment is paymentd's domain: authorizations held on a
// customer's payment method for an order, and their voiding. A real
// payment service would call a card processor here; this one keeps the
// authorizations in its database and declines amounts over a limit.
package payment

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/participant"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrate brings paymentd's database up to date.
func Migrate(ctx context.Context, db *sql.DB) error {
	return postgres.ApplyMigrations(ctx, db, migrations)
}

// Handlers are paymentd's command handlers; amounts above limitMinor are
// declined.
func Handlers(limitMinor int64) map[string]participant.Handler {
	return map[string]participant.Handler{
		message.PaymentAuthorize: func(ctx context.Context, tx *sql.Tx, cmd message.Envelope) (participant.Result, error) {
			return authorize(ctx, tx, cmd, limitMinor)
		},
		message.PaymentVoid: void,
	}
}

// authorize holds the amount of an order. A second authorize for the same
// order succeeds if it asks for the same amount (a retried attempt) and
// fails otherwise; one arriving after a void fails.
func authorize(ctx context.Context, tx *sql.Tx, cmd message.Envelope, limitMinor int64) (participant.Result, error) {
	var p message.AuthorizePayload
	if err := cmd.DecodePayload(&p); err != nil {
		return participant.Failed(err.Error()), nil
	}
	var (
		status   string
		amount   sql.NullInt64
		currency sql.NullString
	)
	err := tx.QueryRowContext(ctx, `SELECT status, amount_minor, currency FROM authorizations WHERE order_id = $1 FOR UPDATE`, p.OrderID).
		Scan(&status, &amount, &currency)
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return participant.Result{}, err
	case status == "voided":
		return participant.Failed("order " + p.OrderID + " was already voided"), nil
	case amount.Int64 == p.AmountMinor && currency.String == p.Currency:
		return participant.Succeeded("authorization " + p.OrderID), nil
	default:
		return participant.Failed(fmt.Sprintf("order %s is authorized for %d %s, not %d %s",
			p.OrderID, amount.Int64, currency.String, p.AmountMinor, p.Currency)), nil
	}
	if p.AmountMinor > limitMinor {
		return participant.Failed(fmt.Sprintf("declined: %d %s is over the limit of %d", p.AmountMinor, p.Currency, limitMinor)), nil
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO authorizations (order_id, amount_minor, currency, status) VALUES ($1, $2, $3, 'authorized')`,
		p.OrderID, p.AmountMinor, p.Currency); err != nil {
		return participant.Result{}, err
	}
	return participant.Succeeded("authorization " + p.OrderID), nil
}

// void releases an order's authorization; voiding nothing succeeds and
// leaves a tombstone.
func void(ctx context.Context, tx *sql.Tx, cmd message.Envelope) (participant.Result, error) {
	var p message.VoidPayload
	if err := cmd.DecodePayload(&p); err != nil {
		return participant.Failed(err.Error()), nil
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO authorizations (order_id, status, voided_at) VALUES ($1, 'voided', now())
		ON CONFLICT (order_id) DO UPDATE SET status = 'voided', voided_at = COALESCE(authorizations.voided_at, now())`,
		p.OrderID); err != nil {
		return participant.Result{}, err
	}
	return participant.Succeeded("voided " + p.OrderID), nil
}

// Authorization is one order's state at paymentd.
type Authorization struct {
	AmountMinor int64
	Currency    string
	Status      string
}

// Get returns the authorization of an order, if any.
func Get(ctx context.Context, db *sql.DB, orderID string) (Authorization, bool, error) {
	var (
		a        Authorization
		amount   sql.NullInt64
		currency sql.NullString
	)
	err := db.QueryRowContext(ctx, `SELECT amount_minor, currency, status FROM authorizations WHERE order_id = $1`, orderID).
		Scan(&amount, &currency, &a.Status)
	if errors.Is(err, sql.ErrNoRows) {
		return a, false, nil
	}
	a.AmountMinor, a.Currency = amount.Int64, currency.String
	return a, err == nil, err
}
