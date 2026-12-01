// Package inventory is inventoryd's domain: stock levels and the
// reservations the order saga makes and releases. Its handlers run inside
// the participant runtime's transaction (internal/participant), so a
// reservation and the record that the command was handled commit
// together.
package inventory

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/participant"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrate brings inventoryd's database up to date.
func Migrate(ctx context.Context, db *sql.DB) error {
	return postgres.ApplyMigrations(ctx, db, migrations)
}

// Handlers are inventoryd's command handlers.
func Handlers() map[string]participant.Handler {
	return map[string]participant.Handler{
		message.InventoryReserve: reserve,
		message.InventoryRelease: release,
	}
}

// reserve holds stock for every line of an order, or for none.
//
// Rows are locked in SKU order, so two orders sharing SKUs lock them in
// the same order and cannot deadlock. A reserve for an order already
// holding stock succeeds without holding more: it is the retry of an
// attempt whose reply was lost or late, and the stock it asked for is
// already held. A reserve for an order whose release came first (the
// orchestrator gave up on it and compensated) is refused, or the stock
// would be held forever.
func reserve(ctx context.Context, tx *sql.Tx, cmd message.Envelope) (participant.Result, error) {
	var p message.ReservePayload
	if err := cmd.DecodePayload(&p); err != nil {
		return participant.Failed(err.Error()), nil
	}
	if err := lockOrder(ctx, tx, p.OrderID); err != nil {
		return participant.Result{}, err
	}
	var released bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM released_orders WHERE order_id = $1)`, p.OrderID).Scan(&released); err != nil {
		return participant.Result{}, err
	}
	if released {
		return participant.Failed("order " + p.OrderID + " was already released"), nil
	}
	var held int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM reservations WHERE order_id = $1 AND status = 'held'`, p.OrderID).Scan(&held); err != nil {
		return participant.Result{}, err
	}
	if held > 0 {
		return participant.Succeeded("reservation " + p.OrderID), nil
	}

	items := mergeLines(p.Items)
	var short []string
	for _, it := range items {
		var onHand, reserved int
		err := tx.QueryRowContext(ctx, `SELECT on_hand, reserved FROM stock WHERE sku = $1 FOR UPDATE`, it.SKU).Scan(&onHand, &reserved)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			short = append(short, it.SKU+" (unknown)")
		case err != nil:
			return participant.Result{}, err
		case onHand-reserved < it.Quantity:
			short = append(short, fmt.Sprintf("%s (%d available, %d asked)", it.SKU, onHand-reserved, it.Quantity))
		}
	}
	if len(short) > 0 {
		// Nothing was written: the locks are released with the
		// transaction and the order holds nothing.
		return participant.Failed("out of stock: " + strings.Join(short, ", ")), nil
	}
	for _, it := range items {
		if _, err := tx.ExecContext(ctx, `UPDATE stock SET reserved = reserved + $2 WHERE sku = $1`, it.SKU, it.Quantity); err != nil {
			return participant.Result{}, err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO reservations (order_id, sku, quantity, status) VALUES ($1, $2, $3, 'held')`,
			p.OrderID, it.SKU, it.Quantity); err != nil {
			return participant.Result{}, err
		}
	}
	return participant.Succeeded("reservation " + p.OrderID), nil
}

// release gives back what an order holds. It succeeds when there is
// nothing to give back, because the compensation runs whenever the
// reserve's outcome is unknown; and it leaves a tombstone so a reserve
// still on its way is refused when it arrives.
func release(ctx context.Context, tx *sql.Tx, cmd message.Envelope) (participant.Result, error) {
	var p message.ReleasePayload
	if err := cmd.DecodePayload(&p); err != nil {
		return participant.Failed(err.Error()), nil
	}
	if err := lockOrder(ctx, tx, p.OrderID); err != nil {
		return participant.Result{}, err
	}
	rows, err := tx.QueryContext(ctx, `
		UPDATE reservations SET status = 'released', released_at = now()
		WHERE order_id = $1 AND status = 'held' RETURNING sku, quantity`, p.OrderID)
	if err != nil {
		return participant.Result{}, err
	}
	type line struct {
		sku string
		qty int
	}
	var freed []line
	for rows.Next() {
		var l line
		if err := rows.Scan(&l.sku, &l.qty); err != nil {
			rows.Close()
			return participant.Result{}, err
		}
		freed = append(freed, l)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return participant.Result{}, err
	}
	sort.Slice(freed, func(i, j int) bool { return freed[i].sku < freed[j].sku })
	for _, l := range freed {
		if _, err := tx.ExecContext(ctx, `UPDATE stock SET reserved = reserved - $2 WHERE sku = $1`, l.sku, l.qty); err != nil {
			return participant.Result{}, err
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO released_orders (order_id) VALUES ($1) ON CONFLICT DO NOTHING`, p.OrderID); err != nil {
		return participant.Result{}, err
	}
	return participant.Succeeded(fmt.Sprintf("released %d lines of %s", len(freed), p.OrderID)), nil
}

// lockOrder serialises the commands of one order for the rest of the
// transaction. Without it a release could commit its tombstone between a
// reserve's check for one and the reserve's writes, and the stock would
// stay held for an order that was given up.
func lockOrder(ctx context.Context, tx *sql.Tx, orderID string) error {
	_, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('inventory:' || $1, 0))`, orderID)
	return err
}

// mergeLines sums quantities per SKU and sorts by SKU, the lock order.
func mergeLines(in []message.Item) []message.Item {
	sum := map[string]int{}
	for _, it := range in {
		sum[it.SKU] += it.Quantity
	}
	out := make([]message.Item, 0, len(sum))
	for sku, q := range sum {
		out = append(out, message.Item{SKU: sku, Quantity: q})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SKU < out[j].SKU })
	return out
}

// Restock sets the stock on hand of skus, adding SKUs not known yet. It
// refuses a level below what is reserved.
func Restock(ctx context.Context, db *sql.DB, levels map[string]int) error {
	skus := make([]string, 0, len(levels))
	for sku := range levels {
		skus = append(skus, sku)
	}
	sort.Strings(skus)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, sku := range skus {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO stock (sku, on_hand) VALUES ($1, $2)
			ON CONFLICT (sku) DO UPDATE SET on_hand = EXCLUDED.on_hand`, sku, levels[sku]); err != nil {
			return fmt.Errorf("restock %s: %w", sku, err)
		}
	}
	return tx.Commit()
}

// Level is one SKU's stock.
type Level struct {
	OnHand, Reserved int
}

// Levels returns the stock of every SKU.
func Levels(ctx context.Context, db *sql.DB) (map[string]Level, error) {
	rows, err := db.QueryContext(ctx, `SELECT sku, on_hand, reserved FROM stock`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]Level{}
	for rows.Next() {
		var (
			sku string
			l   Level
		)
		if err := rows.Scan(&sku, &l.OnHand, &l.Reserved); err != nil {
			return nil, err
		}
		out[sku] = l
	}
	return out, rows.Err()
}
