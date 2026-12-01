package e2e

import (
	"context"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/metrics"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/order"
)

// value returns the value of series in reg's exposition, "" if absent.
func value(t *testing.T, reg *metrics.Registry, series string) string {
	t.Helper()
	var b strings.Builder
	if err := reg.Write(context.Background(), &b); err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(b.String(), "\n") {
		if v, ok := strings.CutPrefix(line, series+" "); ok {
			return v
		}
	}
	return ""
}

// TestMetricsTellWhatHappened runs one confirmed, one declined and one
// out-of-stock order and reads the story back from the three services'
// metrics.
func TestMetricsTellWhatHappened(t *testing.T) {
	s := start(t, map[string]int{"TEA": 3})
	ids := []string{
		s.place(t, "ok", order.Item{SKU: "TEA", Quantity: 1, UnitPriceMinor: 10_000}).ID,
		s.place(t, "rich", order.Item{SKU: "TEA", Quantity: 1, UnitPriceMinor: paymentLimit + 1}).ID,
		s.place(t, "greedy", order.Item{SKU: "TEA", Quantity: 5, UnitPriceMinor: 10}).ID,
	}
	for _, id := range ids {
		s.settled(t, id)
	}
	for deadline := time.Now().Add(5 * time.Second); value(t, s.ordersMetrics, "outbox_backlog") != "0"; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("outbox never drained")
		}
	}

	for reg, want := range map[*metrics.Registry]map[string]string{
		s.ordersMetrics: {
			`saga_started_total`:                                                       "3",
			`saga_finished_total{state="completed"}`:                                   "1",
			`saga_finished_total{state="compensated"}`:                                 "2",
			`saga_duration_seconds_count{state="completed"}`:                           "1",
			`saga_replies_total{step="reserve",kind="action",outcome="succeeded"}`:     "2",
			`saga_replies_total{step="reserve",kind="compensate",outcome="succeeded"}`: "1",
			`saga_replies_total{step="reserve",kind="action",outcome="failed"}`:        "1",
			`saga_replies_total{step="pay",kind="action",outcome="failed"}`:            "1",
			`saga_failed`:    "0",
			`saga_in_flight`: "0",
		},
		s.inventoryMetrics: {
			`participant_messages_total{type="inventory.reserve",outcome="succeeded"}`: "2",
			`participant_messages_total{type="inventory.reserve",outcome="failed"}`:    "1",
			`participant_messages_total{type="inventory.release",outcome="succeeded"}`: "1",
		},
		s.paymentMetrics: {
			`participant_messages_total{type="payment.authorize",outcome="succeeded"}`: "1",
			`participant_messages_total{type="payment.authorize",outcome="failed"}`:    "1",
		},
	} {
		for series, v := range want {
			if got := value(t, reg, series); got != v {
				t.Errorf("%s = %q, want %s", series, got, v)
			}
		}
	}
}

// TestAlertsUseExportedMetrics keeps deploy/prometheus/alerts.yml honest:
// every metric an alert reads must be one a daemon exports, or the alert
// silently never fires.
func TestAlertsUseExportedMetrics(t *testing.T) {
	s := start(t, nil)
	s.api(t) // registers the HTTP metrics on ordersd's registry
	exported := map[string]bool{"up": true}
	for _, reg := range []*metrics.Registry{s.ordersMetrics, s.inventoryMetrics, s.paymentMetrics} {
		for _, n := range reg.Names() {
			exported[n] = true
		}
	}
	rules, err := os.ReadFile("../../deploy/prometheus/alerts.yml")
	if err != nil {
		t.Fatal(err)
	}
	var exprs []string
	lines := strings.Split(string(rules), "\n")
	for i := 0; i < len(lines); i++ {
		rest, ok := strings.CutPrefix(strings.TrimSpace(lines[i]), "expr:")
		if !ok {
			continue
		}
		expr := rest
		// Folded expressions continue on the more indented lines below.
		indent := len(lines[i]) - len(strings.TrimLeft(lines[i], " "))
		for i+1 < len(lines) && len(lines[i+1])-len(strings.TrimLeft(lines[i+1], " ")) > indent {
			i++
			expr += " " + strings.TrimSpace(lines[i])
		}
		exprs = append(exprs, expr)
	}
	if len(exprs) < 10 {
		t.Fatalf("found %d alert expressions", len(exprs))
	}
	ident := regexp.MustCompile(`\b(up|(?:saga|outbox|kafka|http|participant|process|go)_[a-z_]+)\b`)
	for _, expr := range exprs {
		names := ident.FindAllString(expr, -1)
		if len(names) == 0 {
			t.Errorf("alert %q reads no metric", expr)
		}
		for _, n := range names {
			for _, suffix := range []string{"_bucket", "_sum", "_count"} {
				if base, ok := strings.CutSuffix(n, suffix); ok && exported[base] {
					n = base
				}
			}
			if !exported[n] {
				t.Errorf("alert %q reads %s, which no daemon exports", expr, n)
			}
		}
	}
}
