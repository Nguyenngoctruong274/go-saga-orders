#!/bin/sh
# Drives a running stack end to end (make stack, then make smoke; CI runs
# it against docker compose): waits for the three daemons to be ready,
# places an order that must be confirmed and one that paymentd must
# decline, checks each daemon's metrics, and, if PROMETHEUS_URL is set,
# that Prometheus scrapes all three and loaded the alert rules.
#
# Needs curl and jq. Exits non-zero with the reason on the first failure.
set -eu

ORDERS_URL=${ORDERS_URL:-http://localhost:8080}
INVENTORY_URL=${INVENTORY_URL:-http://localhost:8081}
PAYMENT_URL=${PAYMENT_URL:-http://localhost:8082}
PROMETHEUS_URL=${PROMETHEUS_URL:-}
WAIT=${WAIT:-90}

fail() { echo "smoke: FAIL: $*" >&2; exit 1; }
say() { echo "smoke: $*"; }

# until <seconds> <description> <command...>: retry the command once a
# second until it succeeds.
until_ok() {
  limit=$1 what=$2; shift 2
  i=0
  while ! "$@" >/dev/null 2>&1; do
    i=$((i + 1))
    [ "$i" -lt "$limit" ] || fail "$what (after ${limit}s)"
    sleep 1
  done
}

for url in "$ORDERS_URL" "$INVENTORY_URL" "$PAYMENT_URL"; do
  until_ok "$WAIT" "$url/readyz" curl -fsS "$url/readyz"
done
say "all three daemons ready"

# place <customer> <unit price>: prints the new order's id.
place() {
  curl -fsS -X POST "$ORDERS_URL/v1/orders" \
    -H 'Content-Type: application/json' -H "Idempotency-Key: smoke-$1-$$" \
    -d "{\"customer_id\":\"$1\",\"currency\":\"VND\",\"items\":[{\"sku\":\"TEA-1\",\"quantity\":2,\"unit_price_minor\":$2}]}" |
    jq -er .id
}

status_is() { [ "$(curl -fsS "$ORDERS_URL/v1/orders/$1" | jq -r .status)" = "$2" ]; }

ok=$(place smoke-ok 45000) || fail "placing an order"
# Over paymentd's default limit of 10,000,000: declined, stock released.
big=$(place smoke-big 6000000) || fail "placing a large order"
say "placed $ok and $big"

until_ok 30 "order $ok confirmed" status_is "$ok" confirmed
until_ok 30 "order $big rejected" status_is "$big" rejected
say "orders settled: $ok confirmed, $big rejected"

# In orchestration mode the order carries its saga's timeline.
if curl -fsS "$ORDERS_URL/v1/orders/$ok" | jq -e '.saga' >/dev/null; then
  curl -fsS "$ORDERS_URL/v1/orders/$ok" | jq -e '[.saga.timeline[].kind] | index("completed")' >/dev/null ||
    fail "the confirmed order's timeline does not end completed"
  curl -fsS "$ORDERS_URL/v1/orders/$big" | jq -e '.saga.steps[0].status == "compensated"' >/dev/null ||
    fail "the declined order's reservation was not compensated"
  say "timelines show the confirmation and the compensation"
fi

has_metric() { curl -fsS "$1/metrics" | grep -q "^$2"; }
has_metric "$ORDERS_URL" 'http_requests_total{route="POST /v1/orders",code="201"}' || fail "ordersd metrics"
has_metric "$INVENTORY_URL" 'participant_messages_total{type="inventory.reserve",outcome="succeeded"}' || fail "inventoryd metrics"
has_metric "$PAYMENT_URL" 'participant_messages_total{type="payment.authorize",outcome="failed"}' || fail "paymentd metrics"
say "metrics count what happened"

if [ -n "$PROMETHEUS_URL" ]; then
  targets_up() {
    [ "$(curl -fsS "$PROMETHEUS_URL/api/v1/query?query=sum(up%7Bjob%3D~%22ordersd%7Cinventoryd%7Cpaymentd%22%7D)" |
      jq -r '.data.result[0].value[1]')" = "3" ]
  }
  until_ok 60 "Prometheus scraping the three daemons" targets_up
  rules=$(curl -fsS "$PROMETHEUS_URL/api/v1/rules" | jq '[.data.groups[].rules[]] | length')
  [ "$rules" -ge 12 ] || fail "Prometheus loaded $rules alert rules"
  say "Prometheus scrapes all three and has $rules alert rules"
fi
say "OK"
