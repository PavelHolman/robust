#!/usr/bin/env bash
# Exercises two nodes sharing one Postgres. Requires: curl, jq.
set -euo pipefail
A=${A:-http://localhost:8080}
B=${B:-http://localhost:8081}
KEY=$(uuidgen)
BODY='{"customerId":"alice","currency":"EUR","lines":[{"sku":"KEYBOARD","quantity":1,"unitPriceCents":4999},{"sku":"MOUSE","quantity":2,"unitPriceCents":1999}]}'

echo "== Place an order on node A"
RESP=$(curl -s -X POST "$A/orders" -H "Idempotency-Key: $KEY" -H 'Content-Type: application/json' -d "$BODY")
echo "$RESP" | jq .
ID=$(echo "$RESP" | jq -r .orderId)

echo "== Retry the same request on node B → replayed, not re-executed"
curl -s -i -X POST "$B/orders" -H "Idempotency-Key: $KEY" -H 'Content-Type: application/json' -d "$BODY" | grep -iE '^HTTP|Idempotent-Replayed'

echo "== Same key, different body → 422"
curl -s -X POST "$B/orders" -H "Idempotency-Key: $KEY" -H 'Content-Type: application/json' \
  -d '{"customerId":"alice","currency":"EUR","lines":[{"sku":"MONITOR","quantity":1,"unitPriceCents":19900}]}' | jq -c .

echo "== Validation errors are accumulated"
curl -s -X POST "$A/orders" -H "Idempotency-Key: $(uuidgen)" -H 'Content-Type: application/json' \
  -d '{"customerId":"x","currency":"BTC","lines":[{"sku":"bad sku","quantity":0,"unitPriceCents":-1}]}' | jq -c '.errors'

echo "== Watch the saga live from node B (SSE), placed via node A"
timeout 60 curl -s -N "$B/orders/$ID/events" || true

echo "== Final state (events) vs projection (read model)"
curl -s "$A/orders/$ID" | jq '{status: .order.status, version: .order.version, projection: .projection.status, lag: .projectionLag}'

echo "== A declined payment (> 5000.00) compensates: refund + release stock + cancel"
DECLINE=$(curl -s -X POST "$A/orders" -H "Idempotency-Key: $(uuidgen)" -H 'Content-Type: application/json' \
  -d '{"customerId":"bob","currency":"EUR","lines":[{"sku":"MONITOR","quantity":2,"unitPriceCents":300000}]}' | jq -r .orderId)
timeout 60 curl -s -N "$A/orders/$DECLINE/events" || true

echo "== Rate limit: burst of 15 from one customer"
for i in $(seq 1 15); do
  curl -s -o /dev/null -w '%{http_code} ' -X POST "$B/orders" -H "Idempotency-Key: $(uuidgen)" -H 'Content-Type: application/json' \
    -d '{"customerId":"carol","currency":"EUR","lines":[{"sku":"MOUSE","quantity":1,"unitPriceCents":1999}]}'
done
echo

echo "== Who hosts what"
curl -s "$A/admin/node" | jq -c .
curl -s "$B/admin/node" | jq -c .
