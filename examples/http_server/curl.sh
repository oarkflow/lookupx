#!/usr/bin/env bash
# Walkthrough against a running LookupX server (see README.md here).
set -euo pipefail

BASE="${LOOKUPX_URL:-http://127.0.0.1:8089}"
AUTH=()
if [[ -n "${LOOKUPX_API_KEY:-}" ]]; then
  AUTH=(-H "X-API-Key: ${LOOKUPX_API_KEY}")
fi

echo "== indexes =="
curl -fsS "${AUTH[@]}" "$BASE/v1/indexes"
echo

echo "== upsert documents =="
curl -fsS "${AUTH[@]}" -X PUT "$BASE/v1/indexes/products/docs/p1" \
  -H 'Content-Type: application/json' \
  -d '{"sku":"KB-100","title":"Wireless mechanical keyboard","description":"Hot-swappable switches, bluetooth and USB-C","category":"keyboards","price":89}'
echo
curl -fsS "${AUTH[@]}" -X PUT "$BASE/v1/indexes/products/docs/p3" \
  -H 'Content-Type: application/json' \
  -d '{"sku":"MS-100","title":"Wireless ergonomic mouse","description":"Vertical wireless mouse","category":"mice","price":49}'
echo

echo "== search: title contains 'wireless' =="
curl -fsS "${AUTH[@]}" -X POST "$BASE/v1/indexes/products/search" \
  -H 'Content-Type: application/json' \
  -d '{"type":"term","field":"title","value":"wireless","with_docs":true,"facets":["category"],"limit":10}'
echo

echo "== lookup by sku =="
curl -fsS "${AUTH[@]}" "$BASE/v1/indexes/products/lookup?sku=KB-100"
echo

echo "== stats =="
curl -fsS "${AUTH[@]}" "$BASE/v1/indexes/products/stats"
echo
