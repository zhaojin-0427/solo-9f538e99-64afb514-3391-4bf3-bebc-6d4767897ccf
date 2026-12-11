#!/usr/bin/env bash
# End-to-end curl walkthrough of the tsstore HTTP API.
# Usage: samples/curl_demo.sh [base-url]
set -euo pipefail
BASE="${1:-http://127.0.0.1:8080}"
BOLD="\033[1m"; OFF="\033[0m"
say() { echo -e "\n${BOLD}== $* ==${OFF}"; }

say "health"
curl -fsS "$BASE/health"; echo

say "atomic batch write (order idempotent key)"
curl -fsS -X POST "$BASE/api/v1/orders" -H 'Content-Type: application/json' \
  --data @samples/write_batch.json; echo

say "replay same order (idempotent, same seq)"
curl -fsS -X POST "$BASE/api/v1/orders" -H 'Content-Type: application/json' \
  --data @samples/write_batch.json; echo

say "query closed interval, ascending JSON"
curl -fsS "$BASE/api/v1/points?metric=cabinet-01.temperature&start=1796948560000&end=1796948563000"; echo

say "stream as NDJSON"
curl -fsS "$BASE/api/v1/points?metric=cabinet-01.temperature&start=0&end=9999999999999&format=ndjson"

say "aligned 60s buckets (count/min/max/exact sum)"
curl -fsS "$BASE/api/v1/buckets?metric=cabinet-01.temperature&start=1796948560000&end=1796948563000&step=60000"; echo

say "open snapshot"
SNAP=$(curl -fsS -X POST "$BASE/api/v1/snapshots" -H 'Content-Type: application/json' -d '{}')
echo "$SNAP"
SID=$(printf '%s' "$SNAP" | python3 -c 'import sys,json;print(json.load(sys.stdin)["id"])')

say "erase an inaccurate closed segment"
curl -fsS -X POST "$BASE/api/v1/erase" -H 'Content-Type: application/json' \
  --data @samples/erase_range.json; echo

say "read the pinned snapshot (unchanged by erase)"
curl -fsS "$BASE/api/v1/snapshots/$SID/points?metric=cabinet-01.temperature&start=0&end=9999999999999"; echo

say "compact (volume reclaimed; snapshot stays queryable)"
curl -fsS -X POST "$BASE/api/v1/compact"; echo

say "close snapshot"
curl -fsS -X POST "$BASE/api/v1/snapshots/$SID/close"; echo

say "sequence + volume + RSS"
curl -fsS "$BASE/api/v1/stats"; echo

say "unknown snapshot -> 404"
curl -s -o /dev/null -w "HTTP %{http_code}\n" "$BASE/api/v1/snapshots/999999"
