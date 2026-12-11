#!/usr/bin/env bash
# Build the tsstore binary (if a Go toolchain is available) and run the
# acceptance self-test. All arguments are forwarded to scripts/selftest.py,
# e.g.:
#   scripts/run_checks.sh --output-dir verification/last-run
#   scripts/run_checks.sh --base-url http://127.0.0.1:8080
#   SKIP_BUILD=1 scripts/run_checks.sh --only big
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# Make the locally-installed toolchain usable in this sandbox if present.
if ! command -v go >/dev/null 2>&1 && [ -x /tmp/go-toolchain/go/bin/go ]; then
  export PATH="/tmp/go-toolchain/go/bin:$PATH"
fi

if [ "${SKIP_BUILD:-0}" != "1" ]; then
  if command -v go >/dev/null 2>&1; then
    echo "[run_checks] building bin/tsstore ..."
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
      go build -trimpath -ldflags="-s -w" -o "$ROOT/bin/tsstore" ./cmd/tsstore
  elif [ ! -x "$ROOT/bin/tsstore" ]; then
    echo "[run_checks] ERROR: no Go toolchain and no prebuilt bin/tsstore" >&2
    exit 2
  else
    echo "[run_checks] Go not found; using prebuilt bin/tsstore"
  fi
fi

chmod +x "$ROOT/bin/tsstore" 2>/dev/null || true
exec python3 "$ROOT/scripts/selftest.py" --binary "$ROOT/bin/tsstore" "$@"
