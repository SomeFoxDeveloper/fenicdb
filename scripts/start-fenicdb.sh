#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."

echo "=== FenicDB Start Script ==="

if [ ! -f target/release/fenicdb ]; then
  echo "Building FenicDB..."
  cargo build --release
fi

echo "Binary info:"
ls -lh target/release/fenicdb

echo ""
echo "Starting server..."
# Set FENICDB_PASSWORD in your environment instead of hardcoding it.
FENICDB_DASHBOARD_MODE="${FENICDB_DASHBOARD_MODE:-true}" \
FENICDB_BIND="${FENICDB_BIND:-127.0.0.1}" \
./target/release/fenicdb > /tmp/fenicdb.log 2>&1 &

echo "PID: $!"
sleep 4

echo ""
echo "Testing endpoints..."
echo "/health:"
curl -s "http://127.0.0.1:8081/health" || true
echo ""
echo "Server log: /tmp/fenicdb.log"
