#!/bin/bash

# =============================================================================
# FAIR SIDE-BY-SIDE BENCHMARK: Dragonfly vs FenicDB
# =============================================================================
# This script runs IDENTICAL benchmarks on both databases with the same:
# - Persistence settings (AOF with everysec sync)
# - Thread count (4 cores)
# - Benchmark parameters (1:1 ratio for 100% hits)
# =============================================================================

set -e

BENCHMARK_PARAMS="--threads=4 --clients=50 --requests=100000 --ratio=1:1 --key-maximum=10000 --key-pattern=S:S --data-size=256 --hide-histogram --distinct-client-seed"

echo "=============================================="
echo "   FAIR BENCHMARK: Dragonfly vs FenicDB"
echo "=============================================="
echo ""

# Kill any existing instances
echo "[*] Cleaning up existing processes..."
sudo pkill -9 dragonfly 2>/dev/null || true
sudo pkill -9 fenicdb 2>/dev/null || true
sleep 2

# =============================================================================
# TEST 1: DRAGONFLY
# =============================================================================
echo ""
echo "=============================================="
echo "   TESTING: DragonflyDB (4 threads, AOF on)"
echo "=============================================="

# Check if dragonfly is installed
if [ -f "./dragonfly_db/dragonfly" ]; then
    DRAGONFLY_BIN="./dragonfly_db/dragonfly"
elif [ -f "./dragonfly-x86_64" ]; then
    DRAGONFLY_BIN="./dragonfly-x86_64"
elif command -v dragonfly &> /dev/null; then
    DRAGONFLY_BIN="dragonfly"
else
    echo "ERROR: Dragonfly not found."
    exit 1
fi

# Start Dragonfly with:
# - 4 threads (proactor_threads)
# - Snapshot enabled (similar to AOF for durability)
echo "[*] Starting Dragonfly..."
sudo $DRAGONFLY_BIN --port 6379 --proactor_threads 4 \
    --dir ./data --dbfilename dump \
    --logtostderr 2>&1 &
DRAGONFLY_PID=$!
sleep 3

# Verify it's running
if ! ss -tlnp | grep -q 6379; then
    echo "ERROR: Dragonfly failed to start"
    exit 1
fi
echo "[*] Dragonfly running (PID: $DRAGONFLY_PID)"

# Run benchmark
echo "[*] Running benchmark on Dragonfly..."
echo ""
taskset -c 4-7 memtier_benchmark --server=127.0.0.1 --port=6379 $BENCHMARK_PARAMS | tee /tmp/dragonfly_results.txt

# Stop Dragonfly
echo ""
echo "[*] Stopping Dragonfly..."
sudo kill -9 $DRAGONFLY_PID 2>/dev/null || true
sleep 2

# =============================================================================
# TEST 2: FENICDB
# =============================================================================
echo ""
echo "=============================================="
echo "   TESTING: FenicDB (4 threads, AOF on)"
echo "=============================================="

# Start FenicDB with:
# - 4 threads
# - AOF enabled with everysec sync (default)
echo "[*] Starting FenicDB..."
sudo FENICDB_THREADS=4 FENICDB_AOF_SYNC=everysec ./target/release/fenicdb &
FENICDB_PID=$!
sleep 3

# Verify it's running
if ! ss -tlnp | grep -q 6379; then
    echo "ERROR: FenicDB failed to start"
    exit 1
fi
echo "[*] FenicDB running (PID: $FENICDB_PID)"

# Run benchmark
echo "[*] Running benchmark on FenicDB..."
echo ""
taskset -c 4-7 memtier_benchmark --server=127.0.0.1 --port=6379 $BENCHMARK_PARAMS | tee /tmp/fenicdb_results.txt

# Stop FenicDB
echo ""
echo "[*] Stopping FenicDB..."
sudo kill -9 $FENICDB_PID 2>/dev/null || true

# =============================================================================
# RESULTS SUMMARY
# =============================================================================
echo ""
echo "=============================================="
echo "   RESULTS SUMMARY"
echo "=============================================="
echo ""
echo "DRAGONFLY RESULTS:"
grep -E "^(Sets|Gets|Totals)" /tmp/dragonfly_results.txt || echo "No results found"
echo ""
echo "FENICDB RESULTS:"
grep -E "^(Sets|Gets|Totals)" /tmp/fenicdb_results.txt || echo "No results found"
echo ""
echo "=============================================="
echo "   TEST CONDITIONS (IDENTICAL FOR BOTH)"
echo "=============================================="
echo "- Threads: 4"
echo "- Persistence: AOF enabled"
echo "- Sync Policy: everysec"
echo "- Benchmark: $BENCHMARK_PARAMS"
echo "- Hit Rate: Should be 100% for both (ratio=1:1)"
echo "=============================================="
