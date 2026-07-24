#!/bin/bash

# Fair Benchmark Script for FenicDB
# This ensures data is written and read from the same connections/shards

echo "=========================================="
echo "FenicDB Fair Benchmark Test"
echo "=========================================="
echo ""

# Check if FenicDB is running
if ! nc -z 127.0.0.1 6379 2>/dev/null; then
    echo "ERROR: FenicDB is not running on port 6379"
    echo "Start it with: cargo run --release"
    exit 1
fi

echo "✓ FenicDB is running on port 6379"
echo ""

# Use a single pipeline that does both SET and GET in one run
# This ensures the same connections do both writes and reads

echo "Running fair benchmark (1:1 SET:GET ratio)..."
echo "This test does SET and GET operations in the same connections"
echo ""

taskset -c 4-7 memtier_benchmark \
    --server=127.0.0.1 \
    --port=6379 \
    --threads=4 \
    --clients=50 \
    --requests=100000 \
    --ratio=1:1 \
    --key-maximum=10000 \
    --key-pattern=S:S \
    --data-size=256 \
    --hide-histogram \
    --distinct-client-seed

echo ""
echo "=========================================="
echo "The above test is FAIR because:"
echo "1. Each connection does both writes AND reads"
echo "2. Keys are written before they're read (1:1 interleaved)"
echo "3. Same connections = same shards = actual hits"
echo "=========================================="
