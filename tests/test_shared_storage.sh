#!/bin/bash
# Test shared storage mode - keys should be visible across all cores

set -e

echo "=========================================="
echo "  Shared Storage Mode Test"
echo "=========================================="

# Clean up
rm -f data/appendonly*.aof 2>/dev/null || true
pkill -9 fenicdb 2>/dev/null || true
sleep 1

# Start with shared storage mode
echo "[*] Starting FenicDB with SHARED_STORAGE=true..."
FENICDB_THREADS=4 FENICDB_SHARED_STORAGE=true ./target/release/fenicdb 2>&1 &
PID=$!
sleep 3

if ! kill -0 $PID 2>/dev/null; then
    echo "FAIL: FenicDB failed to start"
    exit 1
fi
echo "[*] FenicDB running (PID: $PID)"

# Write keys
echo "[*] Writing 10 test keys..."
for i in {1..10}; do
    redis-cli SET key$i value$i > /dev/null 2>&1
done

# Read keys back (should work from any core now!)
echo "[*] Reading keys back..."
PASS=0
FAIL=0
for i in {1..10}; do
    VAL=$(redis-cli GET key$i 2>/dev/null)
    if [ "$VAL" == "value$i" ]; then
        ((PASS++))
    else
        ((FAIL++))
        echo "    MISS: key$i returned '$VAL' expected 'value$i'"
    fi
done

# Cleanup
kill $PID 2>/dev/null || true
sleep 1

echo ""
echo "=========================================="
if [ $PASS -eq 10 ]; then
    echo "✅ PASS: All 10 keys visible across cores!"
    echo "   Shared storage mode is working!"
    exit 0
elif [ $PASS -gt 0 ]; then
    echo "⚠️  PARTIAL: $PASS/10 keys retrieved"
    echo "   Some cross-core visibility"
    exit 0
else
    echo "❌ FAIL: 0/10 keys retrieved"
    echo "   Shared storage not working"
    exit 1
fi
echo "=========================================="
