#!/bin/bash
# Quick test script for FenicDB

echo "Starting FenicDB..."
./target/release/fenicdb > /tmp/fenicdb_test.log 2>&1 &
FENICDB_PID=$!
sleep 2

echo "Testing connection..."
redis-cli -p 6379 PING || { echo "❌ Connection failed"; kill $FENICDB_PID; exit 1; }
echo "✅ Connection works!"

echo "Testing SET/GET..."
redis-cli -p 6379 SET test_key "test_value" > /dev/null
RESULT=$(redis-cli -p 6379 GET test_key)
if [ "$RESULT" = "test_value" ]; then
    echo "✅ SET/GET works!"
else
    echo "❌ SET/GET failed"
fi

echo "Testing metrics..."
curl -s http://localhost:9091/metrics | grep -q "fenicdb" && echo "✅ Metrics work!" || echo "❌ Metrics failed"

echo "Testing PITR..."
./venv/bin/python3 tests/pitr/run_all.py > /dev/null 2>&1 && echo "✅ PITR tests pass!" || echo "❌ PITR tests failed"

echo "Stopping FenicDB..."
kill $FENICDB_PID
sleep 1

echo ""
echo "======================================"
echo " ✅ All tests complete!"
echo "======================================"
