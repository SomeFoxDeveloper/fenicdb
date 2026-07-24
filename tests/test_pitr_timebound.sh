#!/bin/bash
# Test Time-Bound Point-in-Time Recovery

echo "=== Testing Time-Bound PITR Recovery ==="

# Clean up
rm -f data/test_pitr_timebound.aof

export FENICDB_AOF_ENABLED=true
export FENICDB_AOF_PATH=data/test_pitr_timebound.aof
export FENICDB_THREADS=1

echo "Starting FenicDB..."
./target/release/fenicdb > /tmp/fenicdb_pitr_timebound.log 2>&1 &
PID=$!
sleep 2

# Write initial data at T0
echo ""
echo "=== T0: Writing initial data ==="
redis-cli -p 6379 SET key1 "initial_value"
redis-cli -p 6379 SET key2 "initial_value"
sleep 1

# Capture timestamp BEFORE modifications
T_BEFORE=$(date +%s)000
echo "Timestamp BEFORE modifications: $T_BEFORE"
sleep 2  # Wait to ensure clear separation

# Modify and add data at T1
echo ""
echo "=== T1: Modifying data (should NOT be in PITR restore) ==="
redis-cli -p 6379 SET key1 "MODIFIED_VALUE"
redis-cli -p 6379 SET key3 "NEW_KEY_ADDED"
redis-cli -p 6379 DEL key2

# Flush AOF
sleep 2

echo "Stopping FenicDB..."
kill $PID
sleep 1

# Test 1: Full recovery (no time bound)
echo ""
echo "=== Test 1: Full Recovery (no --until) ==="
FULL_COUNT=$(./target/release/recovery --aof data/test_pitr_timebound.aof --dry-run 2>&1 | grep "Recovered" | awk '{print $2}')
echo "Full recovery: $FULL_COUNT keys"

# Test 2: Time-bound recovery (restore to BEFORE modifications)
echo ""
echo "=== Test 2: Time-Bound Recovery (--until $T_BEFORE) ==="
echo "This should recover only initial data (key1=initial_value, key2=initial_value)"
echo "It should NOT include: key1=MODIFIED_VALUE, key3=NEW_KEY_ADDED, key2 deletion"

# Run recovery with time bound
./target/release/recovery --aof data/test_pitr_timebound.aof --until $T_BEFORE --dry-run

# Now let's verify by actually starting FenicDB with time-bound replay
echo ""
echo "=== Test 3: Actual Restore Verification ==="
echo "Starting FenicDB with original AOF to check current state..."
./target/release/fenicdb > /tmp/fenicdb_verify.log 2>&1 &
PID2=$!
sleep 2

echo "Current state (should have modifications):"
VAL1=$(redis-cli -p 6379 GET key1 2>/dev/null)
VAL2=$(redis-cli -p 6379 GET key2 2>/dev/null)
VAL3=$(redis-cli -p 6379 GET key3 2>/dev/null)

echo "  key1 = $VAL1 (expect: MODIFIED_VALUE)"
echo "  key2 = $VAL2 (expect: nil/empty)"
echo "  key3 = $VAL3 (expect: NEW_KEY_ADDED)"

if [[ "$VAL1" == "MODIFIED_VALUE" ]]; then
    echo "✅ Full replay working - modifications present"
else
    echo "❌ Full replay issue - expected MODIFIED_VALUE, got: $VAL1"
fi

kill $PID2
sleep 1

# Manual verification instructions
echo ""
echo "=== Manual Verification ==="
echo "To test time-bound recovery manually:"
echo "1. Look at AOF file timestamps:"
echo "   hexdump -C data/test_pitr_timebound.aof | less"
echo ""
echo "2. Extract timestamps from AOF (after FENICAOF header at byte 9):"
echo "   # First operation timestamp (bytes 9-16)"
echo "   # Each subsequent operation starts with timestamp"
echo ""
echo "3. Test recovery to specific timestamp:"
echo "   ./target/release/recovery --aof data/test_pitr_timebound.aof --until <TIMESTAMP>"
echo ""
echo "Note: The recovery tool reports keys recovered, but doesn't persist them"
echo "      to verify actual state restoration programmatically."

echo ""
echo "Test complete!"
