#!/bin/bash
# Test AOF Rewrite with RDB Preamble

echo "=== Testing AOF Rewrite with RDB Preamble ==="

# 1. Start FenicDB with AOF enabled
export FENICDB_AOF_ENABLED=true
export FENICDB_AOF_PATH=data/test_preamble.aof
export FENICDB_THREADS=1
rm -f data/test_preamble.aof

echo "Starting FenicDB..."
./target/release/fenicdb > /tmp/fenicdb_preamble.log 2>&1 &
PID=$!
sleep 2

# 2. Write data (Strings, Lists, Hashes)
echo "Writing initial data..."
redis-cli -p 6379 SET key1 value1
redis-cli -p 6379 RPUSH list1 item1 item2
redis-cli -p 6379 HSET hash1 field1 value1

# 3. Trigger Rewrite
echo "Triggering BGREWRITEAOF..."
redis-cli -p 6379 BGREWRITEAOF
sleep 3

# 4. Check file content (should start with REDIS)
if head -c 5 data/test_preamble.aof | grep -q "REDIS"; then
    echo "✅ SUCCESS: AOF file has RDB preamble"
else
    echo "❌ FAILURE: AOF file does not have RDB preamble"
    echo "First 20 bytes:"
    head -c 20 data/test_preamble.aof
    hexdump -C data/test_preamble.aof | head -2
fi

# 5. Write more data (should be appended as AOF commands)
echo "Writing more data (post-rewrite)..."
redis-cli -p 6379 SET key2 value2
sleep 2

# 6. Restart and verify data
echo "Restarting FenicDB..."
kill $PID
sleep 1
./target/release/fenicdb > /tmp/fenicdb_preamble_restart.log 2>&1 &
PID2=$!
sleep 2

# Check keys
echo "Verifying data..."
echo "Keys in DB:"
redis-cli -p 6379 KEYS "*"
echo "DB Info:"
redis-cli -p 6379 INFO

RES1=$(redis-cli -p 6379 GET key1)
if [[ "$RES1" == "value1" ]] || [[ "$RES1" == "\"value1\"" ]]; then
    echo "✅ SUCCESS: key1 restored (from RDB preamble)"
else
    echo "❌ FAILURE: key1 missing or wrong: $RES1"
fi

RES2=$(redis-cli -p 6379 GET key2)
if [[ "$RES2" == "value2" ]] || [[ "$RES2" == "\"value2\"" ]]; then
    echo "✅ SUCCESS: key2 restored (from AOF tail)"
else
    echo "❌ FAILURE: key2 missing or wrong: $RES2"
fi

RES3=$(redis-cli -p 6379 LRANGE list1 0 -1)
if [[ "$RES3" == *"item1"* ]]; then
    echo "✅ SUCCESS: list1 restored"
else
    echo "❌ FAILURE: list1 missing: $RES3"
fi

kill $PID2
echo "Test complete."
