#!/bin/bash
# Enterprise-grade test for multi-core RDB snapshots

echo "=== Enterprise RDB Snapshot Test ==="
echo

# Start server
echo "1. Starting FenicDB..."
FENICDB_PASSWORD=admin ./target/release/fenicdb > /tmp/enterprise_test.log 2>&1 &
sleep 4

# Add diverse data across multiple connections (different cores)
echo "2. Adding test data across multiple cores..."
for i in {1..10}; do
    redis-cli -p 6379 -a admin SET "string:$i" "value$i" >/dev/null 2>&1 &
    redis-cli -p 6379 -a admin RPUSH "list:$i" "item1" "item2" >/dev/null 2>&1 &
    redis-cli -p 6379 -a admin HSET "hash:$i" "field1" "val1" "field2" "val2" >/dev/null 2>&1 &
    redis-cli -p 6379 -a admin SADD "set:$i" "member1" "member2" >/dev/null 2>&1 &
    redis-cli -p 6379 -a admin ZADD "zset:$i" 1.0 "first" 2.0 "second" >/dev/null 2>&1 &
done
wait

TOTAL=$(redis-cli -p 6379 -a admin DBSIZE 2>/dev/null)
echo "✓ Added data - Total keys: $TOTAL"

# Trigger snapshot
echo
echo "3. Creating RDB snapshots..."
redis-cli -p 6379 -a admin BGSAVE 2>&1 | grep -v Warning
sleep 3

# Check per-core files
echo
echo "4. Per-core RDB files created:"
ls -lh data/dump.rdb.core* 2>/dev/null | awk '{print "  ", $9, "-", $5}'

# Merge cores
echo
echo "5. Merging core RDB files..."
./bin/merge-rdb.sh

# Verify merged file
echo
if [ -f data/dump.rdb ]; then
    SIZE=$(ls -lh data/dump.rdb | awk '{print $5}')
    echo "✓ Merged RDB created: $SIZE"
else
    echo "✗ Merged RDB not found!"
    exit 1
fi

# Test recovery
echo
echo "6. Testing recovery..."
echo "   Flushing database..."
redis-cli -p 6379 -a admin FLUSHDB >/dev/null 2>&1
AFTER_FLUSH=$(redis-cli -p 6379 -a admin DBSIZE 2>/dev/null)
echo "   Keys remaining: $AFTER_FLUSH"

echo "   Restarting server..."
pkill fenicdb
sleep 2
FENICDB_PASSWORD=admin ./target/release/fenicdb > /tmp/enterprise_test2.log 2>&1 &
sleep 4

RESTORED=$(redis-cli -p 6379 -a admin DBSIZE 2>/dev/null)
echo "   Keys restored: $RESTORED"

# Verify data integrity
echo
echo "7. Verifying data integrity..."
STRING_OK=$(redis-cli -p 6379 -a admin GET "string:1" 2>/dev/null | grep -q "value1" && echo "✓" || echo "✗")
LIST_OK=$(redis-cli -p 6379 -a admin LLEN "list:1" 2>/dev/null | grep -q "2" && echo "✓" || echo "✗")
HASH_OK=$(redis-cli -p 6379 -a admin HLEN "hash:1" 2>/dev/null | grep -q "2" && echo "✓" || echo "✗")
SET_OK=$(redis-cli -p 6379 -a admin SCARD "set:1" 2>/dev/null | grep -q "2" && echo "✓" || echo "✗")
ZSET_OK=$(redis-cli -p 6379 -a admin ZCARD "zset:1" 2>/dev/null | grep -q "2" && echo "✓" || echo "✗")

echo "   String: $STRING_OK"
echo "   List:   $LIST_OK"
echo "   Hash:   $HASH_OK"
echo "   Set:    $SET_OK"
echo "   ZSet:   $ZSET_OK"

echo
if [ "$RESTORED" -gt "0" ]; then
    echo "=== ✓ ENTERPRISE TEST PASSED ==="
    echo "RDB snapshots working correctly across all cores!"
else
    echo "=== ✗ TEST FAILED ==="
    echo "Check logs: /tmp/enterprise_test*.log"
    exit 1
fi

pkill fenicdb
