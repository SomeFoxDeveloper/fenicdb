#!/bin/bash
# Comprehensive test for all data types

echo "=== Testing Multi-Type RDB Snapshots ==="
echo

# Restart server
pkill -9 fenicdb 2>/dev/null
rm -f data/dump.rdb data/appendonly.aof
sleep 1
FENICDB_PASSWORD=admin ./target/release/fenicdb > /tmp/fenicdb_multitype.log 2>&1 &
sleep 3

echo "1. Adding test data for all types..."
redis-cli -p 6379 -a admin SET mystring "Hello World" >/dev/null 2>&1
redis-cli -p 6379 -a admin RPUSH mylist "item1" "item2" "item3" >/dev/null 2>&1
redis-cli -p 6379 -a admin HSET myhash field1 "value1" field2 "value2" >/dev/null 2>&1
redis-cli -p 6379 -a admin SADD myset "member1" "member2" "member3" >/dev/null 2>&1
redis-cli -p 6379 -a admin ZADD myzset 1.0 "first" 2.0 "second" 3.0 "third" >/dev/null 2>&1 
echo "✓ Added 5 keys (String, List, Hash, Set, SortedSet)"

echo
echo "2. Creating RDB snapshot..."
redis-cli -p 6379 -a admin SAVE 2>&1 | grep -v "Warning"

echo
echo "3. Verifying RDB file..."
ls -lh data/dump.rdb | awk '{print "RDB file:", $5}'

echo
echo "4. Checking current data..."
echo "String: $(redis-cli -p 6379 -a admin GET mystring 2>/dev/null)"
echo "List length: $(redis-cli -p 6379 -a admin LLEN mylist 2>/dev/null)"
echo "Hash fields: $(redis-cli -p 6379 -a admin HLEN myhash 2>/dev/null)"
echo "Set members: $(redis-cli -p 6379 -a admin SCARD myset 2>/dev/null)"
echo "ZSet members: $(redis-cli -p 6379 -a admin ZCARD myzset 2>/dev/null)"

echo
echo  "5. Flushing database..."
redis-cli -p 6379 -a admin FLUSHDB >/dev/null 2>&1
echo "Keys remaining: $(redis-cli -p 6379 -a admin DBSIZE 2>/dev/null)"

echo
echo "6. Restarting server to load from RDB..."
pkill fenicdb
sleep 2
FENICDB_PASSWORD=admin ./target/release/fenicdb > /tmp/fenicdb_restore2.log 2>&1 &
sleep 3

echo  
echo "7. Verifying restored data..."
echo "String: $(redis-cli -p 6379 -a admin GET mystring 2>/dev/null)"
echo "List length: $(redis-cli -p 6379 -a admin LLEN mylist 2>/dev/null)"
echo "Hash fields: $(redis-cli -p 6379 -a admin HLEN myhash 2>/dev/null)"
echo "Set members: $(redis-cli -p 6379 -a admin SCARD myset 2>/dev/null)"
echo "ZSet members: $(redis-cli -p 6379 -a admin ZCARD myzset 2>/dev/null)"
echo "Total keys: $(redis-cli -p 6379 -a admin DBSIZE 2>/dev/null)"

echo
echo "=== Test Complete ===" 
