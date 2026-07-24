#!/bin/bash
# Test single vs multi-threaded mode

echo "==================================="
echo " SINGLE THREAD MODE TEST"
echo "==================================="
pkill -9 -f fenicdb 2>/dev/null
sleep 1

FENICDB_THREADS=1 ./target/release/fenicdb > /tmp/single.log 2>&1 &
SINGLE_PID=$!
sleep 3

echo "Testing with 1 thread:"
redis-cli -p 6379 FLUSHALL > /dev/null
redis-cli -p 6379 SET test1 value1
echo -n "GET test1: "
redis-cli -p 6379 GET test1
redis-cli -p 6379 SET test2 value2  
echo -n "GET test2: "
redis-cli -p 6379 GET test2

kill -9 $SINGLE_PID 2>/dev/null
sleep 2

echo ""
echo "==================================="
echo " MULTI THREAD MODE TEST (32 cores)"
echo "==================================="

./target/release/fenicdb > /tmp/multi.log 2>&1 &
MULTI_PID=$!
sleep 3

echo "Testing with 32 threads:"
redis-cli -p 6379 FLUSHALL > /dev/null  
redis-cli -p 6379 SET test1 value1
echo -n "GET test1: "
redis-cli -p 6379 GET test1
redis-cli -p 6379 SET test2 value2
echo -n "GET test2: "
redis-cli -p 6379 GET test2

kill -9 $MULTI_PID 2>/dev/null
sleep 1

echo ""
echo "==================================="
echo " TEST COMPLETE"
echo "==================================="
