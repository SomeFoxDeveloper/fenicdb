#!/bin/bash
# FenicDB Load Testing Script
# Uses redis-benchmark for comprehensive performance testing

set -e

FENICDB_HOST="${FENICDB_HOST:-127.0.0.1}"
FENICDB_PORT="${FENICDB_PORT:-6379}"
PASSWORD="${FENICDB_PASSWORD:-admin pass}"
CLIENTS="${FENICDB_CLIENTS:-100}"
REQUESTS="${FENICDB_REQUESTS:-100000}"

echo "=== FenicDB Load Test ==="
echo "Host: $FENICDB_HOST:$FENICDB_PORT"
echo "Clients: $CLIENTS"
echo "Requests: $REQUESTS"
echo ""

# SET/GET performance
echo "--- Testing SET/GET ---"
redis-benchmark -h $FENICDB_HOST -p $FENICDB_PORT -a "$PASSWORD" \
    -t set,get -n $REQUESTS -c $CLIENTS -q

# Hash operations
echo ""
echo "--- Testing HASH operations ---"
redis-benchmark -h $FENICDB_HOST -p $FENICDB_PORT -a "$PASSWORD" \
    -t hset,hget,hgetall -n $REQUESTS -c $CLIENTS -q

# List operations
echo ""
echo  "--- Testing LIST operations ---"
redis-benchmark -h $FENICDB_HOST -p $FENICDB_PORT -a "$PASSWORD" \
    -t lpush,lpop,lrange -n $REQUESTS -c $CLIENTS -q

# Set operations
echo ""
echo "--- Testing SET operations ---"
redis-benchmark -h $FENICDB_HOST -p $FENICDB_PORT -a "$PASSWORD" \
    -t sadd,srem,smembers -n $REQUESTS -c $CLIENTS -q

# Pipeline performance
echo ""
echo "--- Testing Pipeline (16 commands) ---"
redis-benchmark -h $FENICDB_HOST -p $FENICDB_PORT -a "$PASSWORD" \
    -t set,get -n $REQUESTS -c $CLIENTS -P 16 -q

echo ""
echo "=== Load test complete ==="
