#!/bin/bash
echo "Starting 4 parallel benchmarks..."
redis-benchmark -p 6379 -n 1000000 -c 100 -P 50 -q -t get > bench1.log &
PID1=$!
redis-benchmark -p 6379 -n 1000000 -c 100 -P 50 -q -t get > bench2.log &
PID2=$!
redis-benchmark -p 6379 -n 1000000 -c 100 -P 50 -q -t get > bench3.log &
PID3=$!
redis-benchmark -p 6379 -n 1000000 -c 100 -P 50 -q -t get > bench4.log &
PID4=$!

wait $PID1 $PID2 $PID3 $PID4

echo "--- Results ---"
cat bench1.log bench2.log bench3.log bench4.log | grep "requests per second"
