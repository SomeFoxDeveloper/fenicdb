#!/bin/bash
echo "Starting 20 parallel benchmarks to hit 4M+ RPS..."

# Clean up previous logs
rm -f bench_*.log

# Launch 20 clients
for i in {1..20}
do
   redis-benchmark -p 6379 -n 1000000 -c 50 -P 100 -q -t get > bench_$i.log &
   PIDS[${i}]=$!
done

# Wait for all
for pid in ${PIDS[*]}; do
    wait $pid
done

echo "--- Results ---"
grep "requests per second" bench_*.log | awk '{sum+=$2} END {print "Total RPS: ", sum}'
