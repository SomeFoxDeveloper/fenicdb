#!/bin/bash
echo "Starting 10 parallel benchmarks (Pipeline 200)..."

rm -f bench_*.log

for i in {1..10}
do
   redis-benchmark -p 6379 -n 2000000 -c 50 -P 200 -q -t get > bench_$i.log &
   PIDS[${i}]=$!
done

for pid in ${PIDS[*]}; do
    wait $pid
done

echo "--- Results ---"
grep -o "[0-9]*\.[0-9]* requests per second" bench_*.log | awk -F: '{sum+=$2} END {print "Total RPS: ", sum}'
