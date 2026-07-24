#!/bin/bash
echo "Starting 24 parallel benchmarks (one per Unix socket core)..."

rm -f core_bench_*.log

for i in {0..23}
do
   redis-benchmark -s /tmp/fenicdb.sock.$i -n 500000 -c 50 -P 100 -q -t get > core_bench_$i.log &
   PIDS[${i}]=$!
done

for pid in ${PIDS[*]}; do
    wait $pid
done

echo "--- Results ---"
grep -o "[0-9]*\.[0-9]* requests per second" core_bench_*.log
echo ""
grep -o "[0-9]*\.[0-9]* requests per second" core_bench_*.log | awk -F: '{sum+=$2} END {print "TOTAL RPS: ", sum}'
