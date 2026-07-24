#!/bin/bash
echo "Starting 10 parallel Unix socket benchmarks..."

rm -f usock_bench_*.log

for i in {1..10}
do
   redis-benchmark -s /tmp/fenicdb.sock -n 2000000 -c 50 -P 200 -q -t get > usock_bench_$i.log &
   PIDS[${i}]=$!
done

for pid in ${PIDS[*]}; do
    wait $pid
done

echo "--- Results ---"
grep -o "[0-9]*\.[0-9]* requests per second" usock_bench_*.log | awk -F: '{sum+=$2} END {print "Total RPS: ", sum}'
