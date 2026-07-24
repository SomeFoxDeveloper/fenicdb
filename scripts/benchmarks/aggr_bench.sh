#!/bin/bash
echo "4 aggressive clients across 6 Unix sockets each..."

rm -f aggr_bench_*.log

# Client 1: sockets 0-5
redis-benchmark -s /tmp/fenicdb.sock.0 -n 2000000 -c 100 -P 500 -q -t get > aggr_bench_1.log &
PID1=$!
# Client 2: sockets 6-11
redis-benchmark -s /tmp/fenicdb.sock.6 -n 2000000 -c 100 -P 500 -q -t get > aggr_bench_2.log &
PID2=$!
# Client 3: sockets 12-17
redis-benchmark -s /tmp/fenicdb.sock.12 -n 2000000 -c 100 -P 500 -q -t get > aggr_bench_3.log &
PID3=$!
# Client 4: sockets 18-23
redis-benchmark -s /tmp/fenicdb.sock.18 -n 2000000 -c 100 -P 500 -q -t get > aggr_bench_4.log &
PID4=$!

wait $PID1 $PID2 $PID3 $PID4

echo "--- Results ---"
grep -o "[0-9]*\.[0-9]* requests per second" aggr_bench_*.log
echo ""
grep -o "[0-9]*\.[0-9]* requests per second" aggr_bench_*.log | awk -F: '{sum+=$2} END {print "TOTAL RPS: ", sum}'
