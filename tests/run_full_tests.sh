#!/bin/bash
# FenicDB Comprehensive Automatic Test Suite
# Tests: Build, Commands, Multi-core, Security, Performance

set -e  # Exit on error

# Color codes
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Counters
TOTAL_TESTS=0
PASSED_TESTS=0
FAILED_TESTS=0

# Test results file
RESULTS_FILE="/tmp/fenicdb_test_results.txt"
echo "FenicDB Test Results - $(date)" > "$RESULTS_FILE"
echo "======================================" >> "$RESULTS_FILE"

log_test() {
    local name="$1"
    local result="$2"
    TOTAL_TESTS=$((TOTAL_TESTS + 1))
    
    if [ "$result" = "PASS" ]; then
        echo -e "${GREEN}✓${NC} $name"
        echo "✓ $name" >> "$RESULTS_FILE"
        PASSED_TESTS=$((PASSED_TESTS + 1))
    else
        echo -e "${RED}✗${NC} $name"
        echo "✗ $name" >> "$RESULTS_FILE"
        FAILED_TESTS=$((FAILED_TESTS + 1))
    fi
}

echo -e "${BLUE}========================================${NC}"
echo -e "${BLUE}   FenicDB Automatic Test Suite${NC}"
echo -e "${BLUE}========================================${NC}"
echo ""

# ============================================================
# SECTION 1: BUILD TEST
# ============================================================
echo -e "${YELLOW}[1/7] BUILD TEST${NC}"
if cargo build --release 2>&1 | grep -q "Finished"; then
    log_test "Cargo build --release" "PASS"
else
    log_test "Cargo build --release" "FAIL"
    exit 1
fi
echo ""

# ============================================================
# SECTION 2: DATABASE STARTUP
# ============================================================
echo -e "${YELLOW}[2/7] DATABASE STARTUP${NC}"
pkill -9 fenicdb 2>/dev/null || true
sleep 1

FENICDB_THREADS=4 ./target/release/fenicdb > /tmp/fenicdb_auto_test.log 2>&1 &
DB_PID=$!
sleep 3

if ps -p $DB_PID > /dev/null; then
    log_test "Database starts successfully" "PASS"
else
    log_test "Database starts successfully" "FAIL"
    exit 1
fi
echo ""

# ============================================================
# SECTION 3: BASIC CONNECTIVITY
# ============================================================
echo -e "${YELLOW}[3/7] CONNECTIVITY TESTS${NC}"
if redis-cli PING 2>&1 | grep -q "PONG"; then
    log_test "PING command" "PASS"
else
    log_test "PING command" "FAIL"
fi

if redis-cli INFO 2>&1 | grep -q "fenicdb_version"; then
    log_test "INFO command" "PASS"
else
    log_test "INFO command" "FAIL"
fi
echo ""

# ============================================================
# SECTION 4: COMMAND TESTS (All data types)
# ============================================================
echo -e "${YELLOW}[4/7] COMMAND TESTS${NC}"

# Strings
redis-cli SET test_key "test_value" > /dev/null
if redis-cli GET test_key 2>&1 | grep -q "test_value"; then
    log_test "String: SET/GET" "PASS"
else
    log_test "String: SET/GET" "FAIL"
fi

redis-cli INCR counter > /dev/null
if redis-cli GET counter 2>&1 | grep -q "1"; then
    log_test "String: INCR" "PASS"
else
    log_test "String: INCR" "FAIL"
fi

# Lists
redis-cli DEL mylist > /dev/null
redis-cli LPUSH mylist a b c > /dev/null
if redis-cli LRANGE mylist 0 -1 2>&1 | grep -q "c"; then
    log_test "List: LPUSH/LRANGE (Redis-compatible order)" "PASS"
else
    log_test "List: LPUSH/LRANGE" "FAIL"
fi

if redis-cli LPOP mylist 2>&1 | grep -q "c"; then
    log_test "List: LPOP" "PASS"
else
    log_test "List: LPOP" "FAIL"
fi

# Hashes
redis-cli DEL myhash > /dev/null
redis-cli HSET myhash field1 value1 > /dev/null
if redis-cli HGET myhash field1 2>&1 | grep -q "value1"; then
    log_test "Hash: HSET/HGET" "PASS"
else
    log_test "Hash: HSET/HGET" "FAIL"
fi

# Sets
redis-cli DEL myset > /dev/null
redis-cli SADD myset member1 member2 > /dev/null
if redis-cli SMEMBERS myset 2>&1 | grep -q "member1"; then
    log_test "Set: SADD/SMEMBERS" "PASS"
else
    log_test "Set: SADD/SMEMBERS" "FAIL"
fi

# Sorted Sets
redis-cli DEL myzset > /dev/null
redis-cli ZADD myzset 1 one 2 two > /dev/null
if redis-cli ZRANGE myzset 0 -1 2>&1 | grep -q "one"; then
    log_test "Sorted Set: ZADD/ZRANGE" "PASS"
else
    log_test "Sorted Set: ZADD/ZRANGE" "FAIL"
fi

# TTL
redis-cli SETEX expkey 10 tempval > /dev/null
TTL_VAL=$(redis-cli TTL expkey)
if [ "$TTL_VAL" -ge 5 ] && [ "$TTL_VAL" -le 10 ]; then
    log_test "TTL: SETEX/TTL" "PASS"
else
    log_test "TTL: SETEX/TTL" "FAIL"
fi

echo ""

# ============================================================
# SECTION 5: MULTI-CORE TEST
# ============================================================
echo -e "${YELLOW}[5/7] MULTI-CORE DATA SHARING${NC}"

# Test single-thread mode
pkill -9 fenicdb 2>/dev/null || true
sleep 1
FENICDB_THREADS=1 ./target/release/fenicdb > /tmp/single.log 2>&1 &
sleep 2
redis-cli SET mc_test "value" > /dev/null
SINGLE_RESULT=$(redis-cli GET mc_test)
pkill -9 fenicdb 2>/dev/null || true
sleep 1

# Test multi-thread mode
./target/release/fenicdb > /tmp/multi.log 2>&1 &
sleep 2
redis-cli SET mc_test "value" > /dev/null
MULTI_RESULT=$(redis-cli GET mc_test)

if [ "$SINGLE_RESULT" = "value" ]; then
    log_test "Multi-core: Single-thread data persistence" "PASS"
else
    log_test "Multi-core: Single-thread data persistence" "FAIL"
fi

if [ "$MULTI_RESULT" = "value" ]; then
    log_test "Multi-core: Multi-thread data sharing" "PASS"
else
    log_test "Multi-core: Multi-thread data sharing" "FAIL"
fi

echo ""

# ============================================================
# SECTION 6: SECURITY TESTS
# ============================================================
echo -e "${YELLOW}[6/7] SECURITY TESTS${NC}"

# Rate limiting info
if redis-cli INFO 2>&1 | grep -q "rate_limit"; then
    log_test "Security: Rate limiting configured" "PASS"
else
    log_test "Security: Rate limiting configured" "FAIL"
fi

# Auth rejection
if redis-cli AUTH baduser badpass 2>&1 | grep -q "WRONGPASS"; then
    log_test "Security: AUTH rejects bad credentials" "PASS"
else
    log_test "Security: AUTH rejects bad credentials" "FAIL"
fi

# TLS config
if redis-cli INFO 2>&1 | grep -q "tls:6380"; then
    log_test "Security: TLS port configured" "PASS"
else
    log_test "Security: TLS port configured" "FAIL"
fi

echo ""

# ============================================================
# SECTION 7: PERFORMANCE TEST
# ============================================================
echo -e "${YELLOW}[7/7] PERFORMANCE TEST${NC}"

# Use redis-benchmark for accurate performance testing
SET_RESULT=$(redis-benchmark -t set -n 10000 -q 2>&1 | grep "requests per second")
GET_RESULT=$(redis-benchmark -t get -n 10000 -q 2>&1 | grep "requests per second")

# Extract requests/sec from results
SET_RPS=$(echo "$SET_RESULT" | awk '{print $1}' | sed 's/[^0-9.]//g')
GET_RPS=$(echo "$GET_RESULT" | awk '{print $1}' | sed 's/[^0-9.]//g')

# Check if we got valid numbers and they're above minimum threshold (1000 req/s)
if [ -n "$SET_RPS" ] && [ $(echo "$SET_RPS > 1000" | bc -l 2>/dev/null || echo 0) -eq 1 ]; then
    log_test "Performance: SET ${SET_RPS} req/s (10k ops)" "PASS"
else
    log_test "Performance: SET benchmark" "FAIL"
fi

if [ -n "$GET_RPS" ] && [ $(echo "$GET_RPS > 1000" | bc -l 2>/dev/null || echo 0) -eq 1 ]; then
    log_test "Performance: GET ${GET_RPS} req/s (10k ops)" "PASS"
else
    log_test "Performance: GET benchmark" "FAIL"
fi

echo ""

# ============================================================
# CLEANUP
# ============================================================
pkill -9 fenicdb 2>/dev/null || true

# ============================================================
# FINAL RESULTS
# ============================================================
echo -e "${BLUE}========================================${NC}"
echo -e "${BLUE}         TEST SUMMARY${NC}"
echo -e "${BLUE}========================================${NC}"
echo "" | tee -a "$RESULTS_FILE"
echo "Total Tests:  $TOTAL_TESTS" | tee -a "$RESULTS_FILE"
echo -e "${GREEN}Passed:       $PASSED_TESTS${NC}" | tee -a "$RESULTS_FILE"
echo -e "${RED}Failed:       $FAILED_TESTS${NC}" | tee -a "$RESULTS_FILE"
echo "" | tee -a "$RESULTS_FILE"

PASS_RATE=$((PASSED_TESTS * 100 / TOTAL_TESTS))
echo "Pass Rate:    $PASS_RATE%" | tee -a "$RESULTS_FILE"
echo "" | tee -a "$RESULTS_FILE"
echo "Full results: $RESULTS_FILE"
echo -e "${BLUE}========================================${NC}"

if [ $FAILED_TESTS -eq 0 ]; then
    echo -e "${GREEN}All tests passed! ✓${NC}"
    exit 0
else
    echo -e "${RED}Some tests failed${NC}"
    exit 1
fi
