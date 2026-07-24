# FenicDB - Quick Start Guide

## 🚀 How to Run FenicDB

### Option 1: Default (All CPU cores)
```bash
./target/release/fenicdb
```

### Option 2: Specific thread count (Recommended)
```bash
# 4 threads (good balance)
FENICDB_THREADS=4 ./target/release/fenicdb

# 8 threads (high performance)
FENICDB_THREADS=8 ./target/release/fenicdb

# 1 thread (debugging/testing)
FENICDB_THREADS=1 ./target/release/fenicdb
```

### Option 3: Background mode
```bash
# Run in background
FENICDB_THREADS=4 ./target/release/fenicdb > fenicdb.log 2>&1 &

# Check if running
ps aux | grep fenicdb
```

## 📝 Use the Database

```bash
# Connect with redis-cli
redis-cli

# Basic commands
SET mykey "hello"
GET mykey
LPUSH mylist item1 item2
LRANGE mylist 0 -1
```

## 🧪 Run Tests

```bash
# Full automated test suite (90 seconds)
./tests/run_full_tests.sh

# Quick command tests (10 seconds)
./tests/test_commands.sh

# Multi-core test
bash tests/test_threads.sh
```

## 🛑 Stop the Database

```bash
# Stop all instances
pkill fenicdb

# Or with specific PID
kill <PID>
```

## 🔧 Configuration

Set environment variables before starting:

```bash
# Thread count
FENICDB_THREADS=4

# Rate limiting
FENICDB_RATE_LIMIT_MAX_ATTEMPTS=5
FENICDB_RATE_LIMIT_LOCKOUT_SECS=300

# Dashboard
FENICDB_DASHBOARD_MODE=true
FENICDB_DASHBOARD_USER=admin
FENICDB_DASHBOARD_PASSWORD=yourpassword
```

## 📊 Performance Testing

```bash
redis-benchmark -t set,get,lpush,lpop -n 100000 -c 50
```

## 🎯 Default Ports

- Redis Protocol: **6379** (plain text)
- TLS: **6380** (if certificates configured)

That's it! Your database is ready to use! 🚀
