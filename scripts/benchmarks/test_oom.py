#!/usr/bin/env python3
import redis
import sys

r = redis.Redis(host='localhost', port=6379, db=0)

print("Testing OOM protection...")
print(f"Initial DBSIZE: {r.dbsize()}")

# Write 133KB chunks until OOM
chunk = "x" * 133000  # 133KB per key
for i in range(1000):
    try:
        result = r.set(f"oom_test_{i}", chunk)
        if i % 10 == 0:
            print(f"Set key {i}...")
    except redis.ResponseError as e:
        if "OOM" in str(e):
            print(f"\n✅ OOM triggered at key {i}: {e}")
            sys.exit(0)
        else:
            print(f"Error: {e}")
            sys.exit(1)

print("⚠️ No OOM triggered - limit may not be enforced")
