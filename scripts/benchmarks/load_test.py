#!/usr/bin/env python3
"""Quick 1000 RPS load test for 10 seconds"""
import redis
import time
import secrets

r = redis.Redis('localhost', 6379)

print("=== 1000 RPS LOAD TEST (10 seconds) ===")
print("20MB storage, 100MB RAM, 1 core")

# Clear data
r.flushall()
print(f"Start DBSIZE: {r.dbsize()}")

start = time.time()
ops = 0
oom = 0

# Run for 10 seconds at ~1000 RPS
while time.time() - start < 10:
    batch_start = time.time()
    
    # Do 1000 ops per second
    for i in range(1000):
        try:
            r.set(f'k:{ops}', secrets.token_hex(256))  # 512 bytes
            ops += 1
        except redis.ResponseError as e:
            if 'OOM' in str(e):
                oom += 1
        except:
            pass
    
    # Wait to maintain 1 second pace
    elapsed = time.time() - batch_start
    if elapsed < 1.0:
        time.sleep(1.0 - elapsed)
    
    print(f"[{int(time.time()-start)}s] Ops: {ops:,}, OOM: {oom}")

duration = time.time() - start
print()
print("=== RESULTS ===")
print(f"Duration: {duration:.1f}s")
print(f"Total ops: {ops:,}")
print(f"OOM rejections: {oom}")
print(f"RPS: {ops/duration:,.0f}")
print(f"DBSIZE: {r.dbsize()}")
print(f"PING: {r.ping()}")
print("✅ Done!")
