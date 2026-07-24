#!/usr/bin/env python3
import redis
import secrets
import time

r = redis.Redis(host='localhost', port=6379)

current = r.dbsize()
print(f'Current: {current} keys')

# Store data with small batches to allow OOM checks
# Each value = 1KB
batch_size = 50  # Small batches for OOM check to work
key_num = 0

while True:
    pipe = r.pipeline(transaction=False)  # Non-transactional for faster checks
    for i in range(batch_size):
        value = secrets.token_hex(512)  # 1KB value
        pipe.set(f'data:{key_num}', value)
        key_num += 1
    
    try:
        results = pipe.execute(raise_on_error=False)
        # Check if any failed with OOM
        oom_count = sum(1 for r in results if isinstance(r, Exception) and 'OOM' in str(r))
        if oom_count > 0:
            dbsize = r.dbsize()
            print(f'\n🛑 OOM triggered at {key_num} keys! {oom_count} commands rejected')
            print(f'Final DBSIZE: {dbsize}')
            print('\n✅ Read-only mode activated! Testing GET...')
            val = r.get('data:0')
            print(f'GET data:0 = {val[:20].decode() if val else None}...')
            break
        
        if key_num % 1000 == 0:
            dbsize = r.dbsize()
            print(f'Added {key_num} keys, DBSIZE: {dbsize}')
            
    except redis.ResponseError as e:
        if 'OOM' in str(e):
            print(f'\n🛑 OOM ERROR: {e}')
            print(f'Final DBSIZE: {r.dbsize()}')
            print('\n✅ Read-only mode activated! Testing GET...')
            val = r.get('data:0')
            print(f'GET data:0 = {val[:20].decode() if val else None}...')
            break
        else:
            raise

print('\nDone!')
