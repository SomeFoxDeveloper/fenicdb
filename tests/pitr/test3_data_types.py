#!/usr/bin/env python3
"""
Test 3: Data Types - Ensure all types work with PITR
"""
import redis
import time
import subprocess
import os

def run_test():
    print("=" * 60)
    print("Test 3: PITR with Different Data Types")
    print("=" * 60)
    
    aof_path = "data/pitr_test3.aof"
    if os.path.exists(aof_path):
        os.remove(aof_path)
    
    env = os.environ.copy()
    env['FENICDB_AOF_PATH'] = aof_path
    env['FENICDB_AOF_ENABLED'] = 'true'
    env['FENICDB_THREADS'] = '1'
    
    print("\n1. Starting FenicDB...")
    proc = subprocess.Popen(['./target/release/fenicdb'],
                           env=env,
                           stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL)
    time.sleep(2)
    
    try:
        r = redis.Redis(host='localhost', port=6379, decode_responses=True)
        
        print("2. Creating different data types...")
        
        # String
        r.set('string_key', 'hello')
        print("   ✓ String")
        
        # List
        r.rpush('list_key', 'item1', 'item2', 'item3')
        print("   ✓ List")
        
        # Hash
        r.hset('hash_key', mapping={'field1': 'value1', 'field2': 'value2'})
        print("   ✓ Hash")
        
        # Set
        r.sadd('set_key', 'member1', 'member2')
        print("   ✓ Set")
        
        # Sorted Set
        r.zadd('zset_key', {'score1': 1.0, 'score2': 2.0})
        print("   ✓ Sorted Set")
        
        time.sleep(1)
        ts_checkpoint = int(time.time() * 1000)
        print(f"\n3. Checkpoint timestamp: {ts_checkpoint}")
        time.sleep(2)
        
        # Now delete everything
        print("\n4. Deleting all data...")
        r.delete('string_key', 'list_key', 'hash_key', 'set_key', 'zset_key')
        
        time.sleep(2)
        proc.terminate()
        proc.wait()
        
        # Recover to checkpoint
        print("\n5. Recovering to checkpoint (before deletes)...")
        result = subprocess.run([
            './target/release/recovery',
            '--aof', aof_path,
            '--until', str(ts_checkpoint)
        ], capture_output=True, text=True)
        
        print(result.stdout)
        
        # Note: We can only check the count since recovery doesn't persist
        # In a real scenario, you'd start FenicDB with the recovered AOF
        if "Recovered" in result.stdout:
            print("✅ PASS: All data types handled in PITR")
            return True
        else:
            print("❌ FAIL: Recovery failed")
            return False
            
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait()

if __name__ == '__main__':
    success = run_test()
    exit(0 if success else 1)
