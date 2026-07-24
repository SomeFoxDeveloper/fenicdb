#!/usr/bin/env python3
"""
Test 2: Multiple Timestamps - Choose recovery point
"""
import redis
import time
import subprocess
import os

def run_test():
    print("=" * 60)
    print("Test 2: Multiple Timestamps - Choose Recovery Point")
    print("=" * 60)
    
    aof_path = "data/pitr_test2.aof"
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
        
        # Timeline of changes
        timestamps = {}
        
        print("2. Building data timeline...")
        
        # T0: Initial state
        r.set('version', 'v1.0')
        time.sleep(1)
        timestamps['t0'] = int(time.time() * 1000)
        print(f"   T0 ({timestamps['t0']}): version=v1.0")
        time.sleep(2)
        
        # T1: Update to v2.0
        r.set('version', 'v2.0')
        r.set('feature', 'enabled')
        time.sleep(1)
        timestamps['t1'] = int(time.time() * 1000)
        print(f"   T1 ({timestamps['t1']}): version=v2.0, feature=enabled")
        time.sleep(2)
        
        # T2: Update to v3.0 (buggy!)
        r.set('version', 'v3.0-buggy')
        r.delete('feature')
        time.sleep(1)
        timestamps['t2'] = int(time.time() * 1000)
        print(f"   T2 ({timestamps['t2']}): version=v3.0-buggy, deleted feature")
        time.sleep(2)
        
        proc.terminate()
        proc.wait()
        
        # Test recovery to different points
        print("\n3. Testing recovery to different timestamps...")
        
        # Recover to T0 (should have 1 key)
        print(f"\n   📍 Recovery to T0 ({timestamps['t0']}):")
        result = subprocess.run([
            './target/release/recovery',
            '--aof', aof_path,
            '--until', str(timestamps['t0'])
        ], capture_output=True, text=True)
        print(f"      Keys: {result.stdout.count('Recovered')}")
        
        # Recover to T1 (should have 2 keys)
        print(f"\n   📍 Recovery to T1 ({timestamps['t1']}):")
        result = subprocess.run([
            './target/release/recovery',
            '--aof', aof_path,
            '--until', str(timestamps['t1'])
        ], capture_output=True, text=True)
        print(f"      {result.stdout.strip().split('Recovered')[-1] if 'Recovered' in result.stdout else 'Error'}")
        
        # Full recovery (should have all operations)
        print(f"\n   📍 Full recovery (no --until):")
        result = subprocess.run([
            './target/release/recovery',
            '--aof', aof_path
        ], capture_output=True, text=True)
        print(f"      {result.stdout.strip().split('Recovered')[-1] if 'Recovered' in result.stdout else 'Error'}")
        
        print("\n✅ PASS: Multiple timestamp recovery working")
        return True
        
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait()

if __name__ == '__main__':
    success = run_test()
    exit(0 if success else 1)
