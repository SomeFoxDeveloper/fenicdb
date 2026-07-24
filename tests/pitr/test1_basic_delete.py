#!/usr/bin/env python3
"""
Test 1: Basic PITR - Restore before accidental DELETE
"""
import redis
import time
import subprocess
import os

def run_test():
    print("=" * 60)
    print("Test 1: Basic PITR - Undo Accidental DELETE")
    print("=" * 60)
    
    # Setup
    aof_path = "data/pitr_test1.aof"
    if os.path.exists(aof_path):
        os.remove(aof_path)
    
    # Start server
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
        
        # Write initial data
        print("2. Writing initial data...")
        r.set('user:1000', 'Alice')
        r.set('user:1001', 'Bob')
        r.set('balance:1000', '500')
        time.sleep(1)
        
        # Capture timestamp BEFORE delete
        ts_before_delete = int(time.time() * 1000)
        print(f"3. Timestamp BEFORE delete: {ts_before_delete}")
        time.sleep(2)
        
        # Accidentally delete important data
        print("4. ❌ OOPS! Accidentally deleting user:1000...")
        r.delete('user:1000')
        r.set('balance:1000', '0')  # Also messed up balance
        time.sleep(1)
        
        # Verify damage
        print("5. Checking current state (after delete):")
        print(f"   user:1000 = {r.get('user:1000')} (should be None)")
        print(f"   user:1001 = {r.get('user:1001')}")
        print(f"   balance:1000 = {r.get('balance:1000')} (corrupted!)")
        
        # Flush and stop
        time.sleep(2)
        proc.terminate()
        proc.wait()
        
        # Now use PITR to recover
        print("\n6. 🔄 Using PITR to restore to BEFORE delete...")
        result = subprocess.run([
            './target/release/recovery',
            '--aof', aof_path,
            '--until', str(ts_before_delete),
            '--dry-run'
        ], capture_output=True, text=True)
        
        print(result.stdout)
        
        # Check recovery count
        if "Recovered 3 keys" in result.stdout:
            print("✅ PASS: Recovered 3 keys (original state)")
            print("   This excludes the DELETE and balance corruption!")
            return True
        else:
            print("❌ FAIL: Expected to recover 3 keys")
            return False
            
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait()

if __name__ == '__main__':
    success = run_test()
    exit(0 if success else 1)
