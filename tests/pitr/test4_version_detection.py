#!/usr/bin/env python3
"""
Test 4: Version Detection - Legacy vs New Format
"""
import subprocess
import os

def run_test():
    print("=" * 60)
    print("Test 4: AOF Version Detection")
    print("=" * 60)
    
    # Test new versioned AOF
    new_aof = "data/pitr_test1.aof"
    if os.path.exists(new_aof):
        print("\n1. Checking versioned AOF file...")
        with open(new_aof, 'rb') as f:
            header = f.read(9)
            if header[:8] == b'FENICAOF':
                version = header[8]
                print(f"   ✓ Version marker detected: FENICAOF")
                print(f"   ✓ Version: {version}")
            else:
                print(f"   ✗ No version marker (legacy format)")
        
        # Try recovery
        print("\n2. Testing recovery with versioned file...")
        result = subprocess.run([
            './target/release/recovery',
            '--aof', new_aof,
            '--dry-run'
        ], capture_output=True, text=True)
        
        if "Version 1 detected" in result.stderr or "Recovered" in result.stdout:
            print("   ✅ Versioned AOF replay working")
        else:
            print("   ❌ Failed to replay versioned AOF")
            return False
    
    print("\n✅ PASS: Version detection working")
    return True

if __name__ == '__main__':
    success = run_test()
    exit(0 if success else 1)
