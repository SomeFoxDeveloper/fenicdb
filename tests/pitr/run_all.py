#!/usr/bin/env python3
"""
PITR Test Suite Runner
Runs all PITR tests and reports results
"""
import subprocess
import sys
import os

TESTS = [
    ('test1_basic_delete.py', 'Basic PITR - Undo Delete'),
    ('test2_multiple_timestamps.py', 'Multiple Recovery Points'),
    ('test3_data_types.py', 'All Data Types'),
    ('test4_version_detection.py', 'Version Detection'),
]

def run_all_tests():
    print("=" * 70)
    print(" FenicDB Point-in-Time Recovery Test Suite")
    print("=" * 70)
    print()
    
    results = []
    
    for test_file, test_name in TESTS:
        test_path = os.path.join('tests/pitr', test_file)
        
        print(f"\n▶ Running: {test_name}")
        print("-" * 70)
        
        try:
            # Use venv python if available
            python_cmd = './venv/bin/python3' if os.path.exists('./venv/bin/python3') else 'python3'
            result = subprocess.run(
                [python_cmd, test_path],
                cwd='.',
                timeout=30
            )
            
            passed = result.returncode == 0
            results.append((test_name, passed))
            
        except subprocess.TimeoutExpired:
            print(f"❌ TIMEOUT: {test_name}")
            results.append((test_name, False))
        except Exception as e:
            print(f"❌ ERROR: {test_name} - {e}")
            results.append((test_name, False))
    
    # Summary
    print("\n" + "=" * 70)
    print(" Test Summary")
    print("=" * 70)
    
    passed_count = sum(1 for _, passed in results if passed)
    total_count = len(results)
    
    for test_name, passed in results:
        status = "✅ PASS" if passed else "❌ FAIL"
        print(f"{status}: {test_name}")
    
    print("-" * 70)
    print(f"Results: {passed_count}/{total_count} tests passed")
    
    if passed_count == total_count:
        print("\n🎉 All tests passed!")
        return 0
    else:
        print(f"\n⚠️  {total_count - passed_count} test(s) failed")
        return 1

if __name__ == '__main__':
    sys.exit(run_all_tests())
