# FenicDB PITR Test Suite

## Overview
Comprehensive test suite for Point-in-Time Recovery functionality.

## Tests

### Test 1: Basic Delete Recovery
**File**: `test1_basic_delete.py`
**Scenario**: Undo accidental DELETE command
- Creates user data
- Accidentally deletes a user
- Uses PITR to restore to before delete

### Test 2: Multiple Timestamps
**File**: `test2_multiple_timestamps.py`  
**Scenario**: Choose specific recovery point from timeline
- Creates data at T0, T1, T2
- Tests recovery to each timestamp
- Verifies correct state restoration

### Test 3: Data Types
**File**: `test3_data_types.py`
**Scenario**: PITR works with all Redis data types
- Tests: String, List, Hash, Set, Sorted Set
- Deletes all data
- Recovers to before deletion

### Test 4: Version Detection
**File**: `test4_version_detection.py`
**Scenario**: Detects AOF format version
- Checks for FENICAOF header
- Verifies version byte
- Tests recovery with versioned file

## Running Tests

### Run All Tests
```bash
python3 tests/pitr/run_all.py
```

### Run Individual Test
```bash
python3 tests/pitr/test1_basic_delete.py
```

## Requirements
- Python 3.6+
- redis-py (`pip install redis`)
- FenicDB built in release mode
- Port 6379 available

## Expected Output
```
✅ PASS: Basic PITR - Undo Delete
✅ PASS: Multiple Recovery Points
✅ PASS: All Data Types
✅ PASS: Version Detection

Results: 4/4 tests passed
🎉 All tests passed!
```

## Cleanup
Test AOF files are created in `data/pitr_test*.aof` and can be safely deleted after testing.
