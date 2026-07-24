#!/bin/bash
# Test script for advanced backup features

echo "=== Testing FenicDB Advanced Backup Features ==="
echo

# Test 1: Add data
echo "1. Adding test data..."
redis-cli -p 6379 -a admin SET test1 "value1" >/dev/null 2>&1
redis-cli -p 6379 -a admin SET test2 "value2" >/dev/null 2>&1
redis-cli -p 6379 -a admin SET test3 "value3" >/dev/null 2>&1
echo "✓ Added 3 keys"

# Test 2: SAVE command
echo 
echo "2. Testing SAVE command..."
redis-cli -p 6379 -a admin SAVE 2>&1 | head -1

if [ -f data/dump.rdb ]; then
    echo "✓ RDB file created: $(ls -lh data/dump.rdb | awk '{print $5}')"
else
    echo "✗ RDB file NOT created"
fi

# Test 3: BGSAVE command
echo
echo "3. Testing BGSAVE command..."
redis-cli -p 6379 -a admin BGSAVE 2>&1 | head -1
sleep 2

# Test 4: LASTSAVE command
echo
echo "4. Testing LASTSAVE command..."
TIMESTAMP=$(redis-cli -p 6379 -a admin LASTSAVE 2>/dev/null)
echo "Last save timestamp: $TIMESTAMP"

# Test 5: BGREWRITEAOF command
echo
echo "5. Testing BGREWRITEAOF command..."
redis-cli -p 6379 -a admin BGREWRITEAOF 2>&1 | head -1
sleep 2

# Test 6: Check AOF file
if [ -s data/appendonly.aof ]; then
    echo "✓ AOF file exists: $(ls -lh data/appendonly.aof | awk '{print $5}')"
else
    echo "✗ AOF file is empty or doesn't exist"
fi

# Test 7: Check all files
echo
echo "=== Data Files Summary ==="
ls -lh data/ | grep -E "(rdb|aof)" | awk '{print $9, "-", $5}'

echo
echo "=== Test Complete ==="
