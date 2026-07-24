#!/bin/bash
# Test script to verify overflow protection works

echo "=== RDB Overflow Protection Test ==="
echo

# Create malformed RDB files to test protections

echo "1. Testing Value Size Protection (512MB limit)..."
cat > /tmp/test_huge_value.rdb <<'EOF'
REDIS9
EOF
# Add: DB selector, String type, key, then 1GB length
printf '\xFE\x00' >> /tmp/test_huge_value.rdb  # DB 0
printf '\x00' >> /tmp/test_huge_value.rdb       # String type
printf '\x08\x00\x00\x00' >> /tmp/test_huge_value.rdb  # Key length: 8
printf '\x01\x00\x00\x00\x00\x00\x00\x00' >> /tmp/test_huge_value.rdb  # Key: 1
printf '\x00\x00\x00\x40' >> /tmp/test_huge_value.rdb  # Value length: 1GB (0x40000000)

echo "   Created malformed RDB with 1GB value"
echo "   Expected: Rejection with 'Value too large' error"
echo

echo "2. Testing Collection Bomb Protection (10M item limit)..."
cat > /tmp/test_huge_list.rdb <<'EOF'
REDIS9
EOF
printf '\xFE\x00' >> /tmp/test_huge_list.rdb   # DB 0
printf '\x01' >> /tmp/test_huge_list.rdb       # List type
printf '\x08\x00\x00\x00' >> /tmp/test_huge_list.rdb  # Key length: 8
printf '\x02\x00\x00\x00\x00\x00\x00\x00' >> /tmp/test_huge_list.rdb  # Key: 2
printf '\x00\x00\xCA\x9A' >> /tmp/test_huge_list.rdb  # List count: 2.6 billion (0x9ACA0000)

echo "   Created malformed RDB with 2.6B list items"
echo "   Expected: Rejection with 'Collection too large' error"
echo

echo "3. Testing Integer Overflow Protection..."
cat > /tmp/test_overflow.rdb <<'EOF'
REDIS9
EOF
printf '\xFE\x00' >> /tmp/test_overflow.rdb    # DB 0
printf '\x00' >> /tmp/test_overflow.rdb        # String type
printf '\x08\x00\x00\x00' >> /tmp/test_overflow.rdb  # Key length: 8
printf '\x03\x00\x00\x00\x00\x00\x00\x00' >> /tmp/test_overflow.rdb  # Key: 3
printf '\xFF\xFF\xFF\xFF' >> /tmp/test_overflow.rdb  # Value length: 0xFFFFFFFF (4GB)

echo "   Created malformed RDB with 0xFFFFFFFF length"
echo "   Expected: Rejection with 'Unreasonable value size' error"
echo

echo "✓ Test RDB files created in /tmp/"
echo
echo "To test, replace data/dump.rdb with one of these files and restart FenicDB"
echo "The server should reject the malformed file and log the appropriate error"
echo
echo "Example:"
echo "  cp /tmp/test_huge_value.rdb data/dump.rdb"
echo "  pkill fenicdb && FENICDB_PASSWORD=admin ./target/release/fenicdb"
echo "  # Check logs for: 'Value too large: 1073741824 bytes (max 536870912)'"
