#!/bin/bash
# FenicDB Backup Script
# Creates a complete backup in ./BACKUP/ folder as a zip file
# Usage: ./backup.sh [backup_name]

set -e

# Configuration
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BACKUP_DIR="$SCRIPT_DIR/BACKUP"
DATA_DIR="$SCRIPT_DIR/data"
SNAPSHOTS_DIR="$SCRIPT_DIR/data/snapshots"
TIMESTAMP=$(date +%Y-%m-%d_%H-%M-%S)
BACKUP_NAME="${1:-fenicdb_backup_$TIMESTAMP}"

echo "╔═══════════════════════════════════════════╗"
echo "║        FenicDB Backup Script              ║"
echo "╚═══════════════════════════════════════════╝"
echo ""

# Create backup directory
mkdir -p "$BACKUP_DIR"

# Create temporary directory for backup contents
TEMP_DIR=$(mktemp -d)
BACKUP_CONTENT="$TEMP_DIR/$BACKUP_NAME"
mkdir -p "$BACKUP_CONTENT"

echo "→ Creating backup: $BACKUP_NAME"
echo ""

# Step 1: Trigger a fresh snapshot via Redis CLI
echo "1. Creating fresh database snapshot..."
if command -v redis-cli &> /dev/null; then
    redis-cli -p 6379 BACKUP SNAPSHOT 2>/dev/null || echo "   (Server not running, using existing data)"
else
    echo "   (redis-cli not found, using existing data)"
fi

# Step 2: Copy all data files
echo "2. Copying data files..."

# Copy RDB files
if ls "$DATA_DIR"/*.rdb 1> /dev/null 2>&1; then
    cp "$DATA_DIR"/*.rdb "$BACKUP_CONTENT/" 2>/dev/null || true
    echo "   ✓ RDB snapshots"
fi

# Copy AOF files
if ls "$DATA_DIR"/*.aof 1> /dev/null 2>&1; then
    cp "$DATA_DIR"/*.aof "$BACKUP_CONTENT/" 2>/dev/null || true
    echo "   ✓ AOF logs"
fi

# Copy stats database
if [ -f "$DATA_DIR/fenicdb_stats.db" ]; then
    cp "$DATA_DIR/fenicdb_stats.db" "$BACKUP_CONTENT/" 2>/dev/null || true
    echo "   ✓ Stats database"
fi

# Copy compressed snapshots
if [ -d "$SNAPSHOTS_DIR" ]; then
    mkdir -p "$BACKUP_CONTENT/snapshots"
    cp "$SNAPSHOTS_DIR"/*.rdb.gz "$BACKUP_CONTENT/snapshots/" 2>/dev/null || true
    echo "   ✓ Compressed snapshots"
fi

# Copy any .fdb files
if ls "$DATA_DIR"/*.fdb 1> /dev/null 2>&1; then
    cp "$DATA_DIR"/*.fdb "$BACKUP_CONTENT/" 2>/dev/null || true
    echo "   ✓ FenicDB snapshot files"
fi

# Step 3: Create manifest
echo "3. Creating backup manifest..."
cat > "$BACKUP_CONTENT/MANIFEST.txt" << EOF
FenicDB Backup Manifest
========================
Backup Name: $BACKUP_NAME
Created: $(date)
Timestamp: $TIMESTAMP

Contents:
$(ls -la "$BACKUP_CONTENT" 2>/dev/null | tail -n +4)

Restore Instructions:
1. Stop FenicDB
2. Extract backup: unzip $BACKUP_NAME.zip
3. Copy files to ./data/
4. Start FenicDB

Or use hot-reload:
  redis-cli RESTORE FROM <snapshot_file.rdb.gz>
EOF

# Step 4: Create tar.gz archive (universal compatibility)
echo "4. Creating tar.gz archive..."
ARCHIVE_FILE="$BACKUP_DIR/${BACKUP_NAME}.tar.gz"
cd "$TEMP_DIR"
tar -czf "$ARCHIVE_FILE" "$BACKUP_NAME"
cd - > /dev/null

# Step 5: Cleanup
rm -rf "$TEMP_DIR"

# Calculate size
SIZE=$(du -h "$ARCHIVE_FILE" | cut -f1)

echo ""
echo "╔═══════════════════════════════════════════╗"
echo "║           Backup Complete!                ║"
echo "╚═══════════════════════════════════════════╝"
echo ""
echo "  Location: $ARCHIVE_FILE"
echo "  Size: $SIZE"
echo ""
echo "To restore:"
echo "  1. tar -xzf $ARCHIVE_FILE"
echo "  2. cp $BACKUP_NAME/* ./data/"
echo "  3. Restart FenicDB"
echo ""
echo "Or hot-reload (no restart):"
echo "  redis-cli RESTORE FROM <snapshot_file.rdb.gz>"
echo ""
