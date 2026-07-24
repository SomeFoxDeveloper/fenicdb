# FenicDB Backup & Restore

## Overview

FenicDB uses two persistence mechanisms:
1. **AOF (Append-Only File)** - Command log for data recovery
2. **SQLite Database** - Dashboard stats, ACL users, access logs

Both should be backed up regularly for production deployments.

---

## AOF Backup

### Location
Default: `./data/appendonly.aof`  
Custom: Set `FENICDB_AOF_PATH` environment variable

### Backup Methods

#### 1. Simple Copy (While Running)
```bash
# AOF is append-only, safe to copy while database is running
cp /var/lib/fenicdb/appendonly.aof /backup/fenicdb-aof-$(date +%Y%m%d-%H%M%S).aof
```

#### 2. Automated Daily Backup (Cron)
```bash
# Add to crontab
crontab -e

# Backup every day at 2 AM
0 2 * * * cp /var/lib/fenicdb/appendonly.aof /backup/fenicdb/aof-$(date +\%Y\%m\%d).aof

# Keep only last 7 days
0 3 * * * find /backup/fenicdb -name "aof-*" -mtime +7 -delete
```

#### 3. Compressed Backup
```bash
#!/bin/bash
# backup-aof.sh

DATE=$(date +%Y%m%d-%H%M%S)
SOURCE="/var/lib/fenicdb/appendonly.aof"
DEST="/backup/fenicdb/aof-$DATE.aof.gz"

# Compress and backup
gzip -c "$SOURCE" > "$DEST"

# Verify backup
if [ $? -eq 0 ]; then
    echo "✓ Backup successful: $DEST"
    ls -lh "$DEST"
else
    echo "✗ Backup failed!"
    exit 1
fi

# Optional: Keep only last 14 days
find /backup/fenicdb -name "aof-*.aof.gz" -mtime +14 -delete
```

#### 4. S3 Sync (AWS/MinIO)
```bash
#!/bin/bash
# backup-to-s3.sh

DATE=$(date +%Y%m%d)
AOF_FILE="/var/lib/fenicdb/appendonly.aof"
BUCKET="s3://my-backup-bucket/fenicdb"

# Upload to S3
aws s3 cp "$AOF_FILE" "$BUCKET/aof-$DATE.aof" \
    --storage-class STANDARD_IA

# List recent backups
aws s3 ls "$BUCKET/"
```

### Restore from AOF

```bash
# 1. Stop FenicDB
sudo systemctl stop fenicdb

# 2. Replace AOF file
sudo cp /backup/fenicdb-aof-20260125.aof /var/lib/fenicdb/appendonly.aof
sudo chown fenicdb:fenicdb /var/lib/fenicdb/appendonly.aof

# 3. Start FenicDB (will replay AOF on startup)
sudo systemctl start fenicdb

# 4. Verify
redis-cli DBSIZE
redis-cli INFO
```

---

## SQLite Database Backup

### Location
Default: `./data/stats.db`

Contains:
- Dashboard statistics (CPU, memory, commands)
- ACL users and permissions
- Access logs
- Active sessions

### Backup Methods

#### 1. SQLite `.backup` Command (Recommended)
```bash
#!/bin/bash
# backup-sqlite.sh

DATE=$(date +%Y%m%d-%H%M%S)
SOURCE="/var/lib/fenicdb/stats.db"
DEST="/backup/fenicdb/stats-$DATE.db"

# Use SQLite's built-in backup (safe while DB is in use)
sqlite3 "$SOURCE" ".backup '$DEST'"

if [ $? -eq 0 ]; then
    echo "✓ SQLite backup successful: $DEST"
    ls -lh "$DEST"
else
    echo "✗ SQLite backup failed!"
    exit 1
fi
```

#### 2. File Copy (FenicDB Stopped)
```bash
# Only safe if FenicDB is stopped
sudo systemctl stop fenicdb
sudo cp /var/lib/fenicdb/stats.db /backup/fenicdb/stats-$(date +%Y%m%d).db
sudo systemctl start fenicdb
```

#### 3. Automated Backup Script
```bash
#!/bin/bash
# full-backup.sh - Backup both AOF and SQLite

BACKUP_DIR="/backup/fenicdb"
DATE=$(date +%Y%m%d-%H%M%S)

mkdir -p "$BACKUP_DIR"

# Backup AOF
echo "Backing up AOF..."
gzip -c /var/lib/fenicdb/appendonly.aof > "$BACKUP_DIR/aof-$DATE.aof.gz"

# Backup SQLite
echo "Backing up SQLite..."
sqlite3 /var/lib/fenicdb/stats.db ".backup '$BACKUP_DIR/stats-$DATE.db'"

# Create manifest
cat > "$BACKUP_DIR/manifest-$DATE.txt" <<EOF
Backup Date: $(date)
AOF Size: $(du -h "$BACKUP_DIR/aof-$DATE.aof.gz" | cut -f1)
SQLite Size: $(du -h "$BACKUP_DIR/stats-$DATE.db" | cut -f1)
EOF

echo "✓ Full backup complete"
ls -lh "$BACKUP_DIR/"*-$DATE.*
```

### Restore SQLite

```bash
# 1. Stop FenicDB
sudo systemctl stop fenicdb

# 2. Restore backup
sudo cp /backup/fenicdb/stats-20260125.db /var/lib/fenicdb/stats.db
sudo chown fenicdb:fenicdb /var/lib/fenicdb/stats.db

# 3. Start FenicDB
sudo systemctl start fenicdb

# 4. Verify dashboard
curl http://localhost:8081/health
```

---

## Full System Backup

### Combined Backup Script

```bash
#!/bin/bash
# fenicdb-full-backup.sh

set -e  # Exit on error

BACKUP_ROOT="/backup/fenicdb"
TIMESTAMP=$(date +%Y%m%d-%H%M%S)
BACKUP_DIR="$BACKUP_ROOT/$TIMESTAMP"

echo "=== FenicDB Full Backup ==="
echo "Timestamp: $TIMESTAMP"

# Create backup directory
mkdir -p "$BACKUP_DIR"

# 1. Backup AOF
echo "→ Backing up AOF..."
gzip -c /var/lib/fenicdb/appendonly.aof > "$BACKUP_DIR/appendonly.aof.gz"

# 2. Backup SQLite
echo "→ Backing up SQLite..."
sqlite3 /var/lib/fenicdb/stats.db ".backup '$BACKUP_DIR/stats.db'"

# 3. Backup configuration
echo "→ Backing up configuration..."
if [ -f /etc/systemd/system/fenicdb.service ]; then
    cp /etc/systemd/system/fenicdb.service "$BACKUP_DIR/fenicdb.service"
fi

# 4. Create checksum
echo "→ Creating checksums..."
cd "$BACKUP_DIR"
sha256sum * > checksums.txt

# 5. Create manifest
cat > "$BACKUP_DIR/MANIFEST.txt" <<EOF
FenicDB Backup Manifest
=======================
Date: $(date)
Hostname: $(hostname)
FenicDB Version: 1.0.0

Files:
$(ls -lh | tail -n +2)

Checksums:
$(cat checksums.txt)
EOF

# 6. Calculate total size
TOTAL_SIZE=$(du -sh "$BACKUP_DIR" | cut -f1)

echo "✓ Backup complete!"
echo "  Location: $BACKUP_DIR"
echo "  Size: $TOTAL_SIZE"

# 7. Cleanup old backups (keep last 14 days)
find "$BACKUP_ROOT" -maxdepth 1 -type d -mtime +14 -exec rm -rf {} \;

# 8. Optional: Upload to remote storage
# rsync -avz "$BACKUP_DIR" user@backup-server:/backups/fenicdb/
# aws s3 sync "$BACKUP_DIR" s3://my-bucket/fenicdb/$TIMESTAMP/
```

### Cron Schedule

```bash
# /etc/cron.d/fenicdb-backup

# Full backup daily at 2 AM
0 2 * * * fenicdb /opt/fenicdb/scripts/fenicdb-full-backup.sh >> /var/log/fenicdb-backup.log 2>&1

# Quick AOF backup every 6 hours
0 */6 * * * fenicdb gzip -c /var/lib/fenicdb/appendonly.aof > /backup/fenicdb/quick/aof-$(date +\%Y\%m\%d-\%H00).aof.gz
```

---

## Disaster Recovery

### Full Restore Procedure

```bash
#!/bin/bash
# fenicdb-restore.sh

BACKUP_DIR="/backup/fenicdb/20260125-140500"

echo "=== FenicDB Disaster Recovery ==="
echo "Restoring from: $BACKUP_DIR"

# 1. Stop FenicDB
echo "→ Stopping FenicDB..."
sudo systemctl stop fenicdb

# 2. Verify checksums
echo "→ Verifying backup integrity..."
cd "$BACKUP_DIR"
sha256sum -c checksums.txt || { echo "✗ Checksum verification failed!"; exit 1; }

# 3. Restore AOF
echo "→ Restoring AOF..."
gunzip -c appendonly.aof.gz > /var/lib/fenicdb/appendonly.aof
sudo chown fenicdb:fenicdb /var/lib/fenicdb/appendonly.aof

# 4. Restore SQLite
echo "→ Restoring SQLite..."
cp stats.db /var/lib/fenicdb/stats.db
sudo chown fenicdb:fenicdb /var/lib/fenicdb/stats.db

# 5. Start FenicDB
echo "→ Starting FenicDB..."
sudo systemctl start fenicdb

# 6. Wait for startup
sleep 5

# 7. Verify
echo "→ Verifying restore..."
if curl -s http://localhost:8081/health | grep -q "healthy"; then
    echo "✓ Restore successful!"
    redis-cli DBSIZE
else
    echo "✗ Restore failed - check logs"
    sudo journalctl -u fenicdb -n 50
    exit 1
fi
```

---

## Backup Best Practices

### 1. **3-2-1 Rule**
- 3 copies of data
- 2 different media types
- 1 offsite copy

### 2. **Test Restores Regularly**
```bash
# Monthly restore test
./fenicdb-restore.sh --test --backup /backup/fenicdb/latest
```

### 3. **Monitor Backup Success**
```bash
# Send alert on backup failure
if ! ./fenicdb-full-backup.sh ; then
    echo "FenicDB backup failed!" | mail -s "ALERT: Backup Failure" admin@example.com
fi
```

### 4. **Automate to S3/Backblaze**
```bash
# .env file
export AWS_ACCESS_KEY_ID=xxx
export AWS_SECRET_ACCESS_KEY=xxx
export BACKUP_BUCKET=s3://my-backups/fenicdb

# Upload after successful backup
aws s3 sync /backup/fenicdb/$TIMESTAMP s3://my-backups/fenicdb/$TIMESTAMP/
```

### 5. **Retention Policy**
```
- Hourly: Keep last 24 hours
- Daily: Keep last 7 days
- Weekly: Keep last 4 weeks
- Monthly: Keep last 12 months
```

---

## Monitoring Backup Health

### Check Last Backup
```bash
ls -lht /backup/fenicdb/ | head -5
```

### Backup Size Growth
```bash
du -sh /backup/fenicdb/*
```

### Verify Backup Integrity
```bash
cd /backup/fenicdb/20260125-140500
sha256sum -c checksums.txt
```

### Alert on Missing Backup
```bash
#!/bin/bash
# check-backup-freshness.sh

BACKUP_DIR="/backup/fenicdb"
MAX_AGE_HOURS=26  # Alert if no backup in last 26 hours

LATEST=$(find $BACKUP_DIR -maxdepth 1 -type d | sort -r | head -2 | tail -1)
LATEST_TIME=$(stat -c %Y "$LATEST")
NOW=$(date +%s)
AGE_HOURS=$(( ($NOW - $LATEST_TIME) / 3600 ))

if [ $AGE_HOURS -gt $MAX_AGE_HOURS ]; then
    echo "⚠️  WARNING: Last backup is $AGE_HOURS hours old!"
    # Send alert
else
    echo "✓ Backup is fresh (${AGE_HOURS}h old)"
fi
```

---

## Quick Reference

| Task | Command |
|------|---------|
| Backup AOF | `gzip -c /var/lib/fenicdb/appendonly.aof > backup.aof.gz` |
| Backup SQLite | `sqlite3 stats.db ".backup backup.db"` |
| Restore AOF | `sudo cp backup.aof /var/lib/fenicdb/appendonly.aof` |
| Restore SQLite | `sudo cp backup.db /var/lib/fenicdb/stats.db` |
| Verify backup | `sha256sum -c checksums.txt` |
| Test restore | `./fenicdb-restore.sh --test` |
