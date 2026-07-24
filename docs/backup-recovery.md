# Advanced Backup & Recovery - Production Deployment Guide

## Enterprise RDB Snapshots

### Architecture

FenicDB uses per-CPU-core sharding for maximum performance. Each core maintains independent storage:
- Core 0: Primary (dashboard, admin)
- Core 1-N: Data shards

### Snapshot Commands

#### SAVE (Synchronous)
```bash
redis-cli SAVE
```
- Creates `dump.rdb.coreN` for each core with data
- **Blocking operation** - use only in maintenance windows
- Call `merge-rdb.sh` after to create unified snapshot

#### BGSAVE (Background)
```bash
redis-cli BGSAVE
```
- Non-blocking background snapshot
- Creates per-core files
- Safe for production use

#### BGREWRITEAOF (Recommended for Production)
```bash
redis-cli BGREWRITEAOF
```
- Compacts append-only file
- Works across all cores automatically
- Non-blocking, safe for production

### Production Workflow

**Option 1: Scheduled Snapshots (Recommended)**
```bash
# Add to cron
0 2 * * * /path/to/fenicdb/bin/merge-rdb.sh
```

**Option 2: Manual Snapshot**
```bash
# 1. Trigger save on all cores
redis-cli BGSAVE

# 2. Wait for completion (check logs)
tail -f /var/log/fenicdb.log | grep "RDB:"

# 3. Merge cores
./bin/merge-rdb.sh

# 4. Backup merged file
cp data/dump.rdb /backup/dump-$(date +%Y%m%d).rdb
```

**Option 3: AOF Only (Simplest)**
```bash
# Set environment
export FENICDB_AOF_ENABLED=true
export FENICDB_AOF_SYNC=everysec

# Periodic compaction
redis-cli BGREWRITEAOF
```

### Disaster Recovery

#### Restore from RDB
```bash
# 1. Stop FenicDB
systemctl stop fenicdb

# 2. Place dump.rdb in data directory  
cp /backup/dump-20260126.rdb /var/lib/fenicdb/dump.rdb

# 3. Clear AOF (optional, to use RDB)
rm /var/lib/fenicdb/appendonly.aof

# 4. Start FenicDB
systemctl start fenicdb
```

#### Restore from AOF
```bash
# AOF takes precedence over RDB
# Just ensure appendonly.aof exists and restart
systemctl restart fenicdb
```

### Monitoring

**Check RDB Files**
```bash
ls -lh data/dump.rdb*
```

**Check Last Save Time**
```bash
redis-cli LASTSAVE
```

**Verify Snapshot Contents** (using redis-check-rdb if available)
```bash
redis-check-rdb data/dump.rdb
```

### Performance Tuning

**High-Write Workload**
```bash
# Use AOF with fsync every second
export FENICDB_AOF_SYNC=everysec

# Periodic background rewrite
# Add to cron: 0 */4 * * *
redis-cli BGREWRITEAOF
```

**Snapshot-Heavy Workload**
```bash
# Disable AOF, use scheduled RDB
export FENICDB_AOF_ENABLED=false

# Daily snapshots via cron
0 1 * * * redis-cli BGSAVE && sleep 60 && /path/to/merge-rdb.sh
```

### High Availability Setup

**Primary-Replica with Snapshots**
```bash
# Primary: Enable both AOF and RDB
export FENICDB_AOF_ENABLED=true
export FENICDB_AOF_SYNC=everysec

# Schedule hourly RDB merge
0 * * * * /app/bin/merge-rdb.sh

# Replica: Sync from primary AOF
# (Replication setup separate)
```

### Troubleshooting

**Snapshot files are small / empty**
- Data is sharded across cores
- Run `merge-rdb.sh` to combine
- Check `data/dump.rdb.core*` for individual files

**"No keys found" after restart**
- Ensure `dump.rdb` is in data directory
- Check AOF is not empty (takes precedence)
- Verify file permissions

**Performance impact during SAVE**
- Use `BGSAVE` instead (background)
- Or schedule during low-traffic periods
- Consider AOF-only mode for write-heavy loads

### File Locations

- RDB Files: `./data/dump.rdb.core*`
- Merged RDB: `./data/dump.rdb`
- AOF: `./data/appendonly.aof`
- Merge Tool: `./bin/merge-rdb.sh`

### Environment Variables

```bash
# RDB path (default: ./data/dump.rdb)
export FENICDB_RDB_PATH=/var/lib/fenicdb/dump.rdb

# AOF path (default: ./data/appendonly.aof)
export FENICDB_AOF_PATH=/var/lib/fenicdb/appendonly.aof

# Sync policy: always|everysec|no (default: everysec)
export FENICDB_AOF_SYNC=everysec
```

### Best Practices

1. **Always use BGSAVE in production** (never SAVE)
2. **Run merge-rdb.sh after BGSAVE completes**
3. **Keep both AOF and RDB enabled** for maximum durability
4. **Automate snapshots via cron**
5. **Test recovery procedures regularly**
6. **Monitor snapshot file sizes** for growth trends
7. **Rotate old snapshots** (keep last 7 days minimum)

### Enterprise Backup Strategy

```bash
#!/bin/bash
# /etc/cron.daily/fenicdb-backup.sh

# Snapshot
redis-cli BGSAVE
sleep 120  # Wait for completion

# Merge cores
/app/bin/merge-rdb.sh

# Backup with timestamp
BACKUP_DIR=/backup/fenicdb
mkdir -p $BACKUP_DIR
cp /var/lib/fenicdb/dump.rdb $BACKUP_DIR/dump-$(date +%Y%m%d-%H%M).rdb
cp /var/lib/fenicdb/append only.aof $BACKUP_DIR/aof-$(date +%Y%m%d-%H%M).aof

# Rotate (keep 30 days)
find $BACKUP_DIR -name "dump-*.rdb" -mtime +30 -delete
find $BACKUP_DIR -name "aof-*.aof" -mtime +30 -delete

# Upload to S3 (if configured)
if [ ! -z "$S3_BUCKET" ]; then
    aws s3 cp $BACKUP_DIR/dump-$(date +%Y%m%d-%H%M).rdb \
        s3://$S3_BUCKET/fenicdb/
fi
```
