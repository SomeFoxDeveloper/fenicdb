# FenicDB Production Deployment Guide

## Prerequisites

- Linux server (Ubuntu 20.04+ or Debian 11+ recommended)
- Rust toolchain (for building from source)
- Redis CLI tools (for management)
- TLS certificates (for production security)

## Installation

### 1. Create FenicDB User

```bash
sudo useradd -r -s /bin/false fenicdb
```

### 2. Create Directories

```bash
sudo mkdir -p /opt/fenicdb/{bin,data,certs,logs}
sudo chown -R fenicdb:fenicdb /opt/fenicdb
```

### 3. Build and Install

```bash
# Build release binary
cargo build --release

# Install binary
sudo cp target/release/fenicdb /opt/fenicdb/bin/
sudo chown fenicdb:fenicdb /opt/fenicdb/bin/fenicdb
sudo chmod +x /opt/fenicdb/bin/fenicdb
```

### 4. Configure TLS (Recommended)

**Generate self-signed certificate (development):**

```bash
cd /opt/fenicdb/certs
sudo openssl req -x509 -newkey rsa:4096 -nodes \
  -keyout key.pem -out cert.pem -days 365 \
  -subj "/CN=fenicdb.local"
sudo chown fenicdb:fenicdb *.pem
```

**Or use Let's Encrypt (production):**

```bash
sudo certbot certonly --standalone -d yourdomain.com
sudo cp /etc/letsencrypt/live/yourdomain.com/fullchain.pem /opt/fenicdb/certs/cert.pem
sudo cp /etc/letsencrypt/live/yourdomain.com/privkey.pem /opt/fenicdb/certs/key.pem
sudo chown fenicdb:fenicdb /opt/fenicdb/certs/*.pem
```

### 5. Generate Secure Password

**Using UK NCSC password standards (12+ characters):**

```bash
# Generate random password
openssl rand -base64 24
```

**Update systemd service:**

```bash
sudo nano /etc/systemd/system/fenicdb.service
# Set: Environment="FENICDB_PASSWORD=<your_generated_password>"
```

### 6. Install Systemd Service

```bash
sudo cp deployment/fenicdb.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable fenicdb
sudo systemctl start fenicdb
```

### 7. Verify Installation

```bash
sudo systemctl status fenicdb
redis-cli -p 6379 -a <your_password> PING
```

## Security Configuration

### Password Policy

FenicDB now enforces UK NCSC password standards:
- Minimum 12 characters
- Blocks common passwords
- No simple patterns

### TLS Configuration

Edit `/etc/systemd/system/fenicdb.service`:

```ini
Environment="FENICDB_TLS=true"
Environment="FENICDB_TLS_CERT=/opt/fenicdb/certs/cert.pem"
Environment="FENICDB_TLS_KEY=/opt/fenicdb/certs/key.pem"
```

Restart service:
```bash
sudo systemctl restart fenicdb
```

## Backup Configuration

### Automated Backups

**Setup cron job:**

```bash
sudo crontab -e -u fenicdb
```

**Add daily backup at 2 AM:**

```cron
0 2 * * * /opt/fenicdb/deployment/backup.sh >> /opt/fenicdb/logs/backup.log 2>&1
```

**Configure backup:**

```bash
export FENICDB_BACKUP_DIR=/var/backups/fenicdb
export FENICDB_BACKUP_RETENTION=30  # days
export FENICDB_BACKUP_COMPRESS=true
```

## Monitoring

### Health Checks

**Manual health check:**

```bash
/opt/fenicdb/deployment/health-check.sh
```

**Setup monitoring (with systemd timer):**

Create `/etc/systemd/system/fenicdb-health.timer`:

```ini
[Unit]
Description=FenicDB Health Check Timer

[Timer]
OnBootSec=5min
OnUnitActiveSec=5min

[Install]
WantedBy=timers.target
```

Create `/etc/systemd/system/fenicdb-health.service`:

```ini
[Unit]
Description=FenicDB Health Check

[Service]
Type=oneshot
ExecStart=/opt/fenicdb/deployment/health-check.sh
```

Enable:
```bash
sudo systemctl enable --now fenicdb-health.timer
```

### Dashboard Access

Dashboard runs on port 8081 by default.

**Secure with reverse proxy (nginx):**

```nginx
server {
    listen 443 ssl;
    server_name dashboard.yourdomain.com;
    
    ssl_certificate /path/to/cert.pem;
    ssl_certificate_key /path/to/key.pem;
    
    location / {
        proxy_pass http://127.0.0.1:8081;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
    }
}
```

## Performance Tuning

### System Limits

Edit `/etc/security/limits.conf`:

```
fenicdb soft nofile 65536
fenicdb hard nofile 65536
fenicdb soft memlock unlimited
fenicdb hard memlock unlimited
```

### Kernel Parameters

Edit `/etc/sysctl.conf`:

```ini
net.core.somaxconn = 32768
net.ipv4.tcp_max_syn_backlog = 8192
vm.overcommit_memory = 1
```

Apply:
```bash
sudo sysctl -p
```

## Load Testing

**Run performance baseline:**

```bash
cd /opt/fenicdb
./tests/load-test.sh
```

**Expected performance (typical hardware):**
- SET: 100,000+ ops/sec
- GET: 150,000+ ops/sec
- HSET: 80,000+ ops/sec

## Troubleshooting

### Check logs

```bash
sudo journalctl -u fenicdb -f
```

### Verify connectivity

```bash
redis-cli -p 6379 -a <password> INFO server
```

### Check resource usage

```bash
sudo systemctl status fenicdb
```

### AOF recovery

If FenicDB fails to start, check AOF integrity:

```bash
redis-check-aof --fix /opt/fenicdb/data/appendonly.aof
```

## Maintenance

### Restart service

```bash
sudo systemctl restart fenicdb
```

### View backups

```bash
ls -lh /var/backups/fenicdb/
```

### Restore from backup

```bash
sudo systemctl stop fenicdb
gunzip -c /var/backups/fenicdb/appendonly_TIMESTAMP.aof.gz > /opt/fenicdb/data/appendonly.aof
sudo chown fenicdb:fenicdb /opt/fenicdb/data/appendonly.aof
sudo systemctl start fenicdb
```

## Support

For issues and feature requests:
- Check logs: `journalctl -u fenicdb`
- Run health check: `./deployment/health-check.sh`
- Test connectivity: `redis-cli -p 6379 PING`
