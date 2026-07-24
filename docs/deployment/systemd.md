# FenicDB Systemd Service

## Installation

1. **Create service file**:
```bash
sudo nano /etc/systemd/system/fenicdb.service
```

2. **Add configuration**:
```ini
[Unit]
Description=FenicDB - High-Performance In-Memory Database
Documentation=https://github.com/yourorg/fenicdb
After=network.target

[Service]
Type=simple
User=fenicdb
Group=fenicdb
WorkingDirectory=/opt/fenicdb
ExecStart=/opt/fenicdb/fenicdb
Restart=on-failure
RestartSec=5s
StandardOutput=journal
StandardError=journal

# Environment variables
Environment="FENICDB_BIND=127.0.0.1"
Environment="FENICDB_PORT=6379"
Environment="FENICDB_DASHBOARD_MODE=true"
Environment="FENICDB_PASSWORD=your_secure_password_here"
Environment="FENICDB_AOF_PATH=/var/lib/fenicdb/appendonly.aof"
Environment="FENICDB_THREADS=4"
Environment="RUST_LOG=info"

# Security hardening
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/var/lib/fenicdb

# Resource limits
LimitNOFILE=65536
LimitNPROC=4096

[Install]
WantedBy=multi-user.target
```

## Setup Steps

### 1. Create User
```bash
sudo useradd -r -s /bin/false fenicdb
```

### 2. Create Directories
```bash
sudo mkdir -p /opt/fenicdb
sudo mkdir -p /var/lib/fenicdb
sudo chown -R fenicdb:fenicdb /opt/fenicdb /var/lib/fenicdb
```

### 3. Deploy Binary
```bash
sudo cp target/release/fenicdb /opt/fenicdb/
sudo chown fenicdb:fenicdb /opt/fenicdb/fenicdb
sudo chmod +x /opt/fenicdb/fenicdb
```

### 4. Enable and Start
```bash
sudo systemctl daemon-reload
sudo systemctl enable fenicdb
sudo systemctl start fenicdb
```

## Management Commands

```bash
# Check status
sudo systemctl status fenicdb

# View logs
sudo journalctl -u fenicdb -f

# Restart service
sudo systemctl restart fenicdb

# Stop service
sudo systemctl stop fenicdb
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `FENICDB_BIND` | `0.0.0.0` | IP address to bind to |
| `FENICDB_PORT` | `6379` | Port for Redis protocol |
| `FENICDB_DASHBOARD_MODE` | `false` | Enable web dashboard on port 8081 |
| `FENICDB_PASSWORD` | - | Password for default/viewer users |
| `FENICDB_AOF_PATH` | `./data/appendonly.aof` | Path to persistence file |
| `FENICDB_THREADS` | CPU count | Number of worker threads |
| `FENICDB_ALLOWED_IPS` | - | Comma-separated IP whitelist |
| `FENICDB_TLS` | `false` | Enable TLS on port 6380 |

## Security Recommendations

### 1. Bind to Localhost (with Reverse Proxy)
```ini
Environment="FENICDB_BIND=127.0.0.1"
```
Then use nginx/haproxy/cloudflare tunnel for external access.

### 2. IP Whitelist (Direct Exposure)
```ini
Environment="FENICDB_BIND=0.0.0.0"
Environment="FENICDB_ALLOWED_IPS=10.0.0.0/8,192.168.1.100"
```

### 3. Enable TLS
```ini
Environment="FENICDB_TLS=true"
Environment="FENICDB_TLS_CERT=/etc/fenicdb/cert.pem"
Environment="FENICDB_TLS_KEY=/etc/fenicdb/key.pem"
```

## Monitoring

### Health Check
```bash
curl http://localhost:8081/health
```

### Dashboard Access
```
http://localhost:8081
```

## Troubleshooting

### Service won't start
```bash
# Check logs
sudo journalctl -u fenicdb -n 50

# Test binary manually
sudo -u fenicdb /opt/fenicdb/fenicdb
```

### Permission errors
```bash
# Fix ownership
sudo chown -R fenicdb:fenicdb /var/lib/fenicdb

# Check SELinux (if applicable)
sudo setenforce 0  # Temporarily disable
sudo ausearch -m avc -c fenicdb  # Check denials
```

### High memory usage
```bash
# Set memory limit
echo "MemoryMax=2G" | sudo tee -a /etc/systemd/system/fenicdb.service.d/override.conf
sudo systemctl daemon-reload
sudo systemctl restart fenicdb
```
