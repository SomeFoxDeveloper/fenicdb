# FenicDB Usage Guide

Complete guide to running and configuring FenicDB using environment variables and configuration options.

## Quick Start

```bash
# Run with default settings
./fenicdb

# Run with custom port
FENICDB_PORT=7000 ./fenicdb

# Run with dashboard enabled
FENICDB_DASHBOARD_MODE=true ./fenicdb
```

---

## Environment Variables Reference

### 🌐 Network Configuration

#### `FENICDB_PORT`
- **Default**: `6379`
- **Description**: TCP port for Redis protocol connections
- **Example**: `FENICDB_PORT=7000 ./fenicdb`

#### `FENICDB_BIND`
- **Default**: `0.0.0.0`
- **Description**: IP address to bind to
- **Example**: `FENICDB_BIND=127.0.0.1 ./fenicdb` (localhost only)

#### `FENICDB_UNIX_SOCKET`
- **Default**: `/tmp/fenicdb.sock`
- **Description**: Unix socket path for ultra-low latency local connections
- **Example**: `FENICDB_UNIX_SOCKET=/var/run/fenicdb.sock ./fenicdb`

#### `FENICDB_MAX_CONNECTIONS`
- **Default**: `0` (unlimited)
- **Description**: Maximum number of concurrent client connections
- **Example**: `FENICDB_MAX_CONNECTIONS=1000 ./fenicdb`

---

### ⚡ Performance Configuration

#### `FENICDB_THREADS`
- **Default**: Number of CPU cores
- **Description**: Number of worker threads (uses SO_REUSEPORT for kernel load balancing)
- **Example**: `FENICDB_THREADS=4 ./fenicdb`

#### `FENICDB_SHARED_STORAGE`
- **Default**: `false`
- **Description**: Enable shared storage mode (keys visible across all cores)
  - `false`: Per-core isolated storage (better performance, keys are core-local)
  - `true`: Shared storage across cores (cross-core key visibility)
- **Example**: `FENICDB_SHARED_STORAGE=true ./fenicdb`

#### `FENICDB_IDLE_TIMEOUT`
- **Default**: `0` (no timeout)
- **Description**: Idle connection timeout in seconds
- **Example**: `FENICDB_IDLE_TIMEOUT=300 ./fenicdb` (5 minutes)

#### `FENICDB_RPS_LIMIT`
- **Default**: `0` (no limit)
- **Description**: Requests per second limit per connection
- **Example**: `FENICDB_RPS_LIMIT=10000 ./fenicdb`

#### `FENICDB_MAX_RPS`
- **Default**: `1000` (free tier limit)
- **Description**: **Global** requests per second limit for the entire server. This is the main throughput limit!
- **⚠️ Important**: This defaults to 1000 RPS. For benchmarking or high-performance use, set to 0.
- **Examples**:
  ```bash
  # Set to 0 for unlimited (benchmarking/production)
  FENICDB_MAX_RPS=0 ./fenicdb

  # Or set a very high limit
  FENICDB_MAX_RPS=1000000 ./fenicdb

  # Or set a very low limit (testing/dev)
  FENICDB_MAX_RPS=10 ./fenicdb
  ```

---

### 💾 Memory Configuration

#### `FENICDB_MAX_MEMORY`
- **Default**: `0` (unlimited)
- **Description**: Maximum memory usage in megabytes
- **Example**: `FENICDB_MAX_MEMORY=2048 ./fenicdb` (2GB limit)

#### `FENICDB_MLOCK`
- **Default**: `false`
- **Description**: Lock memory to prevent swapping (Linux only)
- **Example**: `FENICDB_MLOCK=true ./fenicdb`
- **Note**: Requires `ulimit -l unlimited` or sufficient locked memory limits

---

### 💤 Auto-Sleep / Hibernation

#### `FENICDB_SLEEP_AFTER`
- **Default**: `0` (disabled)
- **Description**: Seconds of inactivity before auto-hibernation (saves data and exits)
- **Example**: `FENICDB_SLEEP_AFTER=3600 ./fenicdb` (sleep after 1 hour idle)
- **Use Case**: Perfect for serverless/container environments to save resources

---

### 📝 Persistence Configuration

#### `FENICDB_AOF_PATH`
- **Default**: `./data/appendonly.aof`
- **Description**: Path to Append-Only File for persistence
- **Example**: `FENICDB_AOF_PATH=/var/lib/fenicdb/aof ./fenicdb`

#### `FENICDB_SNAPSHOT_INTERVAL`
- **Default**: `30`
- **Description**: Snapshot interval in seconds (if snapshots enabled)
- **Example**: `FENICDB_SNAPSHOT_INTERVAL=60 ./fenicdb`

---

### 📊 Dashboard & Monitoring

#### `FENICDB_DASHBOARD_MODE`
- **Default**: `false`
- **Description**: Enable web dashboard with analytics (runs on port 8081)
- **Example**: `FENICDB_DASHBOARD_MODE=true ./fenicdb`
- **Access**: http://localhost:8081

---

### 🔐 Security Configuration

#### `FENICDB_PASSWORD`
- **Default**: None (no authentication)
- **Description**: Simple password authentication
- **Example**: `FENICDB_PASSWORD=mysecretpass ./fenicdb`

#### `FENICDB_ACL_USERS`
- **Default**: None
- **Description**: Comma-separated list of users with format `username:password:permission`
- **Permissions**: `admin`, `write`, `read`, `dashboard`, `viewer`
- **Example**: 
  ```bash
  FENICDB_ACL_USERS="admin:pass123:admin,user1:pass456:write,viewer:pass789:read" ./fenicdb
  ```

#### `FENICDB_IP_WHITELIST`
- **Default**: None (all IPs allowed)
- **Description**: Comma-separated list of allowed IP addresses
- **Example**: `FENICDB_IP_WHITELIST="127.0.0.1,192.168.1.0/24" ./fenicdb`

---

### 🔒 TLS/SSL Configuration

#### `FENICDB_TLS_CERT`
- **Default**: None
- **Description**: Path to TLS certificate file
- **Example**: `FENICDB_TLS_CERT=./certs/server.crt`

#### `FENICDB_TLS_KEY`
- **Default**: None
- **Description**: Path to TLS private key file
- **Example**: `FENICDB_TLS_KEY=./certs/server.key`

#### `FENICDB_TLS_PORT`
- **Default**: `6380`
- **Description**: Port for TLS connections
- **Example**: `FENICDB_TLS_PORT=6380`

#### `FENICDB_MTLS_ENABLED`
- **Default**: `false`
- **Description**: Enable mutual TLS (client certificate verification)
- **Example**: `FENICDB_MTLS_ENABLED=true`

#### `FENICDB_TLS_CA_CERT`
- **Default**: None
- **Description**: Path to CA certificate for mTLS client verification
- **Example**: `FENICDB_TLS_CA_CERT=./certs/ca.crt`

---

### 🗜️ Compression Configuration

#### `FENICDB_ADAPTIVE_MEMORY`
- **Default**: `false`
- **Description**: Enable adaptive memory compression (monitors RAM usage)
- **Example**: `FENICDB_ADAPTIVE_MEMORY=true ./fenicdb`

#### `FENICDB_STORAGE_COMPACTOR`
- **Default**: `false`
- **Description**: Enable storage compactor (monitors disk usage)
- **Example**: `FENICDB_STORAGE_COMPACTOR=true ./fenicdb`

---

### 📦 Backup Configuration

#### `FENICDB_BACKUP_ENABLED`
- **Default**: `true`
- **Description**: Enable automatic backups
- **Example**: `FENICDB_BACKUP_ENABLED=false ./fenicdb`

#### `FENICDB_BACKUP_INTERVAL`
- **Default**: `3600` (1 hour)
- **Description**: Backup interval in seconds
- **Example**: `FENICDB_BACKUP_INTERVAL=1800 ./fenicdb` (30 minutes)

---

### 🐛 Debugging

#### `RUST_LOG`
- **Default**: `info`
- **Description**: Logging level
- **Levels**: `error`, `warn`, `info`, `debug`, `trace`
- **Example**: `RUST_LOG=debug ./fenicdb`

---

## Common Usage Examples

### Production Server
```bash
# High-performance production setup
FENICDB_PORT=6379 \
FENICDB_THREADS=8 \
FENICDB_MAX_MEMORY=4096 \
FENICDB_MAX_CONNECTIONS=10000 \
FENICDB_DASHBOARD_MODE=true \
FENICDB_PASSWORD=production_secret \
./fenicdb
```

### Development Server
```bash
# Local development with dashboard
FENICDB_PORT=6379 \
FENICDB_BIND=127.0.0.1 \
FENICDB_DASHBOARD_MODE=true \
RUST_LOG=debug \
./fenicdb
```

### Secure TLS Server
```bash
# TLS-enabled server with authentication
FENICDB_PORT=6379 \
FENICDB_TLS_PORT=6380 \
FENICDB_TLS_CERT=./certs/server.crt \
FENICDB_TLS_KEY=./certs/server.key \
FENICDB_PASSWORD=secure_password \
./fenicdb
```

### Serverless / Container Mode
```bash
# Auto-sleep after 30 minutes of inactivity
FENICDB_PORT=6379 \
FENICDB_SLEEP_AFTER=1800 \
FENICDB_MAX_MEMORY=512 \
./fenicdb
```

### Multi-Core Shared Storage
```bash
# Shared storage across all cores
FENICDB_THREADS=16 \
FENICDB_SHARED_STORAGE=true \
FENICDB_MAX_MEMORY=8192 \
./fenicdb
```

---

## Configuration File

You can also use a configuration file (`.env` file in the same directory):

```bash
# .env file
FENICDB_PORT=6379
FENICDB_THREADS=4
FENICDB_MAX_MEMORY=2048
FENICDB_DASHBOARD_MODE=true
FENICDB_PASSWORD=mypassword
```

Then run:
```bash
./fenicdb
```

---

## Connecting to FenicDB

### Using redis-cli
```bash
# Standard connection
redis-cli -h localhost -p 6379

# With authentication
redis-cli -h localhost -p 6379 -a mypassword

# TLS connection
redis-cli -h localhost -p 6380 --tls --cert ./certs/client.crt --key ./certs/client.key
```

### Using Unix Socket (Ultra-Low Latency)
```bash
redis-cli -s /tmp/fenicdb.sock
```

---

## Dashboard Access

When `FENICDB_DASHBOARD_MODE=true`, access the web dashboard at:

**URL**: `http://localhost:8081`

Features:
- Real-time metrics (CPU, RAM, disk usage)
- Command timeline and analytics
- User management (ACL)
- Security audit logs
- Performance graphs

---

## Systemd Service Example

Create `/etc/systemd/system/fenicdb.service`:

```ini
[Unit]
Description=FenicDB - High Performance Key-Value Store
After=network.target

[Service]
Type=simple
User=fenicdb
WorkingDirectory=/opt/fenicdb
Environment="FENICDB_PORT=6379"
Environment="FENICDB_THREADS=8"
Environment="FENICDB_MAX_MEMORY=4096"
Environment="FENICDB_DASHBOARD_MODE=true"
ExecStart=/opt/fenicdb/fenicdb
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
```

Enable and start:
```bash
sudo systemctl enable fenicdb
sudo systemctl start fenicdb
sudo systemctl status fenicdb
```

---

## Performance Tips

1. **Use Unix Sockets** for local connections (lowest latency)
2. **Set FENICDB_THREADS** to match your CPU cores
3. **Enable FENICDB_SHARED_STORAGE** only if you need cross-core key visibility
4. **Set FENICDB_MAX_MEMORY** to prevent OOM issues
5. **Use TLS** only when needed (adds latency)
6. **Enable FENICDB_DASHBOARD_MODE** for monitoring in production

---

## Troubleshooting

### Port Already in Use
```bash
# Check what's using the port
sudo lsof -i :6379

# Use a different port
FENICDB_PORT=7000 ./fenicdb
```

### Permission Denied (Unix Socket)
```bash
# Check socket permissions
ls -l /tmp/fenicdb.sock

# Use a different socket path
FENICDB_UNIX_SOCKET=/tmp/my-fenicdb.sock ./fenicdb
```

### Memory Issues
```bash
# Set a memory limit
FENICDB_MAX_MEMORY=1024 ./fenicdb

# Enable adaptive compression
FENICDB_ADAPTIVE_MEMORY=true ./fenicdb
```

---

## Support

For more information, check:
- `docs/` folder for additional documentation
- `deployment/` folder for deployment examples
- GitHub issues for community support
