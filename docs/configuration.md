# FenicDB Configuration Guide

FenicDB is configured primarily through environment variables. This document lists all supported configuration flags.

---

## Core Server

| Variable | Default | Description |
|----------|---------|-------------|
| `FENICDB_BIND` | `0.0.0.0` | IP address to bind the server to |
| `FENICDB_PORT` | `6379` | Port for Redis-compatible connections |
| `FENICDB_THREADS` | `1` | Number of worker threads (shards). Default is single-threaded for consistency. |
| `FENICDB_MAXMEMORY` | `unlimited` | Maximum memory limit (e.g., `100mb`, `1gb`). Enables read-only mode when exceeded. |
| `FENICDB_CLUSTER_NAME` | `Local` | Name of the cluster (for dashboard display) |

---

## Persistence (AOF & Snapshots)

| Variable | Default | Description |
|----------|---------|-------------|
| `FENICDB_SNAPSHOT` | `true` | Enable/disable periodic RDB-style snapshots (`true`/`false` or `1`/`0`) |
| `FENICDB_SNAPSHOT_INTERVAL` | `60` | Seconds between snapshot saves |
| `FENICDB_RDB_PATH` | `./data/dump.rdb` | Base path for RDB snapshot files. Per-core files are `dump.coreN.rdb`. |
| `FENICDB_AOF_PATH` | `./data/appendonly.aof` | Path for AOF (Append Only File) log |

---

## TLS / Security

| Variable | Default | Description |
|----------|---------|-------------|
| `FENICDB_TLS` | `false` | Enable TLS (`true`/`1`) |
| `FENICDB_TLS_CERT` | *(none)* | Path to TLS certificate file (PEM) |
| `FENICDB_TLS_KEY` | *(none)* | Path to TLS private key file (PEM) |
| `FENICDB_TLS_PORT` | `6380` | Port for TLS connections |
| `FENICDB_TLS_ONLY` | `false` | If `true`, disable plain TCP and only allow TLS |

---

## Authentication & ACL

| Variable | Default | Description |
|----------|---------|-------------|
| `FENICDB_PASSWORD` | *(none)* | Simple password for `AUTH` command. If set, authentication is required. |
| `FENICDB_REQUIRE_AUTH` | `false` | Force authentication even without a password set (e.g., for ACL users) |
| `FENICDB_ACL_FILE` | *(none)* | Path to ACL configuration file |

---

## Rate Limiting

| Variable | Default | Description |
|----------|---------|-------------|
| `FENICDB_RATE_LIMIT_ENABLED` | `true` | Enable/disable rate limiting |
| `FENICDB_RATE_LIMIT_MAX_ATTEMPTS` | `5` | Max failed auth attempts before lockout |
| `FENICDB_RATE_LIMIT_WINDOW_SECS` | `60` | Time window (seconds) for tracking attempts |
| `FENICDB_RATE_LIMIT_LOCKOUT_SECS` | `300` | Lockout duration (seconds) after exceeding limit |

---

## Connection Limits

| Variable | Default | Description |
|----------|---------|-------------|
| `FENICDB_MAX_CONNECTIONS` | `10000` | Maximum total concurrent connections |
| `FENICDB_MAX_CONNECTIONS_PER_IP` | `100` | Maximum connections per IP address |

---

## Audit Logging

| Variable | Default | Description |
|----------|---------|-------------|
| `FENICDB_AUDIT_LOG` | *(none)* | Path to audit log file. If set, enables audit logging. |
| `FENICDB_AUDIT_SIGNING_KEY` | *(none)* | HMAC key for signing audit entries (recommended for tamper-proofing) |

---

## Stats & Monitoring

| Variable | Default | Description |
|----------|---------|-------------|
| `FENICDB_STATS_PORT` | `8080` | Port for the HTTP stats/dashboard server |
| `FENICDB_STATS_DB_PATH` | `./data/fenicdb_stats.db` | Path to stats database (SQLite) |
| `FENICDB_HEALTH_AUTH` | *(none)* | Basic auth for `/health` endpoints (format: `user:password`) |

---

## Dashboard

| Variable | Default | Description |
|----------|---------|-------------|
| `FENICDB_DASHBOARD_MODE` | `false` | Enable the web dashboard (`true`/`1`) |
| `FENICDB_DASHBOARD_PORT` | `8081` | Port for the enterprise dashboard (WebSocket on `/ws`) |
| `FENICDB_DASHBOARD_ALLOWED_IPS` | *(all)* | Comma-separated IP/CIDR whitelist for dashboard access |

---

## Secrets Management (HashiCorp Vault)

| Variable | Default | Description |
|----------|---------|-------------|
| `FENICDB_SECRETS_BACKEND` | `env` | Secrets backend: `env` (environment) or `vault` (HashiCorp Vault) |
| `FENICDB_VAULT_ADDR` | *(none)* | Vault server address (e.g., `https://vault.example.com:8200`) |
| `FENICDB_VAULT_TOKEN` | *(none)* | Vault authentication token |
| `FENICDB_VAULT_PATH` | `secret/data/fenicdb` | Path to secrets in Vault |

---

## Advanced

| Variable | Default | Description |
|----------|---------|-------------|
| `FENICDB_HASH_SEED` | *(fixed)* | Hash seed for key hashing. Set to `random` for secure randomization. |
| `FENICDB_COMPRESSION` | `0` | Enable LZ4 compression for large values (`1` to enable) |
| `FENICDB_LOWMEM` | `false` | Enable low-memory mode (reduces caching, increases I/O) |

---

## Example Usage

```bash
# Production deployment with TLS and authentication
export FENICDB_PASSWORD="supersecret"
export FENICDB_TLS=true
export FENICDB_TLS_CERT="/etc/fenicdb/server.crt"
export FENICDB_TLS_KEY="/etc/fenicdb/server.key"
export FENICDB_MAXMEMORY="4gb"
export FENICDB_SNAPSHOT=true
export FENICDB_SNAPSHOT_INTERVAL=300

./fenicdb
```

```bash
# Development (fast snapshots, no auth)
export FENICDB_SNAPSHOT_INTERVAL=5
./fenicdb
```
