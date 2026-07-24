//! HTTP Stats API for FenicDB Dashboard with SQLite storage
//! CockroachDB-style enterprise dashboard design

use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Instant;
use rusqlite::{Connection, params};

static START_TIME: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
static THREAD_COUNT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();

// Atomic ops/second counter for instant dashboard updates
use std::sync::atomic::{AtomicU64, Ordering};
static OPS_COUNTER: AtomicU64 = AtomicU64::new(0);
static OPS_TIMESTAMP: AtomicU64 = AtomicU64::new(0);
static OPS_PER_SEC: AtomicU64 = AtomicU64::new(0);

// Atomic counters for total commands and keys (instant dashboard, no SQLite blocking)
static TOTAL_COMMANDS: AtomicU64 = AtomicU64::new(0);
static TOTAL_KEYS: AtomicU64 = AtomicU64::new(0);

// In-memory session cache to avoid SQLite lookup on every request
// Key: session token, Value: (username, permission, expires_at_unix_seconds)
use std::sync::Mutex;
use std::collections::HashMap;
static SESSION_CACHE: std::sync::OnceLock<Mutex<HashMap<String, (String, String, u64)>>> = std::sync::OnceLock::new();

fn get_session_cache() -> &'static Mutex<HashMap<String, (String, String, u64)>> {
    SESSION_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Increment ops counter (call on every command)
pub fn inc_ops() {
    let prev = OPS_COUNTER.fetch_add(1, Ordering::Relaxed);
    TOTAL_COMMANDS.fetch_add(1, Ordering::Relaxed);
    // Debug: log every 1000 ops
    if prev % 1000 == 0 && prev > 0 {
        log::debug!("OPS_COUNTER reached {}", prev);
    }
}
/// Get current ops/second (returns last complete second's count for stable readings)
/// This resets the counter every second and returns the previous second's total
pub fn get_ops_per_sec() -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    
    let last_ts = OPS_TIMESTAMP.load(Ordering::Relaxed);
    
    // If we're in a new second, snapshot the counter
    if now > last_ts {
        // Use compare_exchange to ensure only one thread does the reset
        if OPS_TIMESTAMP.compare_exchange(last_ts, now, Ordering::SeqCst, Ordering::Relaxed).is_ok() {
            let count = OPS_COUNTER.swap(0, Ordering::Relaxed);
            OPS_PER_SEC.store(count, Ordering::Relaxed);
        }
    }
    
    // Always return the last complete second's count for stable readings
    OPS_PER_SEC.load(Ordering::Relaxed)
}

fn db_path() -> String {
    std::env::var("FENICDB_STATS_DB_PATH")
        .unwrap_or_else(|_| "./data/fenicdb_stats.db".to_string())
}

/// Set the number of threads (called from main.rs)
pub fn set_thread_count(count: usize) {
    let _ = THREAD_COUNT.set(count);
}

fn get_thread_count() -> usize {
    *THREAD_COUNT.get().unwrap_or(&1)
}

/// Initialize SQLite database with stats table (call before glommio starts)
pub fn init_db() {
    let conn = Connection::open(db_path()).expect("Failed to open stats DB");
    // Enable WAL mode for concurrent reads during writes (critical for dashboard)
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;").ok();
    conn.execute(
        "CREATE TABLE IF NOT EXISTS stats (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            total_commands INTEGER DEFAULT 0,
            total_connections INTEGER DEFAULT 0,
            total_keys INTEGER DEFAULT 0,
            memory_bytes INTEGER DEFAULT 0
        )", []
    ).expect("Failed to create stats table");
    
    conn.execute(
        "INSERT OR IGNORE INTO stats (id, total_commands, total_connections, total_keys, memory_bytes) 
         VALUES (1, 0, 0, 0, 0)", []
    ).expect("Failed to init stats");
    
    conn.execute(
        "CREATE TABLE IF NOT EXISTS command_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            command TEXT NOT NULL,
            timestamp INTEGER DEFAULT (strftime('%s', 'now'))
        )", []
    ).expect("Failed to create command_log table");
    
    // HTTP/HTTPS request log table for dashboard
    conn.execute(
        "CREATE TABLE IF NOT EXISTS http_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            method TEXT NOT NULL,
            path TEXT NOT NULL,
            status INTEGER NOT NULL,
            response_time_ms INTEGER NOT NULL,
            client_ip TEXT,
            body TEXT,
            timestamp INTEGER DEFAULT (strftime('%s', 'now'))
        )", []
    ).expect("Failed to create http_log table");
    
    // Add body column if missing (migration for existing databases)
    conn.execute("ALTER TABLE http_log ADD COLUMN body TEXT", []).ok();
    
    // Keep only last 1000 HTTP logs
    conn.execute(
        "DELETE FROM http_log WHERE id NOT IN (SELECT id FROM http_log ORDER BY id DESC LIMIT 1000)", []
    ).ok();
    
    // Security audit log table
    conn.execute(
        "CREATE TABLE IF NOT EXISTS security_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_type TEXT NOT NULL,
            severity TEXT NOT NULL,
            client_ip TEXT,
            username TEXT,
            details TEXT,
            timestamp INTEGER DEFAULT (strftime('%s', 'now'))
        )", []
    ).expect("Failed to create security_log table");
    
    // Keep only last 5000 security logs
    conn.execute(
        "DELETE FROM security_log WHERE id NOT IN (SELECT id FROM security_log ORDER BY id DESC LIMIT 5000)", []
    ).ok();
    
    // CPU/RAM/Disk history table for analytics graphs
    conn.execute(
        "CREATE TABLE IF NOT EXISTS cpu_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cpu_load REAL NOT NULL,
            mem_used INTEGER NOT NULL,
            disk_used INTEGER NOT NULL DEFAULT 0,
            timestamp INTEGER DEFAULT (strftime('%s', 'now'))
        )", []
    ).expect("Failed to create cpu_history table");
    
    // Add disk_used column if it doesn't exist (for existing databases)
    conn.execute("ALTER TABLE cpu_history ADD COLUMN disk_used INTEGER NOT NULL DEFAULT 0", []).ok();
    
    // Keep only last 7 days of CPU history (cleanup old data)
    conn.execute(
        "DELETE FROM cpu_history WHERE timestamp < strftime('%s', 'now') - 604800", []
    ).ok();
    
    // Per-core CPU history for individual core tracking
    conn.execute(
        "CREATE TABLE IF NOT EXISTS cpu_core_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            core_id INTEGER NOT NULL,
            cpu_load REAL NOT NULL,
            timestamp INTEGER DEFAULT (strftime('%s', 'now'))
        )", []
    ).expect("Failed to create cpu_core_history table");
    
    // Latency histogram data for command response times
    conn.execute(
        "CREATE TABLE IF NOT EXISTS latency_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cmd_type TEXT NOT NULL,
            latency_us INTEGER NOT NULL,
            timestamp INTEGER DEFAULT (strftime('%s', 'now'))
        )", []
    ).expect("Failed to create latency_log table");
    
    // Slow queries log for queries exceeding threshold
    conn.execute(
        "CREATE TABLE IF NOT EXISTS slow_queries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            command TEXT NOT NULL,
            latency_us INTEGER NOT NULL,
            timestamp INTEGER DEFAULT (strftime('%s', 'now'))
        )", []
    ).expect("Failed to create slow_queries table");

    // Command history (aggregated counts per 30s)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS command_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cmd_type TEXT NOT NULL,
            count INTEGER NOT NULL,
            timestamp INTEGER DEFAULT (strftime('%s', 'now'))
        )", []
    ).expect("Failed to create command_history table");
    
    // Cleanup old data from new tables
    conn.execute("DELETE FROM cpu_core_history WHERE timestamp < strftime('%s', 'now') - 604800", []).ok();
    conn.execute("DELETE FROM latency_log WHERE timestamp < strftime('%s', 'now') - 86400", []).ok(); // Keep 1 day
    conn.execute("DELETE FROM slow_queries WHERE timestamp < strftime('%s', 'now') - 604800", []).ok();
    conn.execute("DELETE FROM command_history WHERE timestamp < strftime('%s', 'now') - 604800", []).ok(); // Keep 7 days
    
    // ACL users table for dashboard hotreload (with password hash for login)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS acl_users (
            username TEXT PRIMARY KEY,
            permission TEXT NOT NULL,
            password_hash TEXT,
            timestamp INTEGER DEFAULT (strftime('%s', 'now'))
        )", []
    ).expect("Failed to create acl_users table");
    
    // Add password_hash column if it doesn't exist (for existing databases)
    conn.execute("ALTER TABLE acl_users ADD COLUMN password_hash TEXT", []).ok();
    
    // Sessions table for dashboard login
    conn.execute(
        "CREATE TABLE IF NOT EXISTS sessions (
            token TEXT PRIMARY KEY,
            username TEXT NOT NULL,
            permission TEXT NOT NULL,
            created_at INTEGER DEFAULT (strftime('%s', 'now')),
            expires_at INTEGER NOT NULL
        )", []
    ).expect("Failed to create sessions table");
    
    // Access logs for security monitoring
    conn.execute(
        "CREATE TABLE IF NOT EXISTS access_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp INTEGER NOT NULL,
            ip TEXT NOT NULL,
            username TEXT,
            action TEXT NOT NULL,
            success INTEGER NOT NULL,
            user_agent TEXT
        )",
        [],
    ).expect("Failed to create access_logs table");
    
    // Login attempts table for rate limiting
    conn.execute(
        "CREATE TABLE IF NOT EXISTS login_attempts (
            ip_address TEXT PRIMARY KEY,
            attempts INTEGER DEFAULT 1,
            last_attempt INTEGER DEFAULT (strftime('%s', 'now')),
            locked_until INTEGER DEFAULT 0
        )", []
    ).expect("Failed to create login_attempts table");
    
    // Cleanup expired sessions and old login attempts
    conn.execute("DELETE FROM sessions WHERE expires_at < strftime('%s', 'now')", []).ok();
    conn.execute("DELETE FROM login_attempts WHERE last_attempt < strftime('%s', 'now') - 3600", []).ok();
    
    START_TIME.get_or_init(Instant::now);
    log::info!("SQLite stats database initialized at {}", db_path());
}

fn uptime_secs() -> u64 {
    START_TIME.get().map(|t| t.elapsed().as_secs()).unwrap_or(0)
}

/// Get max memory limit in bytes - uses FENICDB_MAXMEMORY if set, otherwise system RAM
fn get_system_memory() -> i64 {
    // First check if user set a limit via FENICDB_MAXMEMORY
    if let Ok(limit) = std::env::var("FENICDB_MAXMEMORY") {
        let limit = limit.to_lowercase();
        let multiplier = if limit.ends_with("gb") { 1024 * 1024 * 1024 }
                        else if limit.ends_with("mb") { 1024 * 1024 }
                        else if limit.ends_with("kb") { 1024 }
                        else { 1 };
        let num_str = limit.trim_end_matches(|c: char| c.is_alphabetic());
        if let Ok(num) = num_str.parse::<i64>() {
            return num * multiplier;
        }
    }
    
    // Fallback: read from /proc/meminfo on Linux
    if let Ok(content) = std::fs::read_to_string("/proc/meminfo") {
        for line in content.lines() {
            if line.starts_with("MemTotal:") {
                let parts: Vec<&str> = line.split_whitespace().collect();
                if parts.len() >= 2 {
                    if let Ok(kb) = parts[1].parse::<i64>() {
                        return kb * 1024;
                    }
                }
            }
        }
    }
    512 * 1024 * 1024
}

/// Get actual process memory usage (RSS) - the real RAM used by Rust process
fn get_memory_usage() -> i64 {
    // Read from /proc/self/status for VmRSS (resident set size)
    if let Ok(content) = std::fs::read_to_string("/proc/self/status") {
        for line in content.lines() {
            if line.starts_with("VmRSS:") {
                // Format: "VmRSS:     12345 kB"
                let parts: Vec<&str> = line.split_whitespace().collect();
                if parts.len() >= 2 {
                    if let Ok(kb) = parts[1].parse::<i64>() {
                        return kb * 1024; // Convert KB to bytes
                    }
                }
            }
        }
    }
    0
}

/// Get CPU usage percentage (approximation from /proc/stat)
fn get_cpu_usage() -> f64 {
    // Simple CPU usage from /proc/loadavg (1-minute load average / number of CPUs)
    if let Ok(content) = std::fs::read_to_string("/proc/loadavg") {
        if let Some(load_str) = content.split_whitespace().next() {
            if let Ok(load) = load_str.parse::<f64>() {
                // Get number of CPUs
                let cpus = std::thread::available_parallelism().map(|p| p.get()).unwrap_or(1) as f64;
                return (load / cpus * 100.0).min(100.0);
            }
        }
    }
    0.0
}

/// Get disk usage for /data directory
fn get_disk_usage() -> (i64, i64) {
    // Use statvfs to get disk space (used, total)
    #[cfg(target_os = "linux")]
    {
        use std::ffi::CString;
        #[repr(C)]
        struct Statvfs {
            f_bsize: u64,
            f_frsize: u64,
            f_blocks: u64,
            f_bfree: u64,
            f_bavail: u64,
            _rest: [u64; 6],
        }
        extern "C" { fn statvfs(path: *const i8, buf: *mut Statvfs) -> i32; }
        let path = CString::new("/data").unwrap();
        let mut buf: Statvfs = unsafe { std::mem::zeroed() };
        if unsafe { statvfs(path.as_ptr(), &mut buf) } == 0 {
            let total = buf.f_blocks * buf.f_frsize;
            let free = buf.f_bfree * buf.f_frsize;
            let used = total - free;
            return (used as i64, total as i64);
        }
    }
    (0, 0)
}

/// Get total number of keys in database from stats table
fn get_total_keys() -> i64 {
    if let Ok(conn) = Connection::open(db_path()) {
        if let Ok(count) = conn.query_row(
            "SELECT total_keys FROM stats WHERE id = 1",
            [],
            |row| row.get::<_, i64>(0)
        ) {
            return count;
        }
    }
    0
}

/// Get total size of data directory in bytes
fn get_db_size_bytes() -> i64 {
    let data_dir = "./data";
    let mut total_size: i64 = 0;
    
    if let Ok(entries) = std::fs::read_dir(data_dir) {
        for entry in entries.flatten() {
            if let Ok(metadata) = entry.metadata() {
                total_size += metadata.len() as i64;
            }
        }
    }
    total_size
}

static COMMAND_COUNTERS: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, usize>>> = std::sync::OnceLock::new();

/// Log a command with its name
pub fn log_command(cmd_name: &str, full_cmd: &str) {
    if let Ok(conn) = Connection::open(db_path()) {
        let _ = conn.execute("UPDATE stats SET total_commands = total_commands + 1 WHERE id = 1", []);
        let _ = conn.execute("INSERT INTO command_log (command) VALUES (?1)", params![full_cmd]);
        let _ = conn.execute("DELETE FROM command_log WHERE id NOT IN (SELECT id FROM command_log ORDER BY id DESC LIMIT 1000)", []);
    }

    // Update in-memory counters
    let counters = COMMAND_COUNTERS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    if let Ok(mut map) = counters.lock() {
        *map.entry(cmd_name.to_string()).or_insert(0) += 1;
    }
}

/// Log an HTTP/HTTPS request for dashboard
pub fn log_http_request(method: &str, path: &str, status: i32, response_time_ms: i64, client_ip: Option<&str>, body: Option<&str>) {
    if let Ok(conn) = Connection::open(db_path()) {
        let _ = conn.execute(
            "INSERT INTO http_log (method, path, status, response_time_ms, client_ip, body) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![method, path, status, response_time_ms, client_ip.unwrap_or("-"), body.unwrap_or("")]
        );
        // Keep only last 1000 entries
        let _ = conn.execute("DELETE FROM http_log WHERE id NOT IN (SELECT id FROM http_log ORDER BY id DESC LIMIT 1000)", []);
    }
}

/// Get recent HTTP logs as JSON
// Use serde_json for safe serialization
pub fn get_http_logs_json() -> String {
    let mut logs = Vec::new();
    
    if let Ok(conn) = Connection::open(db_path()) {
        if let Ok(mut stmt) = conn.prepare("SELECT method, path, status, response_time_ms, client_ip, body, timestamp FROM http_log ORDER BY id DESC LIMIT 100") {
            if let Ok(rows) = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i32>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5).unwrap_or_default(),
                    row.get::<_, i64>(6)?
                ))
            }) {
                for row in rows.flatten() {
                    let entry = serde_json::json!({
                        "method": row.0,
                        "path": row.1,
                        "status": row.2,
                        "response_time_ms": row.3,
                        "client_ip": row.4,
                        "body": row.5, // Auto-escaped by serde
                        "timestamp": row.6
                    });
                    logs.push(entry);
                }
            }
        }
    }
    
    serde_json::to_string(&logs).unwrap_or_else(|_| "[]".to_string())
}

pub fn sync_acl_user(name: &str, perm: &str) {
    if let Ok(conn) = Connection::open(db_path()) {
        let _ = conn.execute(
            "INSERT OR REPLACE INTO acl_users (username, permission, timestamp) VALUES (?1, ?2, strftime('%s', 'now'))",
            params![name, perm],
        );
    }
}

/// Log a security event to SQLite for audit trail
pub fn log_security_event(event_type: &str, severity: &str, client_ip: Option<&str>, username: Option<&str>, details: &str) {
    if let Ok(conn) = Connection::open(db_path()) {
        let _ = conn.execute(
            "INSERT INTO security_log (event_type, severity, client_ip, username, details) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![event_type, severity, client_ip.unwrap_or("-"), username.unwrap_or("-"), details]
        );
        // Keep only last 5000 entries
        let _ = conn.execute("DELETE FROM security_log WHERE id NOT IN (SELECT id FROM security_log ORDER BY id DESC LIMIT 5000)", []);
    }
}

/// Get recent security logs as JSON
/// Get recent security logs as JSON
pub fn get_security_logs_json(limit: usize) -> String {
    let mut logs = Vec::new();
    
    if let Ok(conn) = Connection::open(db_path()) {
        let query = format!("SELECT event_type, severity, client_ip, username, details, timestamp FROM security_log ORDER BY id DESC LIMIT {}", limit);
        if let Ok(mut stmt) = conn.prepare(&query) {
            if let Ok(rows) = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(5)?
                ))
            }) {
                for row in rows.flatten() {
                    let entry = serde_json::json!({
                        "event_type": row.0,
                        "severity": row.1,
                        "client_ip": row.2,
                        "username": row.3,
                        "details": row.4, // Auto-escaped by serde
                        "timestamp": row.5
                    });
                    logs.push(entry);
                }
            }
        }
    }
    
    serde_json::to_string(&logs).unwrap_or_else(|_| "[]".to_string())
}



use argon2::{Argon2, PasswordHash, PasswordVerifier};

pub fn sync_acl_user_with_password(name: &str, perm: &str, password_hash: Option<&str>) {
    // Stored hash must be in PHC string format (Argon2id)
    if let Ok(conn) = Connection::open(db_path()) {
        let _ = conn.execute(
            "INSERT OR REPLACE INTO acl_users (username, permission, password_hash, timestamp) VALUES (?1, ?2, ?3, strftime('%s', 'now'))",
            params![name, perm, password_hash],
        );
    }
}

pub fn verify_dashboard_login(username: &str, password: &str) -> Option<(String, String, String)> {
    // Returns (session_token, username, permission) if valid
    let conn = Connection::open(db_path()).ok()?;
    
    // Get password hash for user
    let result: Result<(String, Option<String>), _> = conn.query_row(
        "SELECT permission, password_hash FROM acl_users WHERE username = ?1",
        params![username],
        |row| Ok((row.get(0)?, row.get(1)?)),
    );
    
    if let Ok((permission, stored_hash)) = result {
        let is_valid = match stored_hash {
            Some(hash_str) => {
                // SECURITY: Verify password using Argon2id (constant-time)
                match PasswordHash::new(&hash_str) {
                    Ok(parsed_hash) => {
                        Argon2::default()
                            .verify_password(password.as_bytes(), &parsed_hash)
                            .is_ok()
                    },
                    Err(_) => false, // Invalid hash format
                }
            },
            None => false, // No password set = cannot login
        };
        
        if is_valid {
            // Generate session token
            let token = format!("{:x}{:x}", 
                ahash::RandomState::with_seeds(5, 6, 7, 8).hash_one(username.as_bytes()),
                std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
            );
            
            // Session expires in 24 hours
            let expires = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() + 86400;
            
            let _ = conn.execute(
                "INSERT INTO sessions (token, username, permission, expires_at) VALUES (?1, ?2, ?3, ?4)",
                params![token, username, permission, expires as i64],
            );
            
            // Add to in-memory cache for fast subsequent lookups
            if let Ok(mut cache) = get_session_cache().lock() {
                cache.insert(token.clone(), (username.to_string(), permission.to_string(), expires));
            }
            
            return Some((token, username.to_string(), permission));
        }
    }
    None
}

pub fn validate_session(token: &str) -> Option<(String, String)> {
    // Returns (username, permission) if valid session
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    
    // Check in-memory cache first (fast path - no SQLite blocking!)
    if let Ok(cache) = get_session_cache().lock() {
        if let Some((username, permission, expires_at)) = cache.get(token) {
            if *expires_at > now {
                return Some((username.clone(), permission.clone()));
            }
            // Expired - will be cleaned up on next insert
        }
    }
    
    // Cache miss - fall back to SQLite with timeout to prevent blocking
    let conn = Connection::open(db_path()).ok()?;
    let _ = conn.busy_timeout(std::time::Duration::from_millis(100));
    
    let result: Result<(String, String, i64), _> = conn.query_row(
        "SELECT username, permission, expires_at FROM sessions WHERE token = ?1 AND expires_at > strftime('%s', 'now')",
        params![token],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    );
    
    if let Ok((username, permission, expires_at)) = result {
        // Add to cache for future lookups
        if let Ok(mut cache) = get_session_cache().lock() {
            cache.insert(token.to_string(), (username.clone(), permission.clone(), expires_at as u64));
        }
        Some((username, permission))
    } else {
        None
    }
}

// Rate limiting for login attempts (5 attempts = 5 min lockout)
const MAX_LOGIN_ATTEMPTS: i32 = 5;
const LOCKOUT_SECONDS: i64 = 300; // 5 minutes

pub fn check_login_rate_limit(ip: &str) -> Result<(), String> {
    let conn = Connection::open(db_path()).map_err(|e| e.to_string())?;
    
    let result: Result<(i32, i64), _> = conn.query_row(
        "SELECT attempts, locked_until FROM login_attempts WHERE ip_address = ?1",
        params![ip],
        |row| Ok((row.get(0)?, row.get(1)?)),
    );
    
    if let Ok((attempts, locked_until)) = result {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64;
        
        if locked_until > now {
            let remaining = locked_until - now;
            return Err(format!("Too many login attempts. Try again in {} seconds.", remaining));
        }
        
        if attempts >= MAX_LOGIN_ATTEMPTS {
            // Lock the IP
            let lock_until = now + LOCKOUT_SECONDS;
            let _ = conn.execute(
                "UPDATE login_attempts SET locked_until = ?1 WHERE ip_address = ?2",
                params![lock_until, ip],
            );
            return Err(format!("Too many login attempts. Try again in {} seconds.", LOCKOUT_SECONDS));
        }
    }
    Ok(())
}

pub fn record_login_attempt(ip: &str, success: bool) {
    if let Ok(conn) = Connection::open(db_path()) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64;
        
        if success {
            // Clear attempts on successful login
            let _ = conn.execute("DELETE FROM login_attempts WHERE ip_address = ?1", params![ip]);
        } else {
            // Increment failed attempt counter
            let _ = conn.execute(
                "INSERT INTO login_attempts (ip_address, attempts, last_attempt) VALUES (?1, 1, ?2)
                 ON CONFLICT(ip_address) DO UPDATE SET attempts = attempts + 1, last_attempt = ?2",
                params![ip, now],
            );
        }
    }
}

pub fn logout_session(token: &str) {
    // Remove from in-memory cache
    if let Ok(mut cache) = get_session_cache().lock() {
        cache.remove(token);
    }
    // Remove from database
    if let Ok(conn) = Connection::open(db_path()) {
        let _ = conn.execute("DELETE FROM sessions WHERE token = ?1", params![token]);
    }
}

pub fn delete_acl_user(name: &str) {
    if let Ok(conn) = Connection::open(db_path()) {
        let _ = conn.execute("DELETE FROM acl_users WHERE username = ?1", params![name]);
    }
}

pub fn record_connection() {
    if let Ok(conn) = Connection::open(db_path()) {
        let _ = conn.execute("UPDATE stats SET total_connections = total_connections + 1 WHERE id = 1", []);
    }
}

pub fn update_keys(count: u64) {
    if let Ok(conn) = Connection::open(db_path()) {
        let _ = conn.execute("UPDATE stats SET total_keys = ?1 WHERE id = 1", params![count as i64]);
    }
}

pub fn update_memory(bytes: u64) {
    if let Ok(conn) = Connection::open(db_path()) {
        let _ = conn.execute("UPDATE stats SET memory_bytes = ?1 WHERE id = 1", params![bytes as i64]);
    }
}

/// Log command latency for histogram analysis
/// Threshold for slow query: 1000us (1ms)
const SLOW_QUERY_THRESHOLD_US: i64 = 1000;

pub fn log_command_latency(cmd_type: &str, latency_us: u64, full_command: &str) {
    if let Ok(conn) = Connection::open(db_path()) {
        // Log to latency histogram (keep limited samples per command type)
        let _ = conn.execute(
            "INSERT INTO latency_log (cmd_type, latency_us) VALUES (?1, ?2)",
            params![cmd_type, latency_us as i64]
        );
        
        // Cleanup old latency logs (keep last 1000 per type)
        let _ = conn.execute(
            "DELETE FROM latency_log WHERE id NOT IN (
                SELECT id FROM latency_log ORDER BY id DESC LIMIT 10000
            )", []
        );
        
        // Log slow queries (above threshold)
        if latency_us as i64 > SLOW_QUERY_THRESHOLD_US {
            let _ = conn.execute(
                "INSERT INTO slow_queries (command, latency_us) VALUES (?1, ?2)",
                params![full_command, latency_us as i64]
            );
            // Keep only last 100 slow queries
            let _ = conn.execute(
                "DELETE FROM slow_queries WHERE id NOT IN (
                    SELECT id FROM slow_queries ORDER BY latency_us DESC LIMIT 100
                )", []
            );
        }
    }
}

/// Log per-core CPU usage
pub fn log_core_cpu(core_id: usize, cpu_load: f64) {
    if let Ok(conn) = Connection::open(db_path()) {
        let _ = conn.execute(
            "INSERT INTO cpu_core_history (core_id, cpu_load) VALUES (?1, ?2)",
            params![core_id as i64, cpu_load]
        );
    }
}

fn get_stats_json() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let uptime = uptime_secs();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0);
    // Get storage limit from FENICDB_MAXMEMORY env var (for data storage limit)
    let storage_limit: i64 = std::env::var("FENICDB_MAXMEMORY")
        .ok()
        .and_then(|s| {
            let s = s.to_lowercase();
            if let Some(stripped) = s.strip_suffix("gb") {
                stripped.parse::<i64>().ok().map(|v| v * 1024 * 1024 * 1024)
            } else if let Some(stripped) = s.strip_suffix("mb") {
                stripped.parse::<i64>().ok().map(|v| v * 1024 * 1024)
            } else if let Some(stripped) = s.strip_suffix("kb") {
                stripped.parse::<i64>().ok().map(|v| v * 1024)
            } else {
                s.parse::<i64>().ok()
            }
        })
        .unwrap_or(0);
    // Get Docker memory limit from cgroup v2 (or v1 fallback)
    let docker_mem_limit: i64 = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
        .or_else(|_| std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes"))
        .ok()
        .and_then(|s| {
            let trimmed = s.trim();
            if trimmed == "max" || trimmed == "9223372036854771712" {
                None // No limit set, will use system RAM
            } else {
                trimmed.parse::<i64>().ok()
            }
        })
        .unwrap_or_else(get_system_memory);
    // Get total system RAM (what the customer's VPS has)
    let max_mem = get_system_memory();
    // Get actual process memory (RSS) - real RAM used by Rust process
    let mem = get_memory_usage();
    // Get CPU and disk usage
    let cpu = get_cpu_usage();
    let (disk_used, disk_total) = get_disk_usage();
    
    // Get compression stats with timing
    let comp = crate::compression::get_full_compression_stats();
    let comp_enabled = crate::compression::is_compression_enabled();
    let comp_level = crate::compression::get_compression_level();
    let comp_min_size = crate::compression::get_min_compress_size();
    
    // Use ATOMIC counters for critical real-time metrics (NO SQLite blocking!)
    let ops = get_ops_per_sec() as i64;
    let cmds = TOTAL_COMMANDS.load(Ordering::Relaxed) as i64;
    let keys = TOTAL_KEYS.load(Ordering::Relaxed) as i64;
    
    // Try to get additional data from SQLite (non-blocking attempt)
    let (conns, data_mem) = if let Ok(conn) = Connection::open(db_path()) {
        // Use timeout to prevent blocking
        let _ = conn.busy_timeout(std::time::Duration::from_millis(50));
        
        if let Ok(mut stmt) = conn.prepare("SELECT total_connections, memory_bytes FROM stats WHERE id = 1") {
            if let Ok(mut rows) = stmt.query([]) {
                if let Ok(Some(row)) = rows.next() {
                    let c: i64 = row.get(0).unwrap_or(0);
                    let m: i64 = row.get(1).unwrap_or(0);
                    (c, m)
                } else {
                    (0i64, 0i64)
                }
            } else {
                (0i64, 0i64)
            }
        } else {
            (0i64, 0i64)
        }
    } else {
        (0i64, 0i64)
    };
    
    format!(
        r#"{{"ops":{},"mem":{},"data_mem":{},"max_mem":{},"docker_mem_limit":{},"storage_limit":{},"conn":{},"keys":{},"uptime":{},"cmds":{},"cpu":{:.1},"disk_used":{},"disk_total":{},"threads":{},"compression":{{"enabled":{},"level":{},"min_size":{},"bytes_original":{},"bytes_compressed":{},"bytes_saved":{},"compression_count":{},"decompression_count":{},"ratio":{:.2},"avg_compress_time_us":{:.2},"avg_decompress_time_us":{:.2}}}}}"#,
        ops, mem, data_mem, max_mem, docker_mem_limit, storage_limit, conns, keys, uptime, cmds, cpu, disk_used, disk_total, get_thread_count(),
        comp_enabled, comp_level, comp_min_size, comp.bytes_original, comp.bytes_compressed, comp.bytes_saved, 
        comp.compression_count, comp.decompression_count, comp.ratio,
        comp.avg_compress_time_us, comp.avg_decompress_time_us
    )
}

fn get_recent_commands_with_time() -> Vec<(String, i64)> {
    let mut cmds = Vec::new();
    if let Ok(conn) = Connection::open(db_path()) {
        if let Ok(mut stmt) = conn.prepare("SELECT command, timestamp FROM command_log ORDER BY id DESC LIMIT 1000") {
            if let Ok(rows) = stmt.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))) {
                for cmd in rows.flatten() { cmds.push(cmd); }
            }
        }
    }
    cmds
}

fn get_commands_json() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0);
    let cmds = get_recent_commands_with_time();
    let items: Vec<String> = cmds.iter().map(|(cmd, ts)| {
        let ago = now - ts;
        format!(r#"{{"cmd":"{}","ago":{}}}"#, cmd.replace('"', "'"), ago)
    }).collect();
    format!("[{}]", items.join(","))
}

/// Parse from and to timestamps from query string like /cpu_history?from=123&to=456
fn parse_time_range(req: &str) -> (i64, i64) {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0);
    
    let mut from_ts = now - 3600; // Default: last hour
    let mut to_ts = now;
    
    // Find query string in request
    if let Some(query_start) = req.find('?') {
        if let Some(query_end) = req[query_start..].find(' ') {
            let query = &req[query_start + 1..query_start + query_end];
            for param in query.split('&') {
                if let Some((key, val)) = param.split_once('=') {
                    if key == "from" {
                        from_ts = val.parse().unwrap_or(from_ts);
                    } else if key == "to" {
                        to_ts = val.parse().unwrap_or(to_ts);
                    }
                }
            }
        }
    }
    (from_ts, to_ts)
}

pub fn record_command() { log_command("", ""); }
pub fn record_disconnect() {}
pub fn get_stats() -> &'static () { &() }

/// Log CPU and memory data to history table
fn log_cpu_data() {
    if let Ok(conn) = Connection::open(db_path()) {
        let cpu = get_cpu_usage();
        let mem = get_memory_usage();
        // Get the FenicDB data directory size (not system disk)
        let db_size = get_data_dir_size();
        let _ = conn.execute(
            "INSERT INTO cpu_history (cpu_load, mem_used, disk_used) VALUES (?1, ?2, ?3)",
            params![cpu, mem, db_size as i64]
        );
        // Keep only last 7 days (cleanup every time we insert)
        let _ = conn.execute(
            "DELETE FROM cpu_history WHERE timestamp < strftime('%s', 'now') - 604800", []
        );
    }
}

/// Get the size of the /data directory (FenicDB database files)
fn get_data_dir_size() -> u64 {
    use std::fs;
    let data_dir = "/data";
    let mut total_size: u64 = 0;
    
    if let Ok(entries) = fs::read_dir(data_dir) {
        for entry in entries.flatten() {
            if let Ok(metadata) = entry.metadata() {
                if metadata.is_file() {
                    total_size += metadata.len();
                }
            }
        }
    }
    total_size
}

/// Get export info as JSON (file list, total size, categorized sizes, timestamp)
fn get_export_info_json() -> String {
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};
    
    let data_dir = "./data";
    let mut files = Vec::new();
    let mut total_size: u64 = 0;
    let mut file_count = 0;
    
    // Categorized sizes - raw file sizes
    let mut snapshot_raw_size: u64 = 0;
    let mut aof_raw_size: u64 = 0;
    let mut aof_file_count: u64 = 0;
    
    if let Ok(entries) = fs::read_dir(data_dir) {
        for entry in entries.flatten() {
            if let Ok(metadata) = entry.metadata() {
                if metadata.is_file() {
                    let size = metadata.len();
                    total_size += size;
                    file_count += 1;
                    
                    let filename = entry.file_name().to_string_lossy().to_string();
                    let modified = metadata.modified()
                        .ok()
                        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                        .map(|d| d.as_secs() as i64)
                        .unwrap_or(0);
                    
                    // Categorize file by type
                    // Snapshot: only .rdb files (download handler sends these)
                    if filename.ends_with(".rdb") {
                        snapshot_raw_size += size;
                    } else if filename.ends_with(".aof") || filename.contains("appendonly") {
                        aof_raw_size += size;
                        aof_file_count += 1;
                    }
                    
                    files.push(format!(
                        r#"{{"name":"{}","size":{},"modified":{}}}"#,
                        filename, size, modified
                    ));
                }
            }
        }
    }
    
    // Human-readable sizes
    fn format_size(bytes: u64) -> String {
        if bytes >= 1024 * 1024 * 1024 {
            format!("{:.2} GB", bytes as f64 / 1024.0 / 1024.0 / 1024.0)
        } else if bytes >= 1024 * 1024 {
            format!("{:.2} MB", bytes as f64 / 1024.0 / 1024.0)
        } else if bytes >= 1024 {
            format!("{:.2} KB", bytes as f64 / 1024.0)
        } else {
            format!("{} B", bytes)
        }
    }
    
    // Snapshot: downloaded as raw binary file  
    let snapshot_download = snapshot_raw_size;
    
    // AOF Bundle: hex-encoded (2x) + headers per file (~50 bytes per file) + bundle header (~150 bytes)
    let aof_download = (aof_raw_size * 2) + (aof_file_count * 50) + 150;
    
    // Full Export: tar.gz compressed - gzip compresses database files very well
    // SQLite and text-based AOF files typically compress to ~20% of original size
    let full_download = (total_size as f64 * 0.20) as u64;
    
    let size_human = format_size(total_size);
    let snapshot_human = format_size(snapshot_download);
    let aof_human = format_size(aof_download);
    let full_human = format_size(full_download);
    
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    
    format!(
        r#"{{"total_size":{},"size_human":"{}","file_count":{},"snapshot_size":{},"snapshot_human":"{}","aof_size":{},"aof_human":"{}","full_download_size":{},"full_human":"{}","files":[{}],"timestamp":{}}}"#,
        total_size, size_human, file_count, 
        snapshot_download, snapshot_human,
        aof_download, aof_human,
        full_download, full_human,
        files.join(","), now
    )
}

/// Handle database export download - exports snapshot, aof, or full data
fn handle_export_download(stream: &mut std::net::TcpStream, req: &str) {
    use std::fs;
    use std::io::Write;
    
    let data_dir = "./data";
    
    // Parse export type from query string: ?type=snapshot|aof|full
    let export_type = if let Some(q_start) = req.find("?type=") {
        let type_start = q_start + 6;
        let type_end = req[type_start..].find(|c| c == ' ' || c == '&').unwrap_or(req[type_start..].len());
        &req[type_start..type_start + type_end]
    } else {
        "full"
    };
    
    match export_type {
        "snapshot" => {
            // Find and export snapshot file (.rdb only - matches size calculation)
            if let Ok(entries) = fs::read_dir(data_dir) {
                for entry in entries.flatten() {
                    let filename = entry.file_name().to_string_lossy().to_string();
                    if filename.ends_with(".rdb") {
                        if let Ok(content) = fs::read(entry.path()) {
                            let response = format!(
                                "HTTP/1.1 200 OK\r\n\
                                 Content-Type: application/octet-stream\r\n\
                                 Content-Disposition: attachment; filename=\"{}\"\r\n\
                                 Content-Length: {}\r\n\
                                 Cache-Control: no-cache\r\n\
                                 Connection: close\r\n\r\n",
                                filename, content.len()
                            );
                            let _ = stream.write_all(response.as_bytes());
                            let _ = stream.write_all(&content);
                            let _ = stream.flush();
                            return;
                        }
                    }
                }
            }
            // Not found
            let _ = stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 22\r\n\r\nNo snapshot file found");
        },
        "aof" => {
            // Bundle ALL AOF files (.aof or appendonly.*) into a single export
            let mut aof_data = String::new();
            aof_data.push_str("# FenicDB AOF Bundle Export\n");
            aof_data.push_str(&format!("# Exported at: {}\n", chrono_timestamp()));
            aof_data.push_str("# Contains all append-only log shard files\n\n");
            
            let mut file_count = 0;
            let mut total_bytes = 0;
            
            if let Ok(entries) = fs::read_dir(data_dir) {
                // Collect and sort entries for consistent ordering
                let mut aof_files: Vec<_> = entries.flatten()
                    .filter(|e| {
                        let name = e.file_name().to_string_lossy().to_string();
                        name.ends_with(".aof") || name.contains("appendonly")
                    })
                    .collect();
                aof_files.sort_by_key(|e| e.file_name());
                
                for entry in aof_files {
                    if let Ok(content) = fs::read(entry.path()) {
                        let filename = entry.file_name().to_string_lossy().to_string();
                        let size = content.len();
                        total_bytes += size;
                        file_count += 1;
                        
                        // Hex encode for binary safety
                        let hex: String = content.iter().map(|b| format!("{:02x}", b)).collect();
                        aof_data.push_str(&format!("FILE:{}\n", filename));
                        aof_data.push_str(&format!("SIZE:{}\n", size));
                        aof_data.push_str(&format!("DATA:{}\n\n", hex));
                    }
                }
            }
            
            if file_count == 0 {
                let _ = stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 17\r\n\r\nNo AOF file found");
                return;
            }
            
            aof_data.push_str(&format!("# Total: {} files, {} bytes\n", file_count, total_bytes));
            
            let export_bytes = aof_data.as_bytes();
            let filename = format!("fenicdb_aof_bundle_{}.aof.fdb", chrono_timestamp().replace([':', ' ', '-'], "_"));
            
            let response = format!(
                "HTTP/1.1 200 OK\r\n\
                 Content-Type: application/octet-stream\r\n\
                 Content-Disposition: attachment; filename=\"{}\"\r\n\
                 Content-Length: {}\r\n\
                 Cache-Control: no-cache\r\n\
                 Connection: close\r\n\r\n",
                filename, export_bytes.len()
            );
            
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.write_all(export_bytes);
            let _ = stream.flush();
        },
        _ => {
            // Full export - create .tar.gz archive using system tar command
            use std::process::Command;
            
            let timestamp = chrono_timestamp().replace([':', ' ', '-'], "_");
            let archive_name = format!("/tmp/fenicdb_export_{}.tar.gz", timestamp);
            
            // Use system tar to create archive of data directory
            let tar_result = Command::new("tar")
                .args(["-czf", &archive_name, "-C", data_dir, "."])
                .output();
            
            match tar_result {
                Ok(output) if output.status.success() => {
                    // Read the created archive
                    if let Ok(archive_data) = fs::read(&archive_name) {
                        let filename = format!("fenicdb_export_{}.tar.gz", timestamp);
                        
                        let response = format!(
                            "HTTP/1.1 200 OK\r\n\
                             Content-Type: application/gzip\r\n\
                             Content-Disposition: attachment; filename=\"{}\"\r\n\
                             Content-Length: {}\r\n\
                             Cache-Control: no-cache\r\n\
                             Connection: close\r\n\r\n",
                            filename, archive_data.len()
                        );
                        
                        let _ = stream.write_all(response.as_bytes());
                        let _ = stream.write_all(&archive_data);
                        let _ = stream.flush();
                        
                        // Clean up temp file
                        let _ = fs::remove_file(&archive_name);
                    } else {
                        let _ = stream.write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 25\r\n\r\nFailed to read archive");
                    }
                },
                _ => {
                    // Fallback: create simple text-based export if tar fails
                    let mut export_data = String::new();
                    export_data.push_str("# FenicDB Full Export (tar unavailable)\n");
                    export_data.push_str(&format!("# Exported at: {}\n", chrono_timestamp()));
                    export_data.push_str("# Format: FILE:<name>\\nSIZE:<bytes>\\nDATA:<hex>\\n\\n\n\n");
                    
                    if let Ok(entries) = fs::read_dir(data_dir) {
                        for entry in entries.flatten() {
                            if let Ok(metadata) = entry.metadata() {
                                if metadata.is_file() {
                                    if let Ok(content) = fs::read(entry.path()) {
                                        let filename = entry.file_name().to_string_lossy().to_string();
                                        let size = content.len();
                                        let hex: String = content.iter().map(|b| format!("{:02x}", b)).collect();
                                        export_data.push_str(&format!("FILE:{}\nSIZE:{}\nDATA:{}\n\n", filename, size, hex));
                                    }
                                }
                            }
                        }
                    }
                    
                    let export_bytes = export_data.as_bytes();
                    let filename = format!("fenicdb_export_{}.fdb", timestamp);
                    
                    let response = format!(
                        "HTTP/1.1 200 OK\r\n\
                         Content-Type: application/octet-stream\r\n\
                         Content-Disposition: attachment; filename=\"{}\"\r\n\
                         Content-Length: {}\r\n\
                         Cache-Control: no-cache\r\n\
                         Connection: close\r\n\r\n",
                        filename, export_bytes.len()
                    );
                    
                    let _ = stream.write_all(response.as_bytes());
                    let _ = stream.write_all(export_bytes);
                    let _ = stream.flush();
                }
            }
        }
    }
}

fn chrono_timestamp() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    
    // Simple timestamp format: YYYY-MM-DD_HH-MM-SS
    let days_since_epoch = secs / 86400;
    let time_of_day = secs % 86400;
    let hours = time_of_day / 3600;
    let minutes = (time_of_day % 3600) / 60;
    let seconds = time_of_day % 60;
    
    // Approximate year calculation (not accounting for leap years perfectly)
    let years_since_1970 = days_since_epoch / 365;
    let year = 1970 + years_since_1970;
    let remaining_days = days_since_epoch % 365;
    let month = (remaining_days / 30) + 1;
    let day = (remaining_days % 30) + 1;
    
    format!("{:04}-{:02}-{:02}_{:02}-{:02}-{:02}", year, month, day, hours, minutes, seconds)
}

/// Get CPU history data for specified time range (from_ts, to_ts as unix timestamps)
fn get_cpu_history_json(from_ts: i64, to_ts: i64) -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0);
    
    let mut data = Vec::new();
    if let Ok(conn) = Connection::open(db_path()) {
        if let Ok(mut stmt) = conn.prepare(
            "SELECT cpu_load, mem_used, disk_used, timestamp FROM cpu_history WHERE timestamp >= ?1 AND timestamp <= ?2 ORDER BY timestamp ASC"
        ) {
            if let Ok(rows) = stmt.query_map(params![from_ts, to_ts], |row| {
                Ok((row.get::<_, f64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2).unwrap_or(0), row.get::<_, i64>(3)?))
            }) {
                for row in rows.flatten() {
                    let (cpu, mem, disk, ts) = row;
                    data.push(format!(r#"{{"cpu":{:.1},"mem":{},"disk":{},"ts":{}}}"#, cpu, mem, disk, ts));
                }
            }
        }
    }
    format!("[{}]", data.join(","))
}

/// Get latency histogram data with percentiles (p50, p95, p99) per command type
fn get_latency_histogram_json() -> String {
    let mut result = Vec::new();
    if let Ok(conn) = Connection::open(db_path()) {
        // Get distinct command types
        if let Ok(mut stmt) = conn.prepare(
            "SELECT DISTINCT cmd_type FROM latency_log"
        ) {
            if let Ok(cmd_types) = stmt.query_map([], |row| row.get::<_, String>(0)) {
                for cmd_type in cmd_types.flatten() {
                    // Get latencies for this command type
                    if let Ok(mut lat_stmt) = conn.prepare(
                        "SELECT latency_us FROM latency_log WHERE cmd_type = ?1 ORDER BY latency_us ASC"
                    ) {
                        if let Ok(latencies) = lat_stmt.query_map(params![&cmd_type], |row| row.get::<_, i64>(0)) {
                            let lat_vec: Vec<i64> = latencies.flatten().collect();
                            if !lat_vec.is_empty() {
                                let count = lat_vec.len();
                                let avg = lat_vec.iter().sum::<i64>() / count as i64;
                                let min = *lat_vec.first().unwrap_or(&0);
                                let max = *lat_vec.last().unwrap_or(&0);
                                let p50 = lat_vec.get(count / 2).copied().unwrap_or(0);
                                let p95 = lat_vec.get(count * 95 / 100).copied().unwrap_or(max);
                                let p99 = lat_vec.get(count * 99 / 100).copied().unwrap_or(max);
                                
                                result.push(format!(
                                    r#"{{"cmd":"{}","count":{},"avg":{},"min":{},"max":{},"p50":{},"p95":{},"p99":{}}}"#,
                                    cmd_type, count, avg, min, max, p50, p95, p99
                                ));
                            }
                        }
                    }
                }
            }
        }
    }
    format!("[{}]", result.join(","))
}

/// Get slow queries list (queries exceeding threshold)
fn get_slow_queries_json() -> String {
    let mut data = Vec::new();
    if let Ok(conn) = Connection::open(db_path()) {
        if let Ok(mut stmt) = conn.prepare(
            "SELECT command, latency_us, timestamp FROM slow_queries ORDER BY latency_us DESC LIMIT 50"
        ) {
            if let Ok(rows) = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?))
            }) {
                for row in rows.flatten() {
                    let (cmd, latency, ts) = row;
                    data.push(format!(
                        r#"{{"command":"{}","latency_us":{},"timestamp":{}}}"#,
                        cmd.replace('"', "'"), latency, ts
                    ));
                }
            }
        }
    }
    format!("[{}]", data.join(","))
}

/// Get per-core CPU history
fn get_cpu_core_history_json(from_ts: i64, to_ts: i64) -> String {
    let mut data = Vec::new();
    if let Ok(conn) = Connection::open(db_path()) {
        if let Ok(mut stmt) = conn.prepare(
            "SELECT core_id, cpu_load, timestamp FROM cpu_core_history WHERE timestamp >= ?1 AND timestamp <= ?2 ORDER BY timestamp ASC, core_id ASC"
        ) {
            if let Ok(rows) = stmt.query_map(params![from_ts, to_ts], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?, row.get::<_, i64>(2)?))
            }) {
                for row in rows.flatten() {
                    let (core_id, cpu, ts) = row;
                    data.push(format!(r#"{{"core":{},"cpu":{:.1},"ts":{}}}"#, core_id, cpu, ts));
                }
            }
        }
    }
    format!("[{}]", data.join(","))
}

/// Get command history for specified time range
fn get_command_history_json(from_ts: i64, to_ts: i64) -> String {
    let mut data = Vec::new();
    if let Ok(conn) = Connection::open(db_path()) {
        if let Ok(mut stmt) = conn.prepare(
            "SELECT cmd_type, count, timestamp FROM command_history WHERE timestamp >= ?1 AND timestamp <= ?2 ORDER BY timestamp ASC"
        ) {
            if let Ok(rows) = stmt.query_map(params![from_ts, to_ts], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?))
            }) {
                for row in rows.flatten() {
                    let (cmd, count, ts) = row;
                    data.push(format!(r#"{{"cmd":"{}","count":{},"ts":{}}}"#, cmd, count, ts));
                }
            }
        }
    }
    format!("[{}]", data.join(","))
}

fn flush_command_counters() {
    if let Some(counters) = COMMAND_COUNTERS.get() {
        let mut map_to_flush = std::collections::HashMap::new();
        if let Ok(mut map) = counters.lock() {
            if !map.is_empty() {
                map_to_flush = map.clone();
                map.clear();
            }
        }
        
        if !map_to_flush.is_empty() {
            if let Ok(conn) = Connection::open(db_path()) {
                use std::time::{SystemTime, UNIX_EPOCH};
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
                for (cmd, count) in map_to_flush {
                    let _ = conn.execute(
                        "INSERT INTO command_history (cmd_type, count, timestamp) VALUES (?1, ?2, ?3)",
                        params![cmd, count as i64, now]
                    );
                }
            }
        }
    }
}

pub fn start_stats_server() {
    init_db();
    let cluster_name = std::env::var("FENICDB_CLUSTER_NAME").unwrap_or_else(|_| "Local".to_string());
    
    // Background thread to log CPU data every 30 seconds
    thread::spawn(|| {
        loop {
            log_cpu_data();
            flush_command_counters();
            thread::sleep(std::time::Duration::from_secs(30));
        }
    });
    
    thread::spawn(move || {
        let listener = match TcpListener::bind("0.0.0.0:8081") {
            Ok(l) => l,
            Err(e) => { log::warn!("Stats server failed: {}", e); return; }
        };
        log::info!("Dashboard listening on http://0.0.0.0:8081 (WebSocket on /ws)");
        
        for stream in listener.incoming() {
            if let Ok(stream) = stream {
                let name = cluster_name.clone();
                thread::spawn(move || {
                    handle_connection(stream, &name);
                });
            }
        }
    });
}

pub fn handle_connection(mut stream: std::net::TcpStream, cluster_name: &str) {
    let start_time = std::time::Instant::now();
    let client_ip = stream.peer_addr().map(|a| a.ip()).ok();
    let client_ip_str = client_ip.map(|ip| ip.to_string());
    
    // Check IP whitelist for dashboard
    if let Some(ip) = &client_ip {
        if !crate::config::is_dashboard_ip_allowed(ip) {
            log::warn!("Dashboard connection rejected from blocked IP: {}", ip);
            
            // Check if silent drop mode is enabled (stealth mode)
            if crate::config::is_silent_drop_enabled() {
                // Silent drop - just close connection without any response
                drop(stream);
                return;
            }
            
            // Normal mode - return 403 Forbidden
            let response = "HTTP/1.1 403 Forbidden\r\nContent-Length: 27\r\n\r\nAccess denied: IP not allowed";
            let _ = stream.write_all(response.as_bytes());
            return;
        }
    }
    
    // Set timeouts to prevent blocking on slow/malicious clients
    let timeout = std::time::Duration::from_millis(5000);
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    
    let mut buf = [0u8; 8192];
    if stream.read(&mut buf).is_err() { return; }
    
    let req = String::from_utf8_lossy(&buf);
    
    // Parse HTTP method and path from first line
    let first_line = req.lines().next().unwrap_or("");
    let parts: Vec<&str> = first_line.split_whitespace().collect();
    let method = parts.get(0).unwrap_or(&"?").to_string();
    let path = parts.get(1).unwrap_or(&"/").to_string();
    
    // Extract request body (after blank line)
    let body_content = req.split("\r\n\r\n").nth(1).unwrap_or("").trim_end_matches('\0').to_string();
    let log_body = if body_content.len() > 1000 {
        format!("{}...(truncated)", &body_content[..1000])
    } else {
        body_content.clone()
    };
    
    // Log HTTP request immediately (status 200 assumed for most requests)
    let elapsed_ms = start_time.elapsed().as_millis() as i64;
    log_http_request(&method, &path, 200, elapsed_ms, client_ip_str.as_deref(), Some(&log_body));
    
    // Check for WebSocket upgrade request
    if req.contains("Upgrade: websocket") && req.contains("GET /ws") {
        handle_websocket(stream, &req);
        return;
    }
    
    // Parse session cookie
    let session_token = parse_cookie(&req, "session");
    let is_authenticated = session_token.as_ref().and_then(|t| validate_session(t)).is_some();
    
    // Public routes (no auth required)
    if req.contains("GET /login ") || req.contains("GET /login?") {
        let body = include_str!("templates/login_page.html");
        send_response(&mut stream, "200 OK", "text/html; charset=utf-8", body, None);
        return;
    }
    
    if req.contains("POST /login") {
        // Get client IP for rate limiting
        let client_ip = stream.peer_addr()
            .map(|a| a.ip().to_string())
            .unwrap_or_else(|_| "unknown".to_string());
        
        // Check rate limit
        if let Err(msg) = check_login_rate_limit(&client_ip) {
            send_response(&mut stream, "429 Too Many Requests", "text/plain", &msg, None);
            return;
        }
        
        // Parse form data from request body
        let body_start = req.find("\r\n\r\n").unwrap_or(0) + 4;
        let form_data = &req[body_start..];
        let (username, password) = parse_login_form(form_data);
        
        if let Some((token, user, _perm)) = verify_dashboard_login(&username, &password) {
            // Clear rate limit on successful login
            record_login_attempt(&client_ip, true);
            
            // Log successful access
            log_dashboard_access(&client_ip, Some(&user), "login", true, &req);
            
            // Set session cookie with Secure flag if TLS enabled
            let tls_enabled = std::env::var("FENICDB_TLS").map(|v| v == "true" || v == "1").unwrap_or(false);
            let cookie = if tls_enabled {
                format!("session={}; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=86400", token)
            } else {
                format!("session={}; Path=/; HttpOnly; SameSite=Lax; Max-Age=86400", token)
            };
            send_response(&mut stream, "302 Found", "text/plain", "Login successful", Some(("/", &cookie)));
        } else {
            // Record failed attempt
            record_login_attempt(&client_ip, false);
            log_dashboard_access(&client_ip, Some(&username), "login_failed", false, &req);
            send_response(&mut stream, "401 Unauthorized", "text/plain", "Invalid username or password", None);
        }
        return;
    }
    
    if req.contains("GET /logout") {
        if let Some(token) = session_token {
            logout_session(&token);
        }
        let cookie = "session=; Path=/; HttpOnly; Max-Age=0";
        send_response(&mut stream, "302 Found", "text/plain", "Logged out", Some(("/login", cookie)));
        return;
    }
    
    
    // Health check endpoints (auth optional via FENICDB_HEALTH_AUTH=user:pass)
    if req.contains("GET /health") || req.contains("GET /ping") {
        // Check for basic auth if FENICDB_HEALTH_AUTH is set
        if let Ok(auth_config) = std::env::var("FENICDB_HEALTH_AUTH") {
            let parts: Vec<&str> = auth_config.split(':').collect();
            if parts.len() == 2 {
                let (expected_user, expected_pass) = (parts[0], parts[1]);
                let mut auth_ok = false;
                for line in req.lines() {
                    if line.starts_with("Authorization: Basic ") {
                        if let Some(encoded) = line.strip_prefix("Authorization: Basic ") {
                            if let Ok(decoded) = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded.trim()) {
                                if let Ok(creds) = String::from_utf8(decoded) {
                                    let cp: Vec<&str> = creds.splitn(2, ':').collect();
                                    if cp.len() == 2 && cp[0] == expected_user && cp[1] == expected_pass { auth_ok = true; }
                                }
                            }
                        }
                    }
                }
                if !auth_ok {
                    let response = "HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Basic realm=\"FenicDB\"\r\nContent-Length: 12\r\n\r\nUnauthorized";
                    let _ = stream.write_all(response.as_bytes());
                    return;
                }
            }
        }
        
        use std::time::{SystemTime, UNIX_EPOCH};
        let uptime = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        let memory_mb = (get_memory_usage() / 1024 / 1024) as i64;
        
        let cpu_percent = get_cpu_usage();
        let db_keys = get_total_keys();
        let db_size_bytes = get_db_size_bytes();
        
        let health_json = format!(
            r#"{{"status":"healthy","uptime":{},"version":"1.0.0","memory_mb":{},"cpu_percent":{:.1},"db_keys":{},"db_size_bytes":{},"database":"ok"}}"#,
            uptime, memory_mb, cpu_percent, db_keys, db_size_bytes
        );
        send_response(&mut stream, "200 OK", "application/json", &health_json, None);
        return;
    }
    
    // Prometheus metrics endpoint (public, no auth required)
    if req.contains("GET /metrics") {
        let metrics = get_prometheus_metrics();
        send_response(&mut stream, "200 OK", "text/plain; version=0.0.4", &metrics, None);
        return;
    }
    
    // Protected routes - require authentication
    let user_info = session_token.as_ref().and_then(|t| validate_session(t));
    if user_info.is_none() {
        send_response(&mut stream, "302 Found", "text/plain", "Redirecting to login", Some(("/login", "")));
        return;
    }
    let (username, permission) = user_info.unwrap();
    
    // Check permission for analytics - Viewer cannot access
    if req.contains("GET /analytics") && permission == "Viewer" {
        send_response(&mut stream, "403 Forbidden", "text/plain", "You don't have permission to view Analytics", None);
        return;
    }
    
    // Authenticated routes
    let (status, ctype, body) = if req.contains("GET /stats") {
        ("200 OK", "application/json", get_stats_json())
    } else if req.contains("GET /commands") {
        ("200 OK", "application/json", get_commands_json())
    } else if req.contains("GET /http_logs") {
        ("200 OK", "application/json", get_http_logs_json())
    } else if req.contains("GET /security_logs") {
        ("200 OK", "application/json", get_security_logs_json(200))
    } else if req.contains("GET /cpu_history") {
        let (from_ts, to_ts) = parse_time_range(&req);
        ("200 OK", "application/json", get_cpu_history_json(from_ts, to_ts))
    } else if req.contains("GET /latency_histogram") {
        ("200 OK", "application/json", get_latency_histogram_json())
    } else if req.contains("GET /slow_queries") {
        ("200 OK", "application/json", get_slow_queries_json())
    } else if req.contains("GET /cpu_core_history") {
        let (from_ts, to_ts) = parse_time_range(&req);
        ("200 OK", "application/json", get_cpu_core_history_json(from_ts, to_ts))
    } else if req.contains("GET /command_history") {
        let (from_ts, to_ts) = parse_time_range(&req);
        ("200 OK", "application/json", get_command_history_json(from_ts, to_ts))
    } else if req.contains("GET /security/status") {
        ("200 OK", "application/json", get_security_status_json())
    } else if req.contains("GET /security") {
        ("200 OK", "text/html; charset=utf-8", generate_security_html_with_user(&username, &permission))
    } else if req.contains("GET /analytics") {
        ("200 OK", "text/html; charset=utf-8", generate_analytics_html_with_user(cluster_name, &username, &permission))
    } else if req.contains("GET /logs ") {
        // Access logs viewer page
        let body = include_str!("templates/logs_page.html");
        ("200 OK", "text/html; charset=utf-8", body.to_string())
    } else if req.contains("GET /api/access-logs") {
        // API endpoint to get access logs as JSON
        ("200 OK", "application/json", get_access_logs_json())
    } else if req.contains("GET /export/info") {
        // Export info endpoint - shows database size and file count
        ("200 OK", "application/json", get_export_info_json())
    } else if req.contains("GET /export/download") {
        // Export download - requires Admin permission
        if permission != "Admin" {
            ("403 Forbidden", "text/plain", "Export requires Admin permission".to_string())
        } else {
            return handle_export_download(&mut stream, &req);
        }
    } else if req.contains("GET /style.css") {
        ("200 OK", "text/css", include_str!("templates/style.css").to_string())
    } else if req.contains("GET / ") || req.contains("GET /index") {
        ("200 OK", "text/html; charset=utf-8", generate_dashboard_html_with_user(cluster_name, &username, &permission))
    } else {
        ("404 Not Found", "text/plain", "Not Found".to_string())
    };
    
    let resp = format!(
        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nAccess-Control-Allow-Origin: *\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n{}",
        status, ctype, body.len(), body
    );
    let _ = stream.write_all(resp.as_bytes());
}

fn send_response<W: Write>(stream: &mut W, status: &str, content_type: &str, body: &str, redirect: Option<(&str, &str)>) {
    let mut response = format!("HTTP/1.1 {}\r\n", status);
    response.push_str(&format!("Content-Type: {}\r\n", content_type));
    response.push_str(&format!("Content-Length: {}\r\n", body.len()));
    
    // Add critical security headers
    response.push_str("X-Content-Type-Options: nosniff\r\n");
    response.push_str("X-Frame-Options: DENY\r\n");
    response.push_str("X-XSS-Protection: 1; mode=block\r\n");
    response.push_str("Content-Security-Policy: default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline';\r\n");
    response.push_str("Referrer-Policy: strict-origin-when-cross-origin\r\n");
    
    if let Some((location, cookie)) = redirect {
        response.push_str(&format!("Location: {}\r\n", location));
        response.push_str(&format!("Set-Cookie: {}\r\n", cookie));
    }
    response.push_str("\r\n");
    response.push_str(body);
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

// Helper function to log dashboard access for security monitoring
fn log_dashboard_access(ip: &str, username: Option<&str>, action: &str, success: bool, req: &str) {
    use std::time::{SystemTime, UNIX_EPOCH};
    
    if let Ok(conn) = Connection::open(db_path()) {
        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
        
        // Extract user agent from request
        let user_agent = req.lines()
            .find(|line| line.to_lowercase().starts_with("user-agent:"))
            .and_then(|line| line.split(':').nth(1))
            .map(|s| s.trim())
            .unwrap_or("unknown");
        
        let _ = conn.execute(
            "INSERT INTO access_logs (timestamp, ip, username, action, success, user_agent) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![timestamp, ip, username, action, success as i64, user_agent],
        );
        
        // Keep only last 1000 access logs
        let _ = conn.execute(
            "DELETE FROM access_logs WHERE id NOT IN (SELECT id FROM access_logs ORDER BY timestamp DESC LIMIT 1000)",
            [],
        );
    }
}

fn parse_cookie(req: &str, name: &str) -> Option<String> {
    for line in req.lines() {
        if line.to_lowercase().starts_with("cookie:") {
            let cookies = &line[7..].trim();
            for cookie in cookies.split(';') {
                let parts: Vec<&str> = cookie.trim().splitn(2, '=').collect();
                if parts.len() == 2 && parts[0] == name {
                    return Some(parts[1].to_string());
                }
            }
        }
    }
    None
}

fn parse_login_form(data: &str) -> (String, String) {
    let mut username = String::new();
    let mut password = String::new();
    
    // URL decode and parse form data
    for pair in data.split('&') {
        let parts: Vec<&str> = pair.splitn(2, '=').collect();
        if parts.len() == 2 {
            let key = parts[0].trim_matches(char::from(0));
            let value = urlDecode(parts[1].trim_matches(char::from(0)));
            match key {
                "username" => username = value,
                "password" => password = value,
                _ => {}
            }
        }
    }
    (username, password)
}

fn urlDecode(s: &str) -> String {
    let mut result = String::new();
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '%' {
            let hex: String = chars.by_ref().take(2).collect();
            if let Ok(byte) = u8::from_str_radix(&hex, 16) {
                result.push(byte as char);
            }
        } else if c == '+' {
            result.push(' ');
        } else {
            result.push(c);
        }
    }
    result
}


fn handle_websocket(stream: std::net::TcpStream, _request: &str) {
    use tungstenite::{accept, Message};
    use std::time::Duration;
    
    // Set read timeout so we don't block forever
    let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    
    
    // Accept WebSocket connection
    match accept(stream) {
        Ok(mut websocket) => {
            log::info!("WebSocket client connected");
            
            // Send stats every second
            loop {
                let stats = get_stats_json();
                let commands = get_commands_json();
                let combined = format!(r#"{{"stats":{},"commands":{}}}"#, stats, commands);
                
                if websocket.send(Message::Text(combined)).is_err() {
                    break;
                }
                
                // Check for close messages (ignore timeout errors)
                match websocket.read() {
                    Ok(Message::Close(_)) => break,
                    Err(tungstenite::Error::Io(ref e)) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(tungstenite::Error::Io(ref e)) if e.kind() == std::io::ErrorKind::TimedOut => {}
                    Err(_) => break,
                    _ => {}
                }
                
                thread::sleep(std::time::Duration::from_millis(200));
            }
            
            log::info!("WebSocket client disconnected");
        }
        Err(e) => {
            log::warn!("WebSocket accept failed: {}", e);
        }
    }
}

fn generate_dashboard_html(cluster_name: &str) -> String {
    generate_dashboard_html_with_user(cluster_name, "Admin", "Admin")
}

fn generate_dashboard_html_with_user(cluster_name: &str, username: &str, _permission: &str) -> String {
    let template = include_str!("templates/dashboard.html");
    let initials = username.chars().take(2).collect::<String>().to_uppercase();
    
    template
        .replace("{cluster_name}", cluster_name)
        .replace("{analytics_section}", "")
        .replace(">Admin</p>", &format!(">{}</p>", username))
        .replace(">AD</div>", &format!(">{}</div>", initials))
}

fn generate_analytics_html(cluster_name: &str) -> String {
    generate_analytics_html_with_user(cluster_name, "Admin", "Admin")
}

fn generate_analytics_html_with_user(cluster_name: &str, username: &str, _permission: &str) -> String {
    let template = include_str!("templates/analytics_page.html");
    let initials = username.chars().take(2).collect::<String>().to_uppercase();
    
    template
        .replace("{cluster_name}", cluster_name)
        .replace(">Admin</p>", &format!(">{}</p>", username))
        .replace(">AD</div>", &format!(">{}</div>", initials))
}

fn generate_security_html() -> String {
    generate_security_html_with_user("Admin", "Admin")
}

fn generate_security_html_with_user(username: &str, _permission: &str) -> String {
    let template = include_str!("templates/security_page.html");
    let initials = username.chars().take(2).collect::<String>().to_uppercase();
    
    template
        .replace(">Admin</p>", &format!(">{}</p>", username))
        .replace(">AD</div>", &format!(">{}</div>", initials))
}

fn get_security_status_json() -> String {
    // Check if AUTH is enabled via environment
    let auth_enabled = std::env::var("FENICDB_PASSWORD").is_ok() 
        || std::env::var("FENICDB_ACL_FILE").is_ok();
    
    // Check if TLS is enabled
    let tls_enabled = std::env::var("FENICDB_TLS_CERT").is_ok();
    let tls_port = std::env::var("FENICDB_TLS_PORT")
        .unwrap_or_else(|_| "6380".to_string());
    
    // Rate limiting config from env
    let rate_limit_enabled = std::env::var("FENICDB_RATE_LIMIT_ENABLED")
        .map(|v| v != "0" && v.to_lowercase() != "false")
        .unwrap_or(true);
    let rate_limit_attempts = std::env::var("FENICDB_RATE_LIMIT_MAX_ATTEMPTS")
        .ok().and_then(|s| s.parse::<u32>().ok()).unwrap_or(5);
    let rate_limit_window = std::env::var("FENICDB_RATE_LIMIT_WINDOW_SECS")
        .ok().and_then(|s| s.parse::<u32>().ok()).unwrap_or(60);
    let rate_limit_lockout = std::env::var("FENICDB_RATE_LIMIT_LOCKOUT_SECS")
        .ok().and_then(|s| s.parse::<u32>().ok()).unwrap_or(300);
    
    // Connection count - read from stats endpoint later
    let conn = 0;
    
    // Max connections from config
    let max_connections = std::env::var("FENICDB_MAX_CONNECTIONS")
        .ok().and_then(|s| s.parse::<u32>().ok()).unwrap_or(50);
    let max_per_ip = std::env::var("FENICDB_MAX_CONNECTIONS_PER_IP")
        .ok().and_then(|s| s.parse::<u32>().ok()).unwrap_or(10);
    
    // Build users list from SQLite
    let mut users = Vec::new();
    if let Ok(conn) = Connection::open(db_path()) {
        if let Ok(mut stmt) = conn.prepare("SELECT username, permission FROM acl_users ORDER BY username ASC") {
            let user_iter = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            });
            
            if let Ok(user_iter) = user_iter {
                for user in user_iter {
                    if let Ok((name, perm)) = user {
                        users.push(format!(r#"{{"name":"{}","permission":"{}"}}"#, name, perm));
                    }
                }
            }
        }
    }
    
    // If DB is empty or fails, fall back to default users
    if users.is_empty() {
        users.push(r#"{"name":"default","permission":"Admin"}"#.to_string());
        users.push(r#"{"name":"viewer","permission":"Viewer"}"#.to_string());
    }
    
    let users_json = format!("[{}]", users.join(","));
    
    format!(
        r#"{{"auth_enabled":{},"tls_enabled":{},"tls_port":"{}","rate_limit_enabled":{},"rate_limit_attempts":{},"rate_limit_window":{},"rate_limit_lockout":{},"connections":{},"blocked_ips":0,"max_connections":{},"max_per_ip":{},"users":{}}}"#,
        auth_enabled, tls_enabled, tls_port, rate_limit_enabled, 
        rate_limit_attempts, rate_limit_window, rate_limit_lockout,
        conn, max_connections, max_per_ip, users_json
    )
}

fn get_access_logs_json() -> String {
    // Query last 100 access log entries
    if let Ok(conn) = Connection::open(db_path()) {
        let mut stmt = match conn.prepare(
            "SELECT timestamp, ip, username, action, success, user_agent FROM access_logs ORDER BY timestamp DESC LIMIT 100"
        ) {
            Ok(s) => s,
            Err(_) => return "[]".to_string(),
        };
        
        let logs_iter = stmt.query_map([], |row| {
            Ok(format!(
                r#"{{"timestamp":{},"ip":"{}","username":"{}","action":"{}","success":{},"user_agent":"{}"}}"#,
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2).unwrap_or_else(|_| "-".to_string()),
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, String>(5)?
            ))
        });
        
        if let Ok(logs_iter) = logs_iter {
            let logs: Vec<String> = logs_iter.filter_map(|r| r.ok()).collect();
            return format!("[{}]", logs.join(","));
        }
    }
    "[]".to_string()
}

fn get_prometheus_metrics() -> String {
    let mut metrics = String::with_capacity(8192);

    // Server info
    metrics.push_str("# HELP fenicdb_info FenicDB server information\n");
    metrics.push_str("# TYPE fenicdb_info gauge\n");
    metrics.push_str("fenicdb_info{version=\"0.1.0\"} 1\n\n");

    // Uptime — use uptime_secs() (start-time anchored) instead of wall-clock so this is a
    // proper monotonic counter, not the unix timestamp.
    metrics.push_str("# HELP fenicdb_uptime_seconds Seconds since server start\n");
    metrics.push_str("# TYPE fenicdb_uptime_seconds counter\n");
    metrics.push_str(&format!("fenicdb_uptime_seconds {}\n\n", uptime_secs()));

    // Memory (process RSS)
    metrics.push_str("# HELP fenicdb_memory_bytes Process resident set size in bytes\n");
    metrics.push_str("# TYPE fenicdb_memory_bytes gauge\n");
    metrics.push_str(&format!("fenicdb_memory_bytes {}\n\n", get_memory_usage()));

    // CPU
    metrics.push_str("# HELP fenicdb_cpu_usage_percent Process CPU usage (0-100)\n");
    metrics.push_str("# TYPE fenicdb_cpu_usage_percent gauge\n");
    metrics.push_str(&format!("fenicdb_cpu_usage_percent {:.2}\n\n", get_cpu_usage()));

    // Ops per second (computed by the 1-second sampler)
    metrics.push_str("# HELP fenicdb_ops_per_second Recent operations per second\n");
    metrics.push_str("# TYPE fenicdb_ops_per_second gauge\n");
    metrics.push_str(&format!("fenicdb_ops_per_second {}\n\n", OPS_PER_SEC.load(Ordering::Relaxed)));

    // Total commands across the process lifetime
    metrics.push_str("# HELP fenicdb_commands_total Total commands processed since start\n");
    metrics.push_str("# TYPE fenicdb_commands_total counter\n");
    metrics.push_str(&format!("fenicdb_commands_total {}\n\n", TOTAL_COMMANDS.load(Ordering::Relaxed)));

    // Total keys
    metrics.push_str("# HELP fenicdb_database_keys Number of keys in the active database\n");
    metrics.push_str("# TYPE fenicdb_database_keys gauge\n");
    metrics.push_str(&format!("fenicdb_database_keys {}\n\n", TOTAL_KEYS.load(Ordering::Relaxed)));

    // SQLite-backed gauges/counters (best-effort; if the dashboard DB isn't open, skip silently).
    if let Ok(conn) = Connection::open(db_path()) {
        // Per-command-type breakdown from command_history (the real table; not command_counts).
        metrics.push_str("# HELP fenicdb_commands_by_type_total Commands processed, by command type\n");
        metrics.push_str("# TYPE fenicdb_commands_by_type_total counter\n");
        if let Ok(mut stmt) = conn.prepare(
            "SELECT cmd_type, SUM(count) FROM command_history GROUP BY cmd_type ORDER BY cmd_type"
        ) {
            if let Ok(rows) = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            }) {
                for row in rows.flatten() {
                    let (cmd_type, count) = row;
                    // Sanitize label value: replace " and \ to keep Prometheus syntax valid.
                    let label = cmd_type.replace('\\', "\\\\").replace('"', "\\\"");
                    metrics.push_str(&format!("fenicdb_commands_by_type_total{{cmd_type=\"{}\"}} {}\n", label, count));
                }
            }
        }
        metrics.push('\n');

        // Connection count (from stats table row).
        if let Ok(conns) = conn.query_row(
            "SELECT total_connections FROM stats WHERE id = 1",
            [],
            |row| row.get::<_, i64>(0),
        ) {
            metrics.push_str("# HELP fenicdb_connections_current Current/total connections (per stats snapshot)\n");
            metrics.push_str("# TYPE fenicdb_connections_current gauge\n");
            metrics.push_str(&format!("fenicdb_connections_current {}\n\n", conns));
        }

        // Slow queries currently retained (top-N bounded; see slowlog config).
        if let Ok(slow_count) = conn.query_row(
            "SELECT COUNT(*) FROM slow_queries",
            [],
            |row| row.get::<_, i64>(0),
        ) {
            metrics.push_str("# HELP fenicdb_slow_queries_retained Number of slow queries currently retained\n");
            metrics.push_str("# TYPE fenicdb_slow_queries_retained gauge\n");
            metrics.push_str(&format!("fenicdb_slow_queries_retained {}\n\n", slow_count));
        }

        // Login success / failure totals over the last hour (mirrors the JSON endpoint).
        if let Ok(success_count) = conn.query_row(
            "SELECT COUNT(*) FROM access_logs WHERE success = 1 AND timestamp > strftime('%s', 'now') - 3600",
            [],
            |row| row.get::<_, i64>(0),
        ) {
            metrics.push_str("# HELP fenicdb_login_success_hourly Successful logins in the last hour\n");
            metrics.push_str("# TYPE fenicdb_login_success_hourly gauge\n");
            metrics.push_str(&format!("fenicdb_login_success_hourly {}\n\n", success_count));
        }
        if let Ok(failed_count) = conn.query_row(
            "SELECT COUNT(*) FROM access_logs WHERE success = 0 AND timestamp > strftime('%s', 'now') - 3600",
            [],
            |row| row.get::<_, i64>(0),
        ) {
            metrics.push_str("# HELP fenicdb_login_failures_hourly Failed logins in the last hour\n");
            metrics.push_str("# TYPE fenicdb_login_failures_hourly gauge\n");
            metrics.push_str(&format!("fenicdb_login_failures_hourly {}\n\n", failed_count));
        }
    }

    metrics
}
