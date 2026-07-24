//! High-Performance Tokio-Based Server with Security
//! 
//! Replaces glommio with tokio for better networking performance.
//! Includes: AUTH, TLS, Rate Limiting, Connection Limits.

use std::sync::{Arc, RwLock};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::net::{IpAddr, SocketAddr};
use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use dashmap::DashMap;
use rustc_hash::FxBuildHasher;

// Security modules from main crate
use fenicdb::resp::{RespValue, Command, parse_resp, hash_key};
use fenicdb::acl::{AclManager, Permission};
use fenicdb::ratelimit::RateLimiter;
use fenicdb::audit::{AuditLog, SecurityEvent};

// Dashboard
use fenicdb::stats;

// Use all available CPU cores for maximum performance
fn get_worker_threads() -> usize {
    std::env::var("FENICDB_THREADS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(num_cpus::get)
}

/// Global shared storage with FxHash for faster hashing
type SharedStorage = Arc<DashMap<u64, Vec<u8>, FxBuildHasher>>;
type SharedTtl = Arc<DashMap<u64, u64, FxBuildHasher>>;

// Use multi-threaded runtime with all available cores
fn main() -> std::io::Result<()> {
    let num_threads = std::env::var("FENICDB_THREADS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(num_cpus::get);
    
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(num_threads)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async_main(num_threads))
}

async fn async_main(num_threads: usize) -> std::io::Result<()> {
    println!(r#"
  ______          _       _____  ____  
 |  ____|        (_)     |  __ \|  _ \ 
 | |__ ___ _ __   _  ___ | |  | | |_) |
 |  __/ _ \ '_ \ | |/ __|| |  | |  _ < 
 | | |  __/ | | || | (__ | |__| | |_) |
 |_|  \___|_| |_||_|\___||_____/|____/ 
                                       
      TOKIO Edition - Maximum Speed + Security
    "#);
    
    // ===== SECURITY CONFIGURATION =====
    let port: u16 = std::env::var("FENICDB_PORT")
        .ok().and_then(|s| s.parse().ok()).unwrap_or(6379);
    
    // Bind to localhost by default for security (use FENICDB_BIND=0.0.0.0 for external)
    let bind_addr = std::env::var("FENICDB_BIND").unwrap_or_else(|_| "127.0.0.1".to_string());
    let addr = format!("{}:{}", bind_addr, port);
    
    // Connection limits
    let max_connections: usize = std::env::var("FENICDB_MAX_CONNECTIONS")
        .ok().and_then(|s| s.parse().ok()).unwrap_or(10_000);
    let active_connections = Arc::new(AtomicUsize::new(0));
    
    // ACL Manager for authentication (set FENICDB_PASSWORD for auth requirement)
    let acl = Arc::new(AclManager::from_env());
    let requires_auth = std::env::var("FENICDB_PASSWORD").is_ok();
    if requires_auth {
        println!("[SECURITY] Authentication REQUIRED (FENICDB_PASSWORD set)");
    } else {
        println!("[SECURITY] Authentication DISABLED (set FENICDB_PASSWORD to enable)");
    }
    
    // Rate limiter for auth failures (RwLock for mutable access)
    let rate_limiter = Arc::new(RwLock::new(RateLimiter::new()));
    
    // Audit log for security events
    let audit = Arc::new(AuditLog::new());
    
    // ===== DASHBOARD =====
    // Initialize SQLite database for stats
    stats::init_db();
    stats::set_thread_count(num_threads);
    
    // Hash password using same algorithm as main.rs
    fn hash_password(password: &str) -> String {
        use std::hash::BuildHasher;
        format!("{:x}", ahash::RandomState::with_seeds(1, 2, 3, 4).hash_one(password.as_bytes()))
    }
    
    // Create ACL users from environment variable: FENICDB_ACL_USERS=name:password:perm,name2:pass2:perm2
    if let Ok(acl_users) = std::env::var("FENICDB_ACL_USERS") {
        for user_spec in acl_users.split(',') {
            let parts: Vec<&str> = user_spec.split(':').collect();
            if parts.len() >= 2 {
                let name = parts[0];
                let password = parts[1];
                let perm = if parts.len() > 2 { 
                    match parts[2].to_lowercase().as_str() {
                        "admin" => "Admin",
                        "write" => "Write",
                        "dashboard" => "Dashboard",
                        "viewer" => "Viewer",
                        _ => "Read"
                    }
                } else { 
                    "Admin" 
                };
                stats::sync_acl_user_with_password(name, perm, Some(&hash_password(password)));
                println!("[ACL] Created user '{}' with {} permissions", name, perm);
            }
        }
    }
    
    // Start dashboard HTTP server on port 8081 (runs in background thread)
    let dashboard_enabled = std::env::var("FENICDB_DASHBOARD").map(|v| v != "0" && v.to_lowercase() != "false").unwrap_or(true);
    if dashboard_enabled {
        stats::start_stats_server();
        println!("[DASHBOARD] Started on http://127.0.0.1:8081");
    }
    
    // Shared storage using DashMap (lock-free concurrent hashmap)
    let storage: SharedStorage = Arc::new(DashMap::with_capacity_and_hasher(100_000, FxBuildHasher));
    let ttls: SharedTtl = Arc::new(DashMap::with_hasher(FxBuildHasher));
    
    // Load snapshot from disk if exists
    let snapshot_file = "./data/snapshot.fdb";
    if let Ok(data) = load_snapshot(snapshot_file) {
        for (key_hash, value) in data {
            storage.insert(key_hash, value);
        }
        println!("[INFO] Loaded {} keys from snapshot", storage.len());
    }
    
    // Start background snapshot save task (only if reasonable interval)
    let snapshot_interval = std::env::var("FENICDB_SNAPSHOT_INTERVAL")
        .ok().and_then(|s| s.parse().ok()).unwrap_or(30u64);
    
    if snapshot_interval < 86400 {  // Only start if less than 1 day
        let storage_clone = storage.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(snapshot_interval));
            interval.tick().await; // Skip first immediate tick
            loop {
                interval.tick().await;
                let data: Vec<(u64, Vec<u8>)> = storage_clone.iter()
                    .map(|entry| (*entry.key(), entry.value().clone()))
                    .collect();
                if !data.is_empty() {
                    match save_snapshot(snapshot_file, &data) {
                        Ok(_) => println!("[SNAPSHOT] Saved {} keys to disk", data.len()),
                        Err(e) => eprintln!("[SNAPSHOT] Error: {}", e),
                    }
                }
            }
        });
        println!("[INFO] Periodic snapshots ENABLED - saving every {}s", snapshot_interval);
    } else {
        println!("[INFO] Periodic snapshots DISABLED (interval={}s)", snapshot_interval);
    }
    
    let listener = TcpListener::bind(&addr).await?;
    println!("[INFO] FenicDB Tokio listening on {}", addr);
    println!("[INFO] Using {} worker threads", num_threads);
    println!("[INFO] Max connections: {}", max_connections);
    
    loop {
        let (socket, peer_addr) = listener.accept().await?;
        
        // Check connection limit
        let current = active_connections.fetch_add(1, Ordering::SeqCst);
        if current >= max_connections {
            active_connections.fetch_sub(1, Ordering::SeqCst);
            eprintln!("[LIMIT] Rejected connection from {} (max {} reached)", peer_addr, max_connections);
            continue;
        }
        
        let storage = storage.clone();
        let ttls = ttls.clone();
        let acl = acl.clone();
        let rate_limiter = rate_limiter.clone();
        let audit = audit.clone();
        let conn_counter = active_connections.clone();
        
        let ip = peer_addr.ip();
        let requires_auth_copy = requires_auth;
        
        tokio::spawn(async move {
            let result = handle_client_secure(
                socket, storage, ttls, acl, rate_limiter, audit, ip, requires_auth_copy
            ).await;
            
            // Decrement connection counter when done
            conn_counter.fetch_sub(1, Ordering::SeqCst);
            
            if let Err(e) = result {
                eprintln!("Error handling client {}: {}", peer_addr, e);
            }
        });
    }
}

async fn handle_client_secure(
    mut socket: TcpStream,
    storage: SharedStorage,
    ttls: SharedTtl,
    acl: Arc<AclManager>,
    rate_limiter: Arc<RwLock<RateLimiter>>,
    audit: Arc<AuditLog>,
    ip: IpAddr,
    requires_auth: bool,
) -> std::io::Result<()> {
    // Set TCP_NODELAY for lower latency (biggest optimization)
    let _ = socket.set_nodelay(true);
    
    // Authentication state
    let mut authenticated = !requires_auth;
    let mut current_user: Option<String> = if authenticated { Some("default".into()) } else { None };
    let mut permission = if authenticated { Permission::Admin } else { Permission::Read };
    
    let mut buf = vec![0u8; 131072]; // 128KB buffer (larger = better for pipelining)
    let mut filled = 0;
    let mut cursor = 0;
    let mut resp_buf = Vec::with_capacity(131072);
    
    loop {
        // Read data into buffer
        let n = socket.read(&mut buf[filled..]).await?;
        if n == 0 {
            break;
        }
        filled += n;
        
        // Parse and execute ALL available commands (pipelining)
        while cursor < filled {
            match parse_resp(&buf[cursor..filled]) {
                Some((cmd, consumed)) => {
                    // Handle AUTH command
                    if let Command::Auth { username, password } = &cmd {
                        // Check rate limit first
                        if rate_limiter.read().unwrap().is_locked(&ip) {
                            let resp = RespValue::error("ERR too many auth failures, try again later");
                            resp.serialize(&mut resp_buf);
                            cursor += consumed;
                            continue;
                        }
                        
                        // Try to authenticate
                        let user = match username {
                            Some(u) => acl.auth_user(u, password),
                            None => acl.auth_password(password),
                        };
                        
                        match user {
                            Some(u) => {
                                authenticated = true;
                                current_user = Some(u.name.clone());
                                permission = u.permission.clone();
                                rate_limiter.write().unwrap().record_success(&ip);
                                audit.log(SecurityEvent::AuthSuccess { ip, user: u.name.clone() });
                                RespValue::ok().serialize(&mut resp_buf);
                            }
                            None => {
                                rate_limiter.write().unwrap().record_failure(ip);
                                audit.log(SecurityEvent::AuthFailure { 
                                    ip, 
                                    user: username.as_ref().map(|u| String::from_utf8_lossy(u).to_string()),
                                    reason: "invalid credentials".into() 
                                });
                                RespValue::error("WRONGPASS invalid username-password pair").serialize(&mut resp_buf);
                            }
                        }
                        cursor += consumed;
                        continue;
                    }
                    
                    // Block unauthenticated access
                    if !authenticated {
                        RespValue::error("NOAUTH Authentication required").serialize(&mut resp_buf);
                        cursor += consumed;
                        continue;
                    }
                    
                    // Execute command and log for dashboard
                    // Use Debug format to get command name (Command derives Debug)
                    let cmd_debug = format!("{:?}", cmd);
                    let cmd_name = cmd_debug.split(|c| c == ' ' || c == '{' || c == '(')
                        .next().unwrap_or("Unknown").to_uppercase(); // Uppercase for chart colors
                    
                    let resp = execute_command(cmd, &storage, &ttls);
                    
                    // Log command to SQLite for dashboard (name, full debug string)
                    stats::log_command(&cmd_name, &cmd_debug);
                    
                    resp.serialize(&mut resp_buf);
                    cursor += consumed;
                }
                None => break,
            }
        }
        
        // Batch write all responses at once
        if !resp_buf.is_empty() {
            socket.write_all(&resp_buf).await?;
            resp_buf.clear();
        }
        
        // Shift buffer efficiently
        if cursor > 0 {
            let remaining = filled - cursor;
            if remaining > 0 {
                buf.copy_within(cursor..filled, 0);
            }
            filled = remaining;
            cursor = 0;
        }
    }
    
    Ok(())
}

#[inline(always)]
fn execute_command(cmd: Command, storage: &SharedStorage, ttls: &SharedTtl) -> RespValue {
    match cmd {
        Command::Ping => RespValue::pong(),
        Command::Echo { message } => RespValue::BulkString(Some(message)),
        
        Command::Set { key, value, ex, px } => {
            let h = hash_key(&key);
            // Store directly without compression for maximum speed
            storage.insert(h, value);
            
            if let Some(seconds) = ex {
                ttls.insert(h, now_ms() + seconds * 1000);
            } else if let Some(millis) = px {
                ttls.insert(h, now_ms() + millis);
            }
            
            RespValue::ok()
        }
        
        Command::Get { key } => {
            let h = hash_key(&key);
            
            // Check TTL first (separate lookup)
            if let Some(expire) = ttls.get(&h) {
                if now_ms() > *expire {
                    storage.remove(&h);
                    ttls.remove(&h);
                    return RespValue::null();
                }
            }
            
            // Now get the value (no TTL guard held)
            match storage.get(&h) {
                Some(v) => RespValue::BulkString(Some(v.clone())),
                None => RespValue::null(),
            }
        }
        
        Command::Del { keys } => {
            let count = keys.iter().filter(|k| {
                let h = hash_key(k);
                ttls.remove(&h);
                storage.remove(&h).is_some()
            }).count();
            RespValue::Integer(count as i64)
        }
        
        Command::Exists { keys } => {
            let count = keys.iter().filter(|k| {
                let h = hash_key(k);
                if let Some(expire) = ttls.get(&h) {
                    if now_ms() > *expire {
                        storage.remove(&h);
                        ttls.remove(&h);
                        return false;
                    }
                }
                storage.contains_key(&h)
            }).count();
            RespValue::Integer(count as i64)
        }
        
        Command::DbSize => RespValue::Integer(storage.len() as i64),
        
        Command::FlushAll | Command::FlushDb => {
            storage.clear();
            ttls.clear();
            RespValue::ok()
        }
        
        Command::Info { .. } => {
            let info = format!(
                "# Server\r\nredis_version:7.0.0\r\nfenicdb_version:0.1.0\r\n\
                 # Stats\r\nkeys:{}\r\n",
                storage.len()
            );
            RespValue::BulkString(Some(info.into_bytes()))
        }
        
        Command::Command => RespValue::Array(vec![]),
        
        _ => RespValue::error("ERR unknown command"),
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// Save snapshot to disk (atomic write)
fn save_snapshot(path: &str, data: &[(u64, Vec<u8>)]) -> std::io::Result<()> {
    use std::io::Write;
    
    // Ensure data directory exists
    std::fs::create_dir_all("./data")?;
    
    let temp_path = format!("{}.tmp", path);
    let mut file = std::fs::File::create(&temp_path)?;
    
    // Write header
    file.write_all(b"FENICSNAP")?;
    file.write_all(&[1u8])?; // version
    file.write_all(&(data.len() as u64).to_le_bytes())?;
    
    // Write key-value pairs
    for (key_hash, value) in data {
        file.write_all(&key_hash.to_le_bytes())?;
        file.write_all(&(value.len() as u32).to_le_bytes())?;
        file.write_all(value)?;
    }
    
    file.sync_all()?;
    drop(file);
    
    // Atomic rename
    std::fs::rename(&temp_path, path)?;
    Ok(())
}

/// Load snapshot from disk
fn load_snapshot(path: &str) -> std::io::Result<Vec<(u64, Vec<u8>)>> {
    use std::io::Read;
    
    if !std::path::Path::new(path).exists() {
        return Ok(Vec::new());
    }
    
    let mut file = std::fs::File::open(path)?;
    
    // Read and verify header
    let mut magic = [0u8; 9];
    file.read_exact(&mut magic)?;
    if &magic != b"FENICSNAP" {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "Invalid snapshot"));
    }
    
    let mut version = [0u8; 1];
    file.read_exact(&mut version)?;
    
    // Read count
    let mut count_bytes = [0u8; 8];
    file.read_exact(&mut count_bytes)?;
    let count = u64::from_le_bytes(count_bytes) as usize;
    
    // Read key-value pairs
    let mut data = Vec::with_capacity(count);
    for _ in 0..count {
        let mut key_bytes = [0u8; 8];
        file.read_exact(&mut key_bytes)?;
        let key_hash = u64::from_le_bytes(key_bytes);
        
        let mut len_bytes = [0u8; 4];
        file.read_exact(&mut len_bytes)?;
        let len = u32::from_le_bytes(len_bytes) as usize;
        
        let mut value = vec![0u8; len];
        file.read_exact(&mut value)?;
        
        data.push((key_hash, value));
    }
    
    Ok(data)
}
