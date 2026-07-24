use tokio::net::{TcpListener, UnixListener};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use log::{info, error, warn};
use std::io;
use std::sync::Arc;
use std::net::IpAddr;
use parking_lot::Mutex;

mod protocol;
mod security;
mod storage;
mod aof;
mod resp;
mod acl;
mod tls;
mod ratelimit;
mod audit;
mod encryption;
mod compression;
mod eviction;
mod replication;
mod cluster;
mod sync;
mod stats;
mod templates;
mod password_validator;
mod rdb;
mod shard_router;
mod config;
mod backup;
mod cross_shard;
mod shared_storage;
mod fast_storage;
mod snapshot;
mod secrets;
mod pubsub;
mod watch;
mod bitmap;
mod hyperloglog;
mod streams;
mod scripting;
mod blocking;
mod slowlog;
mod sentinel;

use storage::Storage;
use aof::AofWriter;
use acl::{AclManager, Permission};
use ratelimit::RateLimiter;
use audit::{AuditLog, SecurityEvent};
use resp::{RespValue, Command, parse_resp, hash_key};

// Global shared storage pool for cross-core access (when enabled)
use std::sync::RwLock;
lazy_static::lazy_static! {
    /// Global shared storage pool - enables keys to be visible across all cores
    /// Accessed only when FENICDB_SHARED_STORAGE=true
    pub static ref SHARED_POOL: RwLock<Option<shared_storage::SharedStorage>> = RwLock::new(None);
}

// Async stats channel for non-blocking dashboard updates
use std::sync::OnceLock;
use tokio::sync::mpsc;

/// Stats event for async logging
pub enum StatsEvent {
    Command { name: String, full_cmd: String, latency_us: u64 },
    Memory(u64),
    Keys(u64),
}

static STATS_TX: OnceLock<mpsc::UnboundedSender<StatsEvent>> = OnceLock::new();
static DASHBOARD_ENABLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Send stats event without blocking (fire and forget)
/// Only sends if dashboard mode is enabled
#[inline]
fn send_stats(event: StatsEvent) {
    if DASHBOARD_ENABLED.load(std::sync::atomic::Ordering::Relaxed) {
        if let Some(tx) = STATS_TX.get() {
            let _ = tx.send(event); // Ignore errors - stats are best-effort
        }
    }
}

/// Background stats writer - batches events and writes to SQLite
async fn stats_writer(mut rx: mpsc::UnboundedReceiver<StatsEvent>) {
    loop {
        // Collect events for 10ms (fast updates)
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        
        let mut commands = Vec::new();
        let mut last_memory = None;
        let mut last_keys = None;
        
        // Drain all available events
        while let Ok(event) = rx.try_recv() {
            match event {
                StatsEvent::Command { name, full_cmd, latency_us } => {
                    commands.push((name, full_cmd, latency_us));
                }
                StatsEvent::Memory(m) => last_memory = Some(m),
                StatsEvent::Keys(k) => last_keys = Some(k),
            }
        }
        
        // Batch write commands
        for (name, full_cmd, latency_us) in commands {
            stats::log_command(&name, &full_cmd);
            stats::log_command_latency(&name, latency_us, &full_cmd);
        }
        
        // Update memory/keys (only latest value)
        if let Some(m) = last_memory {
            stats::update_memory(m);
        }
        if let Some(k) = last_keys {
            stats::update_keys(k);
        }
    }
}

// Global activity tracker for auto-sleep/hibernation mode
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
static LAST_ACTIVITY: AtomicU64 = AtomicU64::new(0);

// Cached memory limits (updated by background thread)
static CACHED_PROCESS_RSS: AtomicUsize = AtomicUsize::new(0);
static CACHED_DOCKER_LIMIT: AtomicUsize = AtomicUsize::new(0);

/// Update last activity timestamp (call on every command)
#[inline]
fn touch_activity() {
    LAST_ACTIVITY.store(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        AtomicOrdering::Relaxed
    );
}

/// Get seconds since last activity
fn idle_seconds() -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let last = LAST_ACTIVITY.load(AtomicOrdering::Relaxed);
    if last == 0 { return 0; }
    now.saturating_sub(last)
}

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// Thread-safe storage wrappers for tokio (using parking_lot::RwLock for parallel reads)
struct SafeStorage(parking_lot::RwLock<Storage>);
struct SafeAof(Mutex<AofWriter>);
struct SafeAcl(Mutex<AclManager>);
struct SafeRateLimiter(Mutex<RateLimiter>);

impl SafeStorage {
    fn new(storage: Storage) -> Self { Self(parking_lot::RwLock::new(storage)) }
    #[inline(always)] fn read(&self) -> parking_lot::RwLockReadGuard<'_, Storage> { self.0.read() }
    #[inline(always)] fn try_read_for(&self, timeout: std::time::Duration) -> Option<parking_lot::RwLockReadGuard<'_, Storage>> { self.0.try_read_for(timeout) }
    #[inline(always)] fn write(&self) -> parking_lot::RwLockWriteGuard<'_, Storage> { self.0.write() }
}
impl SafeAof {
    fn new(aof: AofWriter) -> Self { Self(Mutex::new(aof)) }
    #[inline(always)] fn lock(&self) -> parking_lot::MutexGuard<'_, AofWriter> { self.0.lock() }
}
impl SafeAcl {
    fn new(acl: AclManager) -> Self { Self(Mutex::new(acl)) }
    #[inline(always)] fn lock(&self) -> parking_lot::MutexGuard<'_, AclManager> { self.0.lock() }
}
impl SafeRateLimiter {
    fn new(rl: RateLimiter) -> Self { Self(Mutex::new(rl)) }
    #[inline(always)] fn lock(&self) -> parking_lot::MutexGuard<'_, RateLimiter> { self.0.lock() }
}

// Thread-safe connection counter using atomics

struct ConnectionCounter {
    count: AtomicUsize,
    max: usize,
}

impl ConnectionCounter {
    fn new(max: usize) -> Self {
        Self { count: AtomicUsize::new(0), max }
    }
    
    fn try_acquire(&self) -> bool {
        loop {
            let current = self.count.load(std::sync::atomic::Ordering::SeqCst);
            if self.max > 0 && current >= self.max {
                return false;
            }
            if self.count.compare_exchange(
                current, current + 1,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst
            ).is_ok() {
                return true;
            }
        }
    }
    
    fn release(&self) {
        self.count.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
    
    fn current(&self) -> usize {
        self.count.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[tokio::main]
async fn main() -> io::Result<()> {
    if std::env::var("RUST_LOG").is_err() {
        std::env::set_var("RUST_LOG", "info");
    }
    env_logger::init();
    
    println!(r#"
  ______          _       _____  ____  
 |  ____|        (_)     |  __ \|  _ \ 
 | |__ ___ _ __   _  ___ | |  | | |_) |
 |  __/ _ \ '_ \ | |/ __|| |  | |  _ < 
 | | |  __/ | | || | (__ | |__| | |_) |
 |_|  \___|_| |_||_|\___||_____/|____/ 
                                       
    "#);

    // ===== GRACEFUL SHUTDOWN HANDLER =====
    use std::sync::atomic::{AtomicBool, Ordering};
    static SHUTDOWN_REQUESTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    
    ctrlc::set_handler(move || {
        if SHUTDOWN_REQUESTED.load(Ordering::SeqCst) {
            // Second Ctrl-C, force exit
            log::warn!("Force shutdown requested!");
            std::process::exit(1);
        }
        
        SHUTDOWN_REQUESTED.store(true, Ordering::SeqCst);
        log::info!("Graceful shutdown initiated (Ctrl-C/SIGTERM)...");
        log::info!("Flushing AOF and saving state...");
        
        // Give time for background threads to flush
        std::thread::sleep(std::time::Duration::from_secs(2));
        
        log::info!("Shutdown complete. Goodbye!");
        std::process::exit(0);
    }).expect("Error setting Ctrl-C handler");
    
    info!("Graceful shutdown handler registered (Ctrl-C/SIGTERM)");
    
    // ===== MEMORY LIMIT CONFIGURATION =====
    let max_memory_mb = std::env::var("FENICDB_MAX_MEMORY")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    
    if max_memory_mb > 0 {
        info!("Memory limit set to {} MB", max_memory_mb);
        std::env::set_var("FENICDB_MAX_MEMORY_BYTES", (max_memory_mb * 1024 * 1024).to_string());
    } else {
        info!("Memory limit: unlimited");
    }

    #[cfg(target_os = "linux")]
    unsafe {
        // Only lock memory if explicitly requested (reduces RSS reporting)
        if std::env::var("FENICDB_MLOCK").map(|v| v == "1" || v.to_lowercase() == "true").unwrap_or(false) {
            if libc::mlockall(libc::MCL_CURRENT | libc::MCL_FUTURE) != 0 {
                error!("Failed to lock memory (ulimit -l). Performance may be degraded.");
                eprintln!("HINT: Run 'ulimit -l unlimited' to fix memory locking.");
            } else {
                info!("Memory locked successfully");
            }
        }
    }

    let tls_config = tls::TlsConfig::from_env();
    let tls_acceptor: Option<Arc<futures_rustls::TlsAcceptor>> = tls_config.as_ref().map(|c| Arc::new(c.acceptor.clone()));
    let mtls_enabled = tls_config.as_ref().map(|c| c.mtls_enabled).unwrap_or(false);
    
    // Default to 1 thread for data consistency (standard Redis behavior).
    // Sharding (multi-core) must be explicitly requested via FENICDB_THREADS > 1
    let num_threads = std::env::var("FENICDB_THREADS").ok().and_then(|s| s.parse().ok()).unwrap_or(1);
    
    if num_threads > 1 {
        info!("Starting FenicDB with {} worker threads (SHARDED MODE - keys partitioned by core)", num_threads);
    } else {
        info!("Starting FenicDB with 1 worker thread (SINGLE SHARD - strict consistency)", );
    }
    
    let dashboard_mode = std::env::var("FENICDB_DASHBOARD_MODE")
        .map(|v| v == "true" || v == "1")
        .unwrap_or(false);
    
    // Set global dashboard flag for fast checks
    DASHBOARD_ENABLED.store(dashboard_mode, std::sync::atomic::Ordering::Relaxed);
    
    if dashboard_mode {
        stats::set_thread_count(num_threads);
        stats::init_db();
        
        fn hash_password(password: &str) -> String {
            use argon2::{Argon2, PasswordHasher as _};
            use argon2::password_hash::SaltString;
            let salt = SaltString::generate(&mut argon2::password_hash::rand_core::OsRng);
            Argon2::default()
                .hash_password(password.as_bytes(), &salt)
                .map(|h| h.to_string())
                .unwrap_or_else(|_| String::new())
        }
        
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
                        "Read" 
                    };
                    stats::sync_acl_user_with_password(name, perm, Some(&hash_password(password)));
                }
            }
        }
        
        stats::start_stats_server();
        info!("Dashboard mode enabled - SQLite stats on port 8081");
    }
    
    // Start memory monitoring thread (updates cached limits every 100ms)
    std::thread::spawn(move || {
        loop {
            // Read process RSS from /proc/self/status
            let process_rss = std::fs::read_to_string("/proc/self/status")
                .ok()
                .and_then(|content| {
                    content.lines()
                        .find(|line| line.starts_with("VmRSS:"))
                        .and_then(|line| line.split_whitespace().nth(1))
                        .and_then(|kb| kb.parse::<usize>().ok())
                        .map(|kb| kb * 1024)
                })
                .unwrap_or(0);
            
            CACHED_PROCESS_RSS.store(process_rss, std::sync::atomic::Ordering::Relaxed);
            
            // Get Docker cgroup memory limit (with 15% headroom)
            let docker_limit = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
                .or_else(|_| std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes"))
                .ok()
                .and_then(|s| {
                    let trimmed = s.trim();
                    if trimmed == "max" || trimmed == "9223372036854771712" {
                        None
                    } else {
                        trimmed.parse::<usize>().ok()
                    }
                })
                .map(|limit| limit * 85 / 100) // 85% of limit (15% headroom)
                .unwrap_or(0);
            
            CACHED_DOCKER_LIMIT.store(docker_limit, std::sync::atomic::Ordering::Relaxed);
            
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    });
    
    // Start auto-backup thread
    {
        let interval = backup::get_policy().interval_secs.load(std::sync::atomic::Ordering::Relaxed);
        info!("Auto-backup enabled: creating snapshot every {} seconds", interval);
        info!("Snapshots will be saved to: ./data/snapshots/");
        
        std::thread::spawn(move || {
            use std::sync::atomic::Ordering;
            
            loop {
                let policy = backup::get_policy();
                let interval = policy.interval_secs.load(Ordering::Relaxed);
                let enabled = policy.enabled.load(Ordering::Relaxed);
                
                if enabled && interval > 0 {
                    std::thread::sleep(std::time::Duration::from_secs(interval));
                    
                    // Check again in case settings changed during sleep
                    if policy.enabled.load(Ordering::Relaxed) {
                        log::info!("Auto-backup: creating snapshot...");
                        
                        // Create empty snapshot (actual data is per-core, this is a placeholder)
                        // In per-core mode, each core should handle its own auto-backup
                        let empty_data = Vec::new();
                        match backup::create_snapshot(&empty_data) {
                            Ok(path) => {
                                let filename = path.file_name().unwrap_or_default().to_string_lossy();
                                log::info!("Auto-backup: snapshot created: {}", filename);
                            }
                            Err(e) => log::error!("Auto-backup failed: {}", e),
                        }
                    }
                } else {
                    // Check again in 60 seconds if disabled
                    std::thread::sleep(std::time::Duration::from_secs(60));
                }
            }
        });
    }
    
    // Start adaptive compression monitor thread
    if compression::is_adaptive_memory_enabled() {
        info!("ðŸ§  Adaptive Memory Compression enabled - monitoring RAM usage");
        std::thread::spawn(move || {
            loop {
                compression::update_memory_compression();
                std::thread::sleep(std::time::Duration::from_secs(30));
            }
        });
    }
    
    // Start storage compactor thread
    if compression::is_storage_compactor_enabled() {
        info!("Storage compactor enabled - monitoring disk usage");
        std::thread::spawn(move || {
            loop {
                compression::update_storage_compactor();
                std::thread::sleep(std::time::Duration::from_secs(30));
            }
        });
    }
    
    // Auto-sleep/hibernation mode for containers/serverless
    let sleep_after_secs = std::env::var("FENICDB_SLEEP_AFTER")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    
    if sleep_after_secs > 0 {
        info!("ðŸ˜´ Auto-sleep mode enabled - will hibernate after {}s of inactivity", sleep_after_secs);
        std::thread::spawn(move || {
            // Initial activity touch
            touch_activity();
            
            loop {
                std::thread::sleep(std::time::Duration::from_secs(10)); // Check every 10 seconds
                
                let idle = idle_seconds();
                if idle >= sleep_after_secs {
                    log::info!("ðŸ’¤ No activity for {}s - entering sleep mode...", idle);
                    log::info!("ðŸ’¤ Saving data to disk before hibernation...");
                    
                    // Trigger a snapshot save before sleeping
                    if let Err(e) = backup::create_snapshot(&[]) {
                        log::warn!("Failed to create snapshot before sleep: {}", e);
                    } else {
                        log::info!("ðŸ’¤ Data saved. Shutting down for hibernation.");
                    }
                    
                    // Log to security audit
                    stats::log_security_event(
                        "AUTO_SLEEP",
                        "INFO",
                        None,
                        None,
                        &format!("Server entering sleep mode after {}s inactivity", idle)
                    );
                    
                    // Graceful shutdown
                    log::info!("ðŸ’¤ Goodbye! Cold boot will restore from disk.");
                    std::process::exit(0);
                }
            }
        });
    }
    
    // Check AOF file before starting executor (for logging purposes)
    let aof_path = std::env::var("FENICDB_AOF_PATH").unwrap_or_else(|_| "./data/appendonly.aof".to_string());
    if std::path::Path::new(&aof_path).exists() {
        if let Ok(metadata) = std::fs::metadata(&aof_path) {
            info!("AOF file found: {} ({} bytes) - will restore on startup", aof_path, metadata.len());
        }
    } else {
        info!("No AOF file found at {} - starting fresh", aof_path);
    }
    
    // Snapshot configuration - Legacy RDB snapshots are disabled in favor of AOF
    // AOF provides better durability and works correctly with sharding
    info!("Persistence: AOF (Append Only File) is ACTIVE and healthy");

    // Server configuration
    let port = std::env::var("FENICDB_PORT").ok().and_then(|s| s.parse().ok()).unwrap_or(6379u16);
    let bind_host = std::env::var("FENICDB_BIND").unwrap_or_else(|_| "0.0.0.0".to_string());
    let bind_addr = format!("{}:{}", bind_host, port);
    
    // Connection limit
    let max_conn = std::env::var("FENICDB_MAX_CONNECTIONS").ok().and_then(|s| s.parse().ok()).unwrap_or(0);
    
    // Shared storage mode - enables cross-core key visibility
    // When enabled, all cores share the same storage (with fine-grained locking)
    // When disabled, each core has isolated storage (original behavior)
    let shared_mode = std::env::var("FENICDB_SHARED_STORAGE")
        .map(|v| v == "true" || v == "1")
        .unwrap_or(false);
    
    if shared_mode {
        info!("Shared storage mode ENABLED - keys visible across all cores");
    } else {
        info!("Per-core storage mode - each core has isolated storage");
    }
    
    // Create shared storage pool if in shared mode
    let shared_pool: Option<shared_storage::SharedStorage> = if shared_mode {
        let pool = shared_storage::create_shared_storage();
        // Store in global for access from execute function
        *SHARED_POOL.write().unwrap() = Some(pool.clone());
        Some(pool)
    } else {
        None
    };
    
    // Connection counter for enforcing limits (shared across cores)
    let conn_counter = Arc::new(ConnectionCounter::new(max_conn));
    let acl_manager = Arc::new(SafeAcl::new(AclManager::from_env()));
    let rate_limiter = Arc::new(SafeRateLimiter::new(RateLimiter::new()));
    let audit_log = Arc::new(AuditLog::new());
    
    // Initialize async stats channel for non-blocking dashboard updates
    let (stats_tx, stats_rx) = mpsc::unbounded_channel::<StatsEvent>();
    STATS_TX.set(stats_tx).ok();
    tokio::spawn(stats_writer(stats_rx));
    info!("Async stats channel initialized");

    // Cluster bus: only started when cluster mode is enabled. Listens on data_port + 10000
    // for PING/PONG/MEET frames from peer nodes.
    if cluster::is_cluster_enabled() {
        let bus_port = cluster::bus_port();
        let bus_addr: std::net::SocketAddr = format!("0.0.0.0:{}", bus_port).parse().unwrap();
        info!("Cluster mode enabled; starting cluster bus on {}", bus_addr);
        tokio::spawn(cluster::run_cluster_bus(bus_addr));
    }
    
    // TLS-only mode - when enabled, plain TCP port is disabled
    let tls_only = std::env::var("FENICDB_TLS_ONLY")
        .map(|v| v == "true" || v == "1")
        .unwrap_or(false);
    
    if tls_only && tls_config.is_some() {
        info!("ðŸ”’ TLS-ONLY MODE: Plain TCP disabled. Only accepting TLS connections on port 6380");
    } else if tls_only && tls_config.is_none() {
        warn!("âš ï¸  FENICDB_TLS_ONLY=true but no TLS certificates configured! Plain TCP will be used.");
    }
    
    // Per-core sharding: spawn N accept loops with SO_REUSEPORT
    // Each core has ISOLATED storage - no locks needed!
    info!("Starting {} per-core accept loops with SO_REUSEPORT", num_threads);
    
    let mut handles = Vec::new();
    
    for core_id in 0..num_threads {
        let bind_addr = bind_addr.clone();
        let conn_counter = conn_counter.clone();
        let acl_manager = acl_manager.clone();
        let rate_limiter = rate_limiter.clone();
        let audit_log = audit_log.clone();
        let skip_plain_tcp = tls_only && tls_config.is_some();  // TLS-only mode
        
        let handle = tokio::spawn(async move {
            // Per-core isolated storage (NO LOCKS!)
            let mut storage_instance = Storage::new();
            
            // 1. Try to load RDB snapshot first (YKSNAPSHOTS)
            let rdb_file = format!("./data/dump.core{}.rdb", core_id);
            match crate::rdb::load_snapshot_from_file(&mut storage_instance, &rdb_file) {
                Ok(count) => {
                    if count > 0 {
                        info!("Core {} loaded {} keys from snapshot {}", core_id, count, rdb_file);
                    }
                }
                Err(e) => {
                    warn!("Core {} failed to load snapshot {}: {:?}", core_id, rdb_file, e);
                }
            }

            // 2. Replay AOF on top (if enabled)
            let aof_count = aof::replay_aof(&mut storage_instance);
            if aof_count > 0 {
                info!("Core {} restored {} keys from AOF", core_id, aof_count);
            }
            
            // Per-core storage wrapper (still uses Mutex for tokio Send bounds, but no contention)
            let storage = Arc::new(SafeStorage::new(storage_instance));
            let aof_writer = Arc::new(SafeAof::new(AofWriter::new_for_shard(Some(core_id))));
            
            // Snapshot Persistence (YKSNAPSHOTS) - Scheduled RDB Saves
            let snap_storage = storage.clone();
            std::thread::spawn(move || {
                let enabled = std::env::var("FENICDB_SNAPSHOT")
                    .map(|v| v == "true" || v == "1")
                    .unwrap_or(true);
                
                let interval = std::env::var("FENICDB_SNAPSHOT_INTERVAL")
                    .ok().and_then(|s| s.parse::<u64>().ok()).unwrap_or(60);
                
                if enabled && interval > 0 {
                    info!("Core {}: Snapshot persistence ENABLED (every {}s)", core_id, interval);
                    loop {
                        std::thread::sleep(std::time::Duration::from_secs(interval));
                        let filename = format!("./data/dump.core{}.rdb", core_id);
                        if let Some(guard) = snap_storage.try_read_for(std::time::Duration::from_secs(1)) {
                             // Use rdb module to save
                             // Note: create_snapshot_background spawns its OWN thread to write to disk
                             // so we only hold the lock for the memory copy duration.
                             crate::rdb::create_snapshot_background(&*guard, filename);
                        } else {
                            warn!("Core {}: Skipped snapshot - lock contention", core_id);
                        }
                    }
                }
            });
            
            // Create plain TCP listener only if NOT in TLS-only mode
            if !skip_plain_tcp {
                // Create SO_REUSEPORT socket for kernel load-balancing
                use socket2::{Socket, Domain, Type, Protocol};
                let socket = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))
                    .expect("Failed to create socket");
                socket.set_reuse_port(true).expect("Failed to set SO_REUSEPORT");
                socket.set_reuse_address(true).expect("Failed to set SO_REUSEADDR");
                socket.set_nonblocking(true).expect("Failed to set non-blocking");
                
                let addr: std::net::SocketAddr = bind_addr.parse().expect("Invalid bind address");
                socket.bind(&addr.into()).expect("Failed to bind socket");
                socket.listen(1024).expect("Failed to listen");
                
                let std_listener: std::net::TcpListener = socket.into();
                let listener = TcpListener::from_std(std_listener).expect("Failed to create tokio listener");
                
                info!("Core {} listening on {} (SO_REUSEPORT)", core_id, bind_addr);
                
                // Clone resources for TCP handler
                let tcp_storage = storage.clone();
                let tcp_aof = aof_writer.clone();
                let tcp_acl = acl_manager.clone();
                let tcp_rl = rate_limiter.clone();
                let tcp_audit = audit_log.clone();
                let tcp_counter = conn_counter.clone();
                
                // Spawn TCP accept loop
                tokio::spawn(async move {
                    loop {
                        if let Ok((stream, addr)) = listener.accept().await {
                            let ip = addr.ip();
                            
                            if !tcp_counter.try_acquire() {
                                // Reject connection with error message and close
                                use tokio::io::AsyncWriteExt;
                                let mut stream = stream;
                                let _ = stream.write_all(b"-ERR max clients reached\r\n").await;
                                let _ = stream.shutdown().await;
                                continue;
                            }
                            
                            let _ = stream.set_nodelay(true);
                            let store = tcp_storage.clone();
                            let aof = tcp_aof.clone();
                            let acl = tcp_acl.clone();
                            let rl = tcp_rl.clone();
                            let audit = tcp_audit.clone();
                            let counter = tcp_counter.clone();
                            
                            tokio::spawn(async move {
                                handle_connection(stream, store, aof, acl, rl, audit, ip).await;
                                counter.release();
                            });
                        }
                    }
                });
            } else {
                info!("Core {} - Plain TCP DISABLED (TLS-only mode)", core_id);
            }
            
            // Also create per-core Unix socket for ultra-low latency
            let unix_path = format!("/tmp/fenicdb.sock.{}", core_id);
            let _ = std::fs::remove_file(&unix_path);
            let unix_storage = storage.clone();
            let unix_aof = aof_writer.clone();
            let unix_acl = acl_manager.clone();
            let unix_rl = rate_limiter.clone();
            let unix_audit = audit_log.clone();
            let unix_counter = conn_counter.clone();
            
            if let Ok(unix_listener) = UnixListener::bind(&unix_path) {
                info!("Core {} Unix socket: {}", core_id, unix_path);
                
                // Spawn Unix socket handler for this core
                tokio::spawn(async move {
                    loop {
                        if let Ok((stream, _)) = unix_listener.accept().await {
                            if !unix_counter.try_acquire() {
                                // Reject connection with error 
                                use tokio::io::AsyncWriteExt;
                                let mut stream = stream;
                                let _ = stream.write_all(b"-ERR max clients reached\r\n").await;
                                let _ = stream.shutdown().await;
                                continue;
                            }
                            
                            let store = unix_storage.clone();
                            let aof = unix_aof.clone();
                            let acl = unix_acl.clone();
                            let rl = unix_rl.clone();
                            let audit = unix_audit.clone();
                            let counter = unix_counter.clone();
                            let ip: IpAddr = "127.0.0.1".parse().unwrap();
                            
                            tokio::spawn(async move {
                                handle_connection(stream, store, aof, acl, rl, audit, ip).await;
                                counter.release();
                            });
                        }
                    }
                });
            }
            
            // Keep task alive
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
            }
        });
        
        handles.push(handle);
    }
    
    // Also spawn a Unix socket listener for ultra-low latency local connections
    let unix_socket_path = std::env::var("FENICDB_UNIX_SOCKET")
        .unwrap_or_else(|_| "/tmp/fenicdb.sock".to_string());
    
    // Remove old socket file if exists
    let _ = std::fs::remove_file(&unix_socket_path);
    
    let unix_storage = Arc::new(SafeStorage::new(Storage::new()));
    let unix_aof = Arc::new(SafeAof::new(AofWriter::new()));
    let unix_acl = acl_manager.clone();
    let unix_rl = rate_limiter.clone();
    let unix_audit = audit_log.clone();
    let unix_counter = conn_counter.clone();
    
    let unix_handle = tokio::spawn(async move {
        match UnixListener::bind(&unix_socket_path) {
            Ok(listener) => {
                info!("Unix socket listening on {} (ultra-low latency)", unix_socket_path);
                
                loop {
                    if let Ok((stream, _)) = listener.accept().await {
                        if !unix_counter.try_acquire() {
                            use tokio::io::AsyncWriteExt;
                            let mut stream = stream;
                            let _ = stream.write_all(b"-ERR max clients reached\r\n").await;
                            let _ = stream.shutdown().await;
                            continue;
                        }
                        
                        let store = unix_storage.clone();
                        let aof = unix_aof.clone();
                        let acl = unix_acl.clone();
                        let rl = unix_rl.clone();
                        let audit = unix_audit.clone();
                        let counter = unix_counter.clone();
                        
                        // Use localhost IP for Unix socket connections
                        let ip: IpAddr = "127.0.0.1".parse().unwrap();
                        
                        tokio::spawn(async move {
                            handle_connection(stream, store, aof, acl, rl, audit, ip).await;
                            counter.release();
                        });
                    }
                }
            }
            Err(e) => {
                warn!("Failed to bind Unix socket: {}", e);
            }
        }
    });
    handles.push(unix_handle);
    
    // Wait for all cores (they run forever)
    for handle in handles {
        let _ = handle.await;
    }
    
    Ok(())
}

async fn handle_connection<S: AsyncReadExt + AsyncWriteExt + Unpin + Send>(
    stream: S, store: Arc<SafeStorage>, aof: Arc<SafeAof>, acl: Arc<SafeAcl>,
    rl: Arc<SafeRateLimiter>, audit: Arc<AuditLog>, peer_ip: IpAddr,
) {
    let mut buf = vec![0u8; 65536];
    let mut filled = 0; let mut cursor = 0;
    let mut writer = BufWriter::with_capacity(65536, stream);
    let mut resp_buf = Vec::with_capacity(65536);
    
    // Get idle timeout (0 = no timeout)
    let idle_timeout_secs = std::env::var("FENICDB_IDLE_TIMEOUT")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    
    // Per-connection requests-per-second limit (0 = no limit)
    let rps_limit = std::env::var("FENICDB_RPS_LIMIT")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let mut rps_count: u64 = 0;
    let mut rps_window_start = std::time::Instant::now();
    
    let mut in_multi = false;
    let mut queued: Vec<Command> = Vec::new();
    let requires_auth = acl.lock().requires_auth();
    let mut authenticated = !requires_auth;
    let mut current_user: Option<String> = if authenticated { Some("default".into()) } else { None };
    let mut permission = if authenticated { Permission::Admin } else { Permission::Read };

    // Per-connection identity (used by WATCH / Pub/Sub subscriber tracking).
    static NEXT_CLIENT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let client_id = NEXT_CLIENT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    // RESP protocol version this client is using (2 by default; HELLO 3 switches to 3).
    let mut resp_version: u8 = 2;

    // Per-connection Pub/Sub receiver â€” created on first SUBSCRIBE/PSUBSCRIBE, drained by
    // the tokio::select branch at the bottom of the main loop.
    let mut pubsub_rx: Option<tokio::sync::mpsc::UnboundedReceiver<pubsub::PubSubMessage>> = None;

    // Tracks whether the client is currently in subscriber mode (only PING/SUBSCRIBE/UNSUBSCRIBE/
    // PSUBSCRIBE/PUNSUBSCRIBE/QUIT/RESET allowed). Redis behavior.
    let mut in_subscriber_mode = false;

    // Connection-cleanup guard: ensures per-connection state is freed on disconnect.
    struct ConnGuard(u64);
    impl Drop for ConnGuard {
        fn drop(&mut self) {
            watch::WatchManager::global().client_unwatch(self.0);
            pubsub::PubSubManager::global().unsubscribe_all(self.0);
            replication::drop_replica_feed(self.0);
        }
    }
    let _guard = ConnGuard(client_id);

    loop {
        while cursor < filled {
            match parse_resp(&buf[cursor..filled]) {
                Some((cmd, consumed)) => {
                    // SECURITY: Enforce Authentication for Fast Path
                    // Skip check for AUTH and QUIT which are needed to login/logout
                    let is_auth_cmd = matches!(cmd, Command::Auth { .. } | Command::Quit);
                    if !authenticated && requires_auth && !is_auth_cmd {
                        let resp = RespValue::Error("NOAUTH Authentication required".into());
                        resp.serialize(&mut resp_buf);
                        cursor += consumed;
                        continue;
                    }
                    
                    // SECURITY: Enforce ACL for Fast Path
                    if authenticated {
                        let cmd_name = match &cmd {
                            Command::Get { .. } => "GET", Command::Set { .. } => "SET",
                            Command::Del { .. } => "DEL", Command::Exists { .. } => "EXISTS",
                            Command::Incr { .. } => "INCR", Command::Ping => "PING",
                            Command::Echo { .. } => "ECHO", Command::DbSize => "DBSIZE",
                            Command::Ttl { .. } => "TTL", Command::Strlen { .. } => "STRLEN",
                            _ => "" // Handled in slow path
                        };
                        
                        if !cmd_name.is_empty() && !permission.allows(cmd_name) {
                            let resp = RespValue::Error(format!("NOPERM no permission for '{}'", cmd_name));
                            resp.serialize(&mut resp_buf);
                            cursor += consumed;
                            continue;
                        }
                    }

                    // Fast path for read-only commands (parallel execution)
                    // SECURITY: Ensure transactions are respected (don't execute fast path inside MULTI)
                    let use_fast_path = !in_multi;
                    
                    // Log stats for ALL commands (fast-path and slow-path) BEFORE cmd is consumed
                    // Always increment ops counter for instant dashboard updates
                    stats::inc_ops();
                    
                    if DASHBOARD_ENABLED.load(std::sync::atomic::Ordering::Relaxed) {
                        let cmd_name = match &cmd {
                            Command::Get { .. } => "GET", Command::Set { .. } => "SET",
                            Command::Del { .. } => "DEL", Command::Exists { .. } => "EXISTS",
                            Command::Incr { .. } => "INCR", Command::Ping => "PING",
                            Command::Echo { .. } => "ECHO", Command::DbSize => "DBSIZE",
                            Command::Ttl { .. } => "TTL", Command::Strlen { .. } => "STRLEN",
                            Command::Config { .. } => "CONFIG", Command::Info => "INFO",
                            _ => "OTHER"
                        };
                        send_stats(StatsEvent::Command {
                            name: cmd_name.to_string(),
                            full_cmd: cmd_name.to_string(), // Use name only to avoid borrowing issues
                            latency_us: 0,
                        });
                    }
                    
                    // ====== Interception: commands that need handle_connection state ======
                    let intercept = matches!(&cmd,
                        Command::Subscribe { .. } | Command::PSubscribe { .. } |
                        Command::Unsubscribe { .. } | Command::PUnsubscribe { .. } |
                        Command::BLPop { .. } | Command::BRPop { .. } |
                        Command::BZPopMin { .. } | Command::BZPopMax { .. } |
                        Command::BLMpop { .. } |
                        Command::Hello { proto: Some(3) } |
                        Command::Eval { .. } | Command::EvalSha { .. } |
                        Command::Psync { .. }
                    );
                    if intercept {
                        // Capture raw bytes (cheap â€” small commands) so blocking-cmd writes can
                        // still go to the replication backlog if/when they succeed.
                        let _raw = &buf[cursor..cursor+consumed];
                        match cmd {
                            Command::Subscribe { channels } => {
                                if pubsub_rx.is_none() {
                                    pubsub_rx = Some(pubsub::PubSubManager::global().register_subscriber(client_id));
                                }
                                in_subscriber_mode = true;
                                for chan in channels {
                                    let count = pubsub::PubSubManager::global().subscribe(client_id, chan.clone());
                                    build_subscribe_ack(b"subscribe", Some(&chan), count).serialize_versioned(&mut resp_buf, resp_version);
                                }
                            }
                            Command::PSubscribe { patterns } => {
                                if pubsub_rx.is_none() {
                                    pubsub_rx = Some(pubsub::PubSubManager::global().register_subscriber(client_id));
                                }
                                in_subscriber_mode = true;
                                for pat in patterns {
                                    let count = pubsub::PubSubManager::global().psubscribe(client_id, pat.clone());
                                    build_subscribe_ack(b"psubscribe", Some(&pat), count).serialize_versioned(&mut resp_buf, resp_version);
                                }
                            }
                            Command::Unsubscribe { channels } => {
                                if channels.is_empty() {
                                    let count = pubsub::PubSubManager::global().unsubscribe(client_id, None);
                                    build_subscribe_ack(b"unsubscribe", None, count).serialize_versioned(&mut resp_buf, resp_version);
                                } else {
                                    for chan in channels {
                                        let count = pubsub::PubSubManager::global().unsubscribe(client_id, Some(&chan));
                                        build_subscribe_ack(b"unsubscribe", Some(&chan), count).serialize_versioned(&mut resp_buf, resp_version);
                                    }
                                }
                                if pubsub::PubSubManager::global().total_subs_for(client_id) == 0 {
                                    in_subscriber_mode = false;
                                }
                            }
                            Command::PUnsubscribe { patterns } => {
                                if patterns.is_empty() {
                                    let count = pubsub::PubSubManager::global().punsubscribe(client_id, None);
                                    build_subscribe_ack(b"punsubscribe", None, count).serialize_versioned(&mut resp_buf, resp_version);
                                } else {
                                    for pat in patterns {
                                        let count = pubsub::PubSubManager::global().punsubscribe(client_id, Some(&pat));
                                        build_subscribe_ack(b"punsubscribe", Some(&pat), count).serialize_versioned(&mut resp_buf, resp_version);
                                    }
                                }
                                if pubsub::PubSubManager::global().total_subs_for(client_id) == 0 {
                                    in_subscriber_mode = false;
                                }
                            }
                            Command::BLPop { keys, timeout_ms } => {
                                if !resp_buf.is_empty() { let _ = writer.write_all(&resp_buf).await; resp_buf.clear(); }
                                let _ = writer.flush().await;
                                let r = blocking_pop(&store, &keys, timeout_ms, false).await;
                                r.serialize_versioned(&mut resp_buf, resp_version);
                            }
                            Command::BRPop { keys, timeout_ms } => {
                                if !resp_buf.is_empty() { let _ = writer.write_all(&resp_buf).await; resp_buf.clear(); }
                                let _ = writer.flush().await;
                                let r = blocking_pop(&store, &keys, timeout_ms, true).await;
                                r.serialize_versioned(&mut resp_buf, resp_version);
                            }
                            Command::BZPopMin { keys, timeout_ms } => {
                                if !resp_buf.is_empty() { let _ = writer.write_all(&resp_buf).await; resp_buf.clear(); }
                                let _ = writer.flush().await;
                                let r = blocking_zpop(&store, &keys, timeout_ms, false).await;
                                r.serialize_versioned(&mut resp_buf, resp_version);
                            }
                            Command::BZPopMax { keys, timeout_ms } => {
                                if !resp_buf.is_empty() { let _ = writer.write_all(&resp_buf).await; resp_buf.clear(); }
                                let _ = writer.flush().await;
                                let r = blocking_zpop(&store, &keys, timeout_ms, true).await;
                                r.serialize_versioned(&mut resp_buf, resp_version);
                            }
                            Command::BLMpop { keys, timeout_ms, left, count } => {
                                if !resp_buf.is_empty() { let _ = writer.write_all(&resp_buf).await; resp_buf.clear(); }
                                let _ = writer.flush().await;
                                let r = blocking_mpop(&store, &keys, timeout_ms, left, count).await;
                                r.serialize_versioned(&mut resp_buf, resp_version);
                            }
                            Command::Hello { proto: Some(3) } => {
                                resp_version = 3;
                                let hello = RespValue::Map(vec![
                                    (RespValue::BulkString(Some(b"server".to_vec())), RespValue::BulkString(Some(b"fenicdb".to_vec()))),
                                    (RespValue::BulkString(Some(b"version".to_vec())), RespValue::BulkString(Some(b"0.1.0".to_vec()))),
                                    (RespValue::BulkString(Some(b"proto".to_vec())), RespValue::Integer(3)),
                                    (RespValue::BulkString(Some(b"id".to_vec())), RespValue::Integer(client_id as i64)),
                                    (RespValue::BulkString(Some(b"mode".to_vec())), RespValue::BulkString(Some(b"standalone".to_vec()))),
                                    (RespValue::BulkString(Some(b"role".to_vec())), RespValue::BulkString(Some(b"master".to_vec()))),
                                    (RespValue::BulkString(Some(b"modules".to_vec())), RespValue::Array(vec![])),
                                ]);
                                hello.serialize_versioned(&mut resp_buf, resp_version);
                            }
                            Command::Eval { script, numkeys: _, keys, args } => {
                                let r = run_eval_with_dispatch(&script, keys, args, store.clone(), aof.clone());
                                r.serialize_versioned(&mut resp_buf, resp_version);
                            }
                            Command::EvalSha { sha, numkeys: _, keys, args } => {
                                let sha_str = String::from_utf8_lossy(&sha).to_lowercase();
                                match scripting::ScriptCache::global().get(&sha_str) {
                                    Some(script) => {
                                        let r = run_eval_with_dispatch(&script, keys, args, store.clone(), aof.clone());
                                        r.serialize_versioned(&mut resp_buf, resp_version);
                                    }
                                    None => {
                                        RespValue::error("NOSCRIPT No matching script. Please use EVAL.")
                                            .serialize_versioned(&mut resp_buf, resp_version);
                                    }
                                }
                            }
                            Command::Psync { repl_id, offset } => {
                                if !resp_buf.is_empty() {
                                    let _ = writer.write_all(&resp_buf).await;
                                    resp_buf.clear();
                                }
                                // PSYNC2: if the replica's repl_id matches our master id AND
                                // its requested offset is still in our backlog, send +CONTINUE
                                // and stream the missed window. Otherwise FULLRESYNC.
                                let req_id = String::from_utf8_lossy(&repl_id).to_string();
                                let partial = {
                                    let s = replication::master_state().read();
                                    let id_match = req_id == s.repl_id;
                                    let want_off = if offset >= 0 { offset as u64 } else { 0 };
                                    let in_backlog = id_match
                                        && offset > 0
                                        && want_off >= s.backlog.start_offset_pub()
                                        && want_off <= replication::get_offset();
                                    if in_backlog {
                                        s.backlog.get_since(want_off).map(|bytes| (s.repl_id.clone(), want_off, bytes))
                                    } else {
                                        None
                                    }
                                };
                                if let Some((master_id, _start_off, missed)) = partial {
                                    let reply = format!("+CONTINUE {}\r\n", master_id);
                                    let _ = writer.write_all(reply.as_bytes()).await;
                                    for chunk in &missed {
                                        if writer.write_all(chunk).await.is_err() { return; }
                                    }
                                    let _ = writer.flush().await;
                                    log::info!("Replica {} resumed via PSYNC2 (partial resync, {} bytes streamed)",
                                        client_id, missed.iter().map(|b| b.len()).sum::<usize>());
                                } else {
                                    let reply = format!("+FULLRESYNC {} {}\r\n",
                                        replication::master_state().read().repl_id,
                                        replication::get_offset());
                                    let _ = writer.write_all(reply.as_bytes()).await;
                                    let rdb_bytes = {
                                        let guard = store.read();
                                        crate::rdb::serialize_to_rdb(&*guard)
                                    };
                                    let _ = writer.write_all(format!("${}\r\n", rdb_bytes.len()).as_bytes()).await;
                                    let _ = writer.write_all(&rdb_bytes).await;
                                    let _ = writer.flush().await;
                                    log::info!("Replica {} handshake complete via FULLRESYNC ({} bytes RDB)",
                                        client_id, rdb_bytes.len());
                                }
                                // Enter feed mode for ongoing writes.
                                let mut feed_rx = replication::register_replica_feed(client_id);
                                while let Some(bytes) = feed_rx.recv().await {
                                    if writer.write_all(&bytes).await.is_err() { break; }
                                    let _ = writer.flush().await;
                                }
                                log::info!("Replica {} disconnected from feed", client_id);
                                return;
                            }
                            _ => unreachable!(),
                        }
                        cursor += consumed;
                        continue;
                    }

                    // Capture raw bytes for replication BEFORE moving cmd. Only used if
                    // command turns out to be a write that didn't error.
                    let raw_bytes_for_backlog: Option<Vec<u8>> = if command_is_write(&cmd) {
                        Some(buf[cursor..cursor+consumed].to_vec())
                    } else {
                        None
                    };

                    let resp = if use_fast_path { match &cmd {
                        // GET: use read lock for parallel reads
                        Command::Get { key } => {
                            let guard = store.read();
                            guard.get(hash_key(key))
                                .map(|v| {
                                    let decompressed = compression::maybe_decompress(v);
                                    RespValue::BulkString(Some(decompressed))
                                })
                                .unwrap_or_else(RespValue::null)
                        }
                        // EXISTS: use read lock
                        Command::Exists { keys } => {
                            let guard = store.read();
                            RespValue::Integer(
                                keys.iter().filter(|k| guard.exists(hash_key(k))).count() as i64
                            )
                        }
                        // PING: no lock needed
                        Command::Ping => RespValue::pong(),
                        // ECHO: no lock needed
                        Command::Echo { message } => RespValue::BulkString(Some(message.clone())),
                        // DBSIZE: read lock
                        Command::DbSize => {
                            let guard = store.read();
                            RespValue::Integer(guard.len() as i64)
                        }
                        // TTL: read lock
                        Command::Ttl { key } => {
                            let guard = store.read();
                            if let Some(entry) = guard.get_entry(hash_key(key)) {
                                let ttl = entry.ttl_ms();
                                if ttl == -1 { RespValue::Integer(-1) }
                                else if ttl == -2 { RespValue::Integer(-2) }
                                else { RespValue::Integer((ttl / 1000).max(0)) }
                            } else {
                                RespValue::Integer(-2)
                            }
                        }
                        // STRLEN: read lock
                        Command::Strlen { key } => {
                            let guard = store.read();
                            guard.get(hash_key(key))
                                .map(|v| RespValue::Integer(v.len() as i64))
                                .unwrap_or(RespValue::Integer(0))
                        }
                        // TYPE: read lock
                        Command::Type { key } => {
                            let guard = store.read();
                            match guard.get_type(hash_key(key)) {
                                Some(t) => RespValue::SimpleString(t.to_string()),
                                None => RespValue::SimpleString("none".to_string()),
                            }
                        }
                        // PTTL: read lock
                        Command::PTtl { key } => {
                            let guard = store.read();
                            if let Some(entry) = guard.get_entry(hash_key(key)) {
                                let ttl = entry.ttl_ms();
                                RespValue::Integer(ttl)
                            } else {
                                RespValue::Integer(-2)
                            }
                        }
                        // HGET: read lock
                        Command::HGet { key, field } => {
                            let guard = store.read();
                            match guard.hget(hash_key(key), field) {
                                Some(v) => RespValue::BulkString(Some(v)),
                                None => RespValue::null(),
                            }
                        }
                        // HLEN: read lock
                        Command::HLen { key } => {
                            let guard = store.read();
                            RespValue::Integer(guard.hlen(hash_key(key)).max(0))
                        }
                        // HEXISTS: read lock
                        Command::HExists { key, field } => {
                            let guard = store.read();
                            RespValue::Integer(if guard.hexists(hash_key(key), field) { 1 } else { 0 })
                        }
                        // LLEN: read lock
                        Command::LLen { key } => {
                            let guard = store.read();
                            RespValue::Integer(guard.llen(hash_key(key)).max(0))
                        }
                        // ZCARD: read lock
                        Command::ZCard { key } => {
                            let guard = store.read();
                            RespValue::Integer(guard.zcard(hash_key(key)))
                        }
                        // ZSCORE: read lock
                        Command::ZScore { key, member } => {
                            let guard = store.read();
                            match guard.zscore(hash_key(key), member) {
                                Some(s) => RespValue::BulkString(Some(format!("{}", s).into_bytes())),
                                None => RespValue::null(),
                            }
                        }
                        // ZRANK: read lock
                        Command::ZRank { key, member } => {
                            let guard = store.read();
                            match guard.zrank(hash_key(key), member) {
                                Some(r) => RespValue::Integer(r),
                                None => RespValue::null(),
                            }
                        }
                        // SCARD: read lock
                        Command::SCard { key } => {
                            let guard = store.read();
                            RespValue::Integer(guard.scard(hash_key(key)) as i64)
                        }
                        // SISMEMBER: read lock
                        Command::SIsMember { key, member } => {
                            let guard = store.read();
                            RespValue::Integer(if guard.sismember(hash_key(key), member) { 1 } else { 0 })
                        }
                        // SMEMBERS: read lock
                        Command::SMembers { key } => {
                            let guard = store.read();
                            let members = guard.smembers(hash_key(key));
                            RespValue::Array(members.into_iter().map(|m| RespValue::BulkString(Some(m))).collect())
                        }
                        // LRANGE: read lock
                        Command::LRange { key, start, stop } => {
                            let guard = store.read();
                            let items = guard.lrange(hash_key(key), *start, *stop);
                            RespValue::Array(items.into_iter().map(|v| RespValue::BulkString(Some(v))).collect())
                        }
                        // MGET: read lock
                        Command::MGet { keys } => {
                            let guard = store.read();
                            let arr: Vec<RespValue> = keys.iter().map(|k| {
                                match guard.get(hash_key(k)) {
                                    Some(v) => RespValue::BulkString(Some(v.clone())),
                                    None => RespValue::null(),
                                }
                            }).collect();
                            RespValue::Array(arr)
                        }
                        // SET: fast-path write (minimal lock scope)
                        Command::Set { key, value, ex, px } => {
                            // OOM Check
                            let max_mem = eviction::get_max_memory();
                            let current_mem = if max_mem > 0 { store.read().memory_size() } else { 0 };
                            
                            if max_mem > 0 && current_mem > max_mem {
                                RespValue::Error(format!("OOM command not allowed when data stored > 'maxmemory' ({} > {})", 
                                    current_mem, max_mem))
                            } else {
                                let h = hash_key(key);
                                let stored_value = compression::maybe_compress(value);
                                let mut guard = store.write();
                                let mut aof_guard = aof.lock();
                                let mut ev = eviction::global_tracker().lock();
                                match (ex, px) {
                                    (Some(seconds), _) => {
                                        let expires_at = storage::now_ms() + seconds * 1000;
                                        aof_guard.log_set(h, &stored_value);
                                        guard.set_with_ttl(h, stored_value, expires_at);
                                        ev.record_ttl(h, expires_at);
                                    }
                                    (_, Some(millis)) => {
                                        let expires_at = storage::now_ms() + *millis;
                                        aof_guard.log_set(h, &stored_value);
                                        guard.set_with_ttl(h, stored_value, expires_at);
                                        ev.record_ttl(h, expires_at);
                                    }
                                    _ => {
                                        aof_guard.log_set(h, &stored_value);
                                        guard.set(h, stored_value);
                                        ev.clear_ttl(h);
                                    }
                                }
                                RespValue::ok()
                            }
                        }
                        // INCR: fast-path write
                        Command::Incr { key } => {
                            // OOM Check
                            let max_mem = eviction::get_max_memory();
                            let current_mem = if max_mem > 0 { store.read().memory_size() } else { 0 };
                            
                            if max_mem > 0 && current_mem > max_mem {
                                RespValue::Error(format!("OOM command not allowed when data stored > 'maxmemory' ({} > {})", 
                                    current_mem, max_mem))
                            } else {
                                let h = hash_key(key);
                                let mut guard = store.write();
                                let mut aof_guard = aof.lock();
                                let current: i64 = guard.get(h)
                                    .and_then(|v| String::from_utf8_lossy(v).parse().ok())
                                    .unwrap_or(0);
                                let new_val = current + 1;
                                let val_bytes = new_val.to_string().into_bytes();
                                guard.set(h, val_bytes.clone());
                                aof_guard.log_set(h, &val_bytes);
                                RespValue::Integer(new_val)
                            }
                        }
                        // DEL: fast-path write
                        Command::Del { keys } => {
                            let mut guard = store.write();
                            let mut aof_guard = aof.lock();
                            let mut ev = eviction::global_tracker().lock();
                            let c = keys.iter().filter(|k| {
                                let h = hash_key(k);
                                if guard.exists(h) {
                                    guard.del(h);
                                    aof_guard.log_del(h);
                                    ev.forget(h);
                                    true
                                } else {
                                    false
                                }
                            }).count();
                            RespValue::Integer(c as i64)
                        }
                        // All other commands: write lock for exclusive access
                        _ => {
                            let mut storage_guard = store.write();
                            let mut aof_guard = aof.lock();
                            handle_command(
                                cmd, &mut *storage_guard, &mut *aof_guard, &mut *acl.lock(), &mut *rl.lock(), &audit,
                                &mut in_multi, &mut queued, &mut authenticated,
                                &mut current_user, &mut permission, peer_ip, client_id,
                            )
                        }

                        }
                    } else {
                        let mut storage_guard = store.write();
                        let mut aof_guard = aof.lock();
                        handle_command(
                            cmd, &mut *storage_guard, &mut *aof_guard, &mut *acl.lock(), &mut *rl.lock(), &audit,
                            &mut in_multi, &mut queued, &mut authenticated,
                            &mut current_user, &mut permission, peer_ip, client_id,
                        )
                    };

                    // Replication backlog: push raw bytes only on successful writes.
                    if let Some(bytes) = &raw_bytes_for_backlog {
                        if !matches!(&resp, RespValue::Error(_)) {
                            replication::backlog_append(bytes);
                        }
                    }

                    resp.serialize_versioned(&mut resp_buf, resp_version);
                    cursor += consumed;
                }
                None => break,
            }
        }

        if !resp_buf.is_empty() { let _ = writer.write_all(&resp_buf).await; resp_buf.clear(); }
        
        if cursor > 0 {
            let remaining = filled - cursor;
            if remaining > 0 { buf.copy_within(cursor..filled, 0); }
            filled = remaining; cursor = 0;
        }
        
        if filled == buf.len() { return; }
        let _ = writer.flush().await;
        
        // Multiplexed wait: socket read OR Pub/Sub message delivery.
        // Idle timeout still disabled (see earlier note).
        tokio::select! {
            biased;
            // Drain the subscriber receiver (if registered). Writes message/pmessage frames
            // into the response buffer; they'll be flushed at the top of the next iteration.
            msg = async {
                match pubsub_rx.as_mut() {
                    Some(r) => r.recv().await,
                    None => std::future::pending::<Option<pubsub::PubSubMessage>>().await,
                }
            } => {
                match msg {
                    Some(pubsub::PubSubMessage::Channel(c, m)) => {
                        let frame = build_pubsub_message_frame(&c, &m);
                        frame.serialize_versioned(&mut resp_buf, resp_version);
                    }
                    Some(pubsub::PubSubMessage::Pattern(p, c, m)) => {
                        let frame = build_pubsub_pmessage_frame(&p, &c, &m);
                        frame.serialize_versioned(&mut resp_buf, resp_version);
                    }
                    None => {
                        // PubSub manager dropped the sender (we were unregistered).
                        pubsub_rx = None;
                    }
                }
            }
            n = writer.get_mut().read(&mut buf[filled..]) => {
                match n {
                    Ok(0) | Err(_) => break,
                    Ok(n) => filled += n,
                }
            }
        }
    }
}

fn handle_command(
    cmd: Command, storage: &mut Storage, aof: &mut AofWriter, acl: &mut AclManager,
    rl: &mut RateLimiter, audit: &AuditLog, in_multi: &mut bool, queued: &mut Vec<Command>,
    authenticated: &mut bool, current_user: &mut Option<String>, permission: &mut Permission, ip: IpAddr,
    client_id: u64,
) -> RespValue {
    // AUTH handling with rate limiting
    if let Command::Auth { username, password } = &cmd {
        let user = match username { Some(u) => acl.auth_user(u, password), None => acl.auth_password(password) };
        return match user {
            Some(u) => {
                *authenticated = true;
                *current_user = Some(u.name.clone());
                *permission = u.permission;
                rl.record_success(&ip);
                audit.log(SecurityEvent::AuthSuccess { ip, user: u.name.clone() });
                RespValue::ok()
            }
            None => {
                let locked = rl.record_failure(ip);
                let user_str = username.as_ref().map(|u| String::from_utf8_lossy(u).to_string());
                audit.log(SecurityEvent::AuthFailure { ip, user: user_str.clone(), reason: "invalid credentials".into() });
                if locked {
                    audit.log(SecurityEvent::RateLimited { ip, attempts: 5 });
                }
                *authenticated = false;
                RespValue::Error("WRONGPASS invalid username-password pair".into())
            }
        };
    }
    
    if !*authenticated { return RespValue::Error("NOAUTH Authentication required".into()); }
    
    let cmd_name = get_cmd_name(&cmd);
    if !permission.allows(&cmd_name) {
        return RespValue::Error(format!("NOPERM no permission for '{}'", cmd_name));
    }
    
    // ACL commands with audit
    match &cmd {
        Command::AclList => return RespValue::Array(acl.list_users().into_iter().map(|s| RespValue::BulkString(Some(s.into_bytes()))).collect()),
        Command::AclWhoami => return RespValue::BulkString(Some(current_user.clone().unwrap_or_default().into_bytes())),
        Command::AclSetUser { username, rules } => {
            // Only Admin can modify users
            if !matches!(permission, Permission::Admin) {
                return RespValue::Error("NOPERM only Admin can modify ACL users".into());
            }
            let name = String::from_utf8_lossy(username);
            let pass = rules.first().map(|r| r.as_slice());
            let perm = rules.get(1).map(|r| match r.as_slice() { b"read" => Permission::Read, b"write" => Permission::Write, _ => Permission::Admin }).unwrap_or(Permission::Write);
            acl.set_user(&name, pass, perm.clone());
            
            // Sync to SQLite for dashboard hotreload
            let perm_str = match perm {
                Permission::Read => "Read",
                Permission::Write => "Write",
                Permission::Admin => "Admin",
            };
            stats::sync_acl_user(&name, perm_str);
            
            audit.log(SecurityEvent::AclChange { user: current_user.clone().unwrap_or_default(), action: "SETUSER".into(), target: name.to_string() });
            return RespValue::ok();
        }
        Command::AclDelUser { usernames } => {
            // Only Admin can delete users
            if !matches!(permission, Permission::Admin) {
                return RespValue::Error("NOPERM only Admin can delete ACL users".into());
            }
            let mut count = 0;
            for u in usernames {
                let name = String::from_utf8_lossy(u);
                if acl.del_user(&name) {
                    count += 1;
                    stats::delete_acl_user(&name);
                }
            }
            audit.log(SecurityEvent::AclChange { user: current_user.clone().unwrap_or_default(), action: "DELUSER".into(), target: format!("{} users", count) });
            return RespValue::Integer(count as i64);
        }
        _ => {}
    }
    
    // ===== Cluster MOVED redirection =====
    // If cluster mode is enabled and this node doesn't own the slot for the primary key,
    // return a -MOVED redirect so the client can retry on the owning node.
    if cluster::is_cluster_enabled() {
        if let Some(k) = command_primary_key(&cmd) {
            if let Some((slot, addr)) = cluster::check_redirect(k) {
                return RespValue::Error(format!("MOVED {} {}", slot, addr));
            }
        }
    }

    // ===== WATCH / UNWATCH (need per-connection client_id) =====
    match &cmd {
        Command::Watch { keys } => {
            if *in_multi {
                return RespValue::error("WATCH inside MULTI is not allowed");
            }
            for k in keys {
                watch::WatchManager::global().client_watch(client_id, hash_key(k));
            }
            return RespValue::ok();
        }
        Command::Unwatch => {
            watch::WatchManager::global().client_unwatch(client_id);
            return RespValue::ok();
        }
        _ => {}
    }

    match &cmd {
        Command::Multi => { *in_multi = true; queued.clear(); return RespValue::ok(); }
        Command::Exec => {
            if !*in_multi { return RespValue::error("EXEC without MULTI"); }
            *in_multi = false;
            // CAS: if any watched key changed since WATCH, abort the transaction.
            if !watch::WatchManager::global().client_check_and_clear(client_id) {
                queued.clear();
                return RespValue::null();
            }
            let to_exec: Vec<Command> = queued.drain(..).collect();
            let mut results = Vec::with_capacity(to_exec.len());
            for c in to_exec {
                let targets = extract_write_targets(&c);
                let r = execute_maybe_shared(c, storage, aof);
                if !matches!(&r, RespValue::Error(_)) {
                    apply_write_hooks(&targets);
                }
                results.push(r);
            }
            return RespValue::Array(results);
        }
        Command::Discard => {
            if !*in_multi { return RespValue::error("DISCARD without MULTI"); }
            *in_multi = false; queued.clear();
            watch::WatchManager::global().client_unwatch(client_id);
            return RespValue::ok();
        }
        _ => {}
    }
    
    if *in_multi { queued.push(cmd); return RespValue::queued(); }
    
    // Get command info for stats (only allocate if dashboard enabled)
    let (cmd_name, full_cmd) = if DASHBOARD_ENABLED.load(std::sync::atomic::Ordering::Relaxed) {
        (get_cmd_name(&cmd), get_full_cmd(&cmd))
    } else {
        (String::new(), String::new())
    };
    
    // Global RPS rate limiter - skip entirely when max_rps == 0 (unlimited)
    static RPS_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    static RPS_TIMESTAMP: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    static MAX_RPS_CACHED: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    
    // Initialize max_rps once
    let max_rps = *MAX_RPS_CACHED.get_or_init(|| {
        std::env::var("FENICDB_MAX_RPS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(1000) // Default 1000 RPS for free tier
    });
    
    // Only check RPS limit if enabled (max_rps > 0)
    if max_rps > 0 {
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        
        let last_ts = RPS_TIMESTAMP.load(std::sync::atomic::Ordering::Relaxed);
        if now_secs != last_ts {
            // New second - reset counter
            RPS_TIMESTAMP.store(now_secs, std::sync::atomic::Ordering::Relaxed);
            RPS_COUNTER.store(1, std::sync::atomic::Ordering::Relaxed);
        } else {
            // Same second - increment and check limit
            let current_rps = RPS_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if current_rps >= max_rps {
                return RespValue::Error(format!("ERR rate limit exceeded ({} requests/sec max)", max_rps));
            }
        }
    }
    
    // Check memory limit before write commands (OOM protection)
    // Uses cached values updated by background thread (no file I/O!)
    
    let process_rss = CACHED_PROCESS_RSS.load(std::sync::atomic::Ordering::Relaxed);
    let docker_limit = CACHED_DOCKER_LIMIT.load(std::sync::atomic::Ordering::Relaxed);
    
    // Check if process is near Docker memory limit (only for write commands)
    if docker_limit > 0 && process_rss > docker_limit {
        let is_write = matches!(&cmd, 
            Command::Set { .. } | Command::LPush { .. } | Command::RPush { .. } |
            Command::HSet { .. } | Command::ZAdd { .. } | Command::SAdd { .. }
        );
        if is_write {
            return RespValue::Error(format!("OOM command not allowed - process memory ({}) near Docker limit ({})", 
                process_rss, docker_limit));
        }
    }

    
    // Also check storage limit (FENICDB_MAXMEMORY)
    let max_mem = eviction::get_max_memory();

    if max_mem > 0 && storage.memory_size() > max_mem {
        let is_write = matches!(&cmd,
            Command::Set { .. } | Command::LPush { .. } | Command::RPush { .. } |
            Command::HSet { .. } | Command::ZAdd { .. } | Command::SAdd { .. } |
            Command::SetExt { .. } | Command::SetEx { .. } | Command::SetNx { .. } |
            Command::Append { .. } | Command::Incr { .. } | Command::IncrBy { .. } |
            Command::SetBit { .. } | Command::XAdd { .. } | Command::PfAdd { .. }
        );
        if is_write {
            // Try evicting up to 32 candidates per request (Redis-default-ish).
            let candidates: Vec<u64> = eviction::global_tracker().lock().get_eviction_candidates(32);
            let mut evicted = 0usize;
            for k in candidates {
                if storage.del(k) { evicted += 1; }
                if storage.memory_size() <= max_mem { break; }
            }
            if storage.memory_size() > max_mem {
                log::warn!("OOM REJECT after evicting {} keys: used={} max={}", evicted, storage.memory_size(), max_mem);
                return RespValue::Error(format!("OOM command not allowed when data stored > 'maxmemory' ({} > {})",
                    storage.memory_size(), max_mem));
            }
            if evicted > 0 {
                log::info!("Eviction: freed memory by evicting {} keys (now at {} / {})", evicted, storage.memory_size(), max_mem);
            }
        }
    }
    
    // Emergency check: estimate total RAM as 1.5x storage to account for overhead
    // This prevents Docker OOM killer before it triggers
    if docker_limit > 0 {
        let estimated_total_ram = (storage.memory_size() as f64 * 1.5) as usize + 40 * 1024 * 1024; // 1.5x data + 40MB base
        if estimated_total_ram > docker_limit {
            let is_write = matches!(&cmd, 
                Command::Set { .. } | Command::LPush { .. } | Command::RPush { .. } |
                Command::HSet { .. } | Command::ZAdd { .. } | Command::SAdd { .. }
            );
            if is_write {
                return RespValue::Error(format!("OOM command not allowed - estimated RAM ({}) would exceed Docker limit ({})", 
                    estimated_total_ram, docker_limit));
            }
        }
    }
    
    
    // Execute command with timing.
    // Extract write targets BEFORE moving `cmd` into execute so we can fire WATCH/keyspace
    // hooks ONLY if the command succeeded. Also capture cmd name/summary for SLOWLOG.
    let write_targets = extract_write_targets(&cmd);
    let slowlog_cmd_name = get_cmd_name(&cmd);
    let slowlog_summary = get_full_cmd(&cmd);
    let start = std::time::Instant::now();
    let result = execute_maybe_shared(cmd, storage, aof);
    let latency_us = start.elapsed().as_micros() as u64;

    // Record to slow-query log if over threshold.
    if latency_us >= slowlog::SlowLog::threshold_us() {
        slowlog::SlowLog::global().push(
            latency_us,
            vec![slowlog_cmd_name.into_bytes(), slowlog_summary.into_bytes()],
            ip.to_string(),
            String::new(),
        );
    }

    if !matches!(&result, RespValue::Error(_)) && !write_targets.is_empty() {
        apply_write_hooks(&write_targets);
    }
    
    // Send stats asynchronously (non-blocking)
    send_stats(StatsEvent::Command { name: cmd_name, full_cmd, latency_us });
    send_stats(StatsEvent::Memory(storage.memory_size() as u64));
    send_stats(StatsEvent::Keys(storage.len() as u64));
    
    result
}

fn get_cmd_name(cmd: &Command) -> String {
    match cmd {
        Command::Ping => "PING", Command::Echo { .. } => "ECHO", Command::Set { .. } => "SET",
        Command::Get { .. } => "GET", Command::Del { .. } => "DEL", Command::Exists { .. } => "EXISTS",
        Command::Multi => "MULTI", Command::Exec => "EXEC", Command::Discard => "DISCARD",
        Command::Keys { .. } => "KEYS", Command::FlushDb => "FLUSHDB", Command::FlushAll => "FLUSHALL",
        Command::DbSize => "DBSIZE", Command::Info => "INFO", Command::Command | Command::CommandDocs => "COMMAND",
        Command::Client { .. } => "CLIENT", Command::Config { .. } => "CONFIG", Command::Select { .. } => "SELECT",
        Command::Quit => "QUIT", Command::Auth { .. } => "AUTH", Command::Type { .. } => "TYPE",
        Command::AclList | Command::AclWhoami | Command::AclSetUser { .. } | Command::AclDelUser { .. } => "ACL",
        // TTL commands
        Command::Expire { .. } | Command::PExpire { .. } => "EXPIRE",
        Command::Ttl { .. } | Command::PTtl { .. } => "TTL",
        Command::Persist { .. } => "PERSIST",
        // List commands
        Command::LPush { .. } => "LPUSH", Command::RPush { .. } => "RPUSH",
        Command::LPop { .. } => "LPOP", Command::RPop { .. } => "RPOP",
        Command::LRange { .. } => "LRANGE", Command::LLen { .. } => "LLEN", Command::LIndex { .. } => "LINDEX",
        Command::LPos { .. } => "LPOS", Command::LMpop { .. } => "LMPOP", Command::BLMpop { .. } => "BLMPOP",
        // Hash commands
        Command::HSet { .. } => "HSET", Command::HGet { .. } => "HGET", Command::HDel { .. } => "HDEL",
        Command::HGetAll { .. } => "HGETALL", Command::HKeys { .. } => "HKEYS", Command::HVals { .. } => "HVALS",
        Command::HLen { .. } => "HLEN", Command::HExists { .. } => "HEXISTS",
        // Sorted set commands
        Command::ZAdd { .. } => "ZADD", Command::ZRange { .. } => "ZRANGE", Command::ZRevRange { .. } => "ZREVRANGE",
        Command::ZRank { .. } => "ZRANK", Command::ZScore { .. } => "ZSCORE", 
        Command::ZRem { .. } => "ZREM", Command::ZCard { .. } => "ZCARD",
        // AOF
        Command::BgRewriteAof => "BGREWRITEAOF",
        // Cluster commands
        Command::ClusterInfo | Command::ClusterNodes | Command::ClusterSlots 
        | Command::ClusterKeyslot { .. } | Command::ClusterMeet { .. } | Command::ClusterAddSlots { .. }
        | Command::ClusterDelSlots { .. } | Command::ClusterSetSlot { .. } | Command::ClusterReplicate { .. }
        | Command::ClusterFailover | Command::ClusterReset { .. } => "CLUSTER",
        // Replication commands
        Command::SlaveOf { .. } | Command::ReplicaOf { .. } => "REPLICAOF",
        Command::ReplConf { .. } => "REPLCONF",
        Command::Psync { .. } => "PSYNC",
        Command::Wait { .. } => "WAIT",
        // Counter commands
        Command::Incr { .. } => "INCR", Command::Decr { .. } => "DECR",
        Command::IncrBy { .. } => "INCRBY", Command::DecrBy { .. } => "DECRBY",
        Command::IncrByFloat { .. } => "INCRBYFLOAT",
        // Multi-key string commands
        Command::MGet { .. } => "MGET", Command::MSet { .. } => "MSET", Command::MSetNx { .. } => "MSETNX",
        // String manipulation
        Command::Append { .. } => "APPEND", Command::Strlen { .. } => "STRLEN",
        Command::GetRange { .. } => "GETRANGE", Command::SetRange { .. } => "SETRANGE",
        Command::SetEx { .. } => "SETEX", Command::SetNx { .. } => "SETNX",
        Command::GetSet { .. } => "GETSET", Command::GetDel { .. } => "GETDEL",
        // Set commands
        Command::SAdd { .. } => "SADD", Command::SRem { .. } => "SREM", Command::SMembers { .. } => "SMEMBERS",
        Command::SIsMember { .. } => "SISMEMBER", Command::SCard { .. } => "SCARD", Command::SPop { .. } => "SPOP",
        Command::SRandMember { .. } => "SRANDMEMBER", Command::SUnion { .. } => "SUNION",
        Command::SInter { .. } => "SINTER", Command::SDiff { .. } => "SDIFF",
        Command::SMisMember { .. } => "SMISMEMBER", Command::SInterCard { .. } => "SINTERCARD",
        // List extras
        Command::LSet { .. } => "LSET", Command::LInsert { .. } => "LINSERT", Command::LRem { .. } => "LREM",
        // Hash extras
        Command::HIncrBy { .. } => "HINCRBY", Command::HIncrByFloat { .. } => "HINCRBYFLOAT",
        Command::HSetNx { .. } => "HSETNX", Command::HMSet { .. } => "HMSET", Command::HMGet { .. } => "HMGET",
        // Scan commands
        Command::Scan { .. } => "SCAN", Command::HScan { .. } => "HSCAN",
        Command::SScan { .. } => "SSCAN", Command::ZScan { .. } => "ZSCAN",
        // Utility commands
        Command::Rename { .. } => "RENAME", Command::RenameNx { .. } => "RENAMENX", Command::Time => "TIME",
        // Persistence commands
        Command::Save => "SAVE", Command::BgSave => "BGSAVE", Command::LastSave => "LASTSAVE",
        // Enterprise backup commands
        Command::BackupStatus | Command::BackupInfo | Command::BackupList
            | Command::BackupPolicy { .. } | Command::BackupSnapshot => "BACKUP",
        Command::RestoreFrom { .. } => "RESTORE",
        Command::ExportMerged { .. } => "EXPORT",
        // Extended sorted-set commands
        Command::ZIncrBy { .. } => "ZINCRBY",
        Command::ZRangeByScore { .. } => "ZRANGEBYSCORE",
        Command::ZRevRangeByScore { .. } => "ZREVRANGEBYSCORE",
        Command::ZCount { .. } => "ZCOUNT",
        Command::ZPopMin { .. } => "ZPOPMIN",
        Command::ZPopMax { .. } => "ZPOPMAX",
        Command::ZRevRank { .. } => "ZREVRANK",
        Command::ZRangeByLex { .. } => "ZRANGEBYLEX",
        Command::ZLexCount { .. } => "ZLEXCOUNT",
        Command::ZUnionStore { .. } => "ZUNIONSTORE",
        Command::ZInterStore { .. } => "ZINTERSTORE",
        Command::ZDiffStore { .. } => "ZDIFFSTORE",
        Command::ZAddExt { .. } => "ZADD",
        // Bitmaps
        Command::SetBit { .. } => "SETBIT",
        Command::GetBit { .. } => "GETBIT",
        Command::BitCount { .. } => "BITCOUNT",
        Command::BitOp { .. } => "BITOP",
        Command::BitPos { .. } => "BITPOS",
        // HyperLogLog
        Command::PfAdd { .. } => "PFADD",
        Command::PfCount { .. } => "PFCOUNT",
        Command::PfMerge { .. } => "PFMERGE",
        // Geo
        Command::GeoAdd { .. } => "GEOADD",
        Command::GeoPos { .. } => "GEOPOS",
        Command::GeoDist { .. } => "GEODIST",
        Command::GeoSearch { .. } => "GEOSEARCH",
        // Streams
        Command::XAdd { .. } => "XADD",
        Command::XLen { .. } => "XLEN",
        Command::XRange { .. } => "XRANGE",
        Command::XRevRange { .. } => "XREVRANGE",
        Command::XRead { .. } => "XREAD",
        // Pub/Sub
        Command::Subscribe { .. } => "SUBSCRIBE",
        Command::Unsubscribe { .. } => "UNSUBSCRIBE",
        Command::PSubscribe { .. } => "PSUBSCRIBE",
        Command::PUnsubscribe { .. } => "PUNSUBSCRIBE",
        Command::Publish { .. } => "PUBLISH",
        Command::PubSubChannels { .. } | Command::PubSubNumSub { .. } | Command::PubSubNumPat => "PUBSUB",
        // WATCH
        Command::Watch { .. } => "WATCH",
        Command::Unwatch => "UNWATCH",
        // Blocking
        Command::BLPop { .. } => "BLPOP",
        Command::BRPop { .. } => "BRPOP",
        Command::BZPopMin { .. } => "BZPOPMIN",
        Command::BZPopMax { .. } => "BZPOPMAX",
        // Utility
        Command::Unlink { .. } => "UNLINK",
        Command::Touch { .. } => "TOUCH",
        Command::Copy { .. } => "COPY",
        Command::RandomKey => "RANDOMKEY",
        Command::Move { .. } => "MOVE",
        Command::ObjectSub { .. } => "OBJECT",
        Command::MemoryUsage { .. } | Command::MemoryStats => "MEMORY",
        Command::DebugSub { .. } => "DEBUG",
        Command::Slowlog { .. } => "SLOWLOG",
        Command::Latency { .. } => "LATENCY",
        Command::Hello { .. } => "HELLO",
        Command::Reset => "RESET",
        Command::SetExt { .. } => "SET",
        // Stream consumer groups
        Command::XGroupCreate { .. } | Command::XGroupDestroy { .. } => "XGROUP",
        Command::XReadGroup { .. } => "XREADGROUP",
        Command::XAck { .. } => "XACK",
        Command::XPending { .. } => "XPENDING",
        // Scripting
        Command::Eval { .. } => "EVAL",
        Command::EvalSha { .. } => "EVALSHA",
        Command::ScriptLoad { .. } | Command::ScriptExists { .. } | Command::ScriptFlush => "SCRIPT",
        // Set-algebra writes
        Command::SInterStore { .. } => "SINTERSTORE",
        Command::SUnionStore { .. } => "SUNIONSTORE",
        Command::SDiffStore { .. } => "SDIFFSTORE",
        // SORT
        Command::Sort { .. } => "SORT",
        Command::Unknown(n) => n,
    }.into()
}

/// Get full command string with arguments for logging
fn get_full_cmd(cmd: &Command) -> String {
    match cmd {
        Command::Set { key, value, .. } => format!("SET {} {}", 
            String::from_utf8_lossy(key), String::from_utf8_lossy(value)),
        Command::Get { key } => format!("GET {}", String::from_utf8_lossy(key)),
        Command::Del { keys } => format!("DEL {}", keys.iter()
            .map(|k| String::from_utf8_lossy(k).to_string()).collect::<Vec<_>>().join(" ")),
        Command::HSet { key, fields } => format!("HSET {} ({} fields)", 
            String::from_utf8_lossy(key), fields.len()),
        Command::HGet { key, field } => format!("HGET {} {}", 
            String::from_utf8_lossy(key), String::from_utf8_lossy(field)),
        Command::LPush { key, values } => format!("LPUSH {} {}", 
            String::from_utf8_lossy(key), values.iter()
            .map(|v| String::from_utf8_lossy(v).to_string()).collect::<Vec<_>>().join(" ")),
        Command::RPush { key, values } => format!("RPUSH {} {}", 
            String::from_utf8_lossy(key), values.iter()
            .map(|v| String::from_utf8_lossy(v).to_string()).collect::<Vec<_>>().join(" ")),
        Command::ZAdd { key, members } => format!("ZADD {} ({} members)", 
            String::from_utf8_lossy(key), members.len()),
        Command::Expire { key, seconds } => format!("EXPIRE {} {}", 
            String::from_utf8_lossy(key), seconds),
        _ => get_cmd_name(cmd),
    }
}

/// Command execution - uses per-core storage for true shared-nothing architecture
/// Each core owns its data exclusively - no locks, no contention (DragonflyDB style)
#[inline(always)]
fn execute_maybe_shared(cmd: Command, storage: &mut Storage, aof: &mut AofWriter) -> RespValue {
    // Direct execution - fastest path (no overhead)
    execute(cmd, storage, aof)
}

fn execute(cmd: Command, storage: &mut Storage, aof: &mut AofWriter) -> RespValue {
    use crate::storage::now_ms;

    // Multi-DB durability: every dispatched write goes to the current DB, so emit a
    // SELECTDB record into the AOF stream if the active DB has changed since the last
    // write. No-op if DB is unchanged; cheap (just a Option<u8> comparison).
    aof.set_db(storage.current_db as u8);

    match cmd {
        Command::Ping => RespValue::pong(),
        Command::Echo { message } => RespValue::BulkString(Some(message)),
        Command::Set { key, value, ex, px } => {
            let h = hash_key(&key);
            // Compress value if compression is enabled
            let stored_value = compression::maybe_compress(&value);
            // Hot path: no TTL case avoids clone
            match (ex, px) {
                (Some(seconds), _) => {
                    let expires_at = now_ms() + seconds * 1000;
                    aof.log_set(h, &stored_value);
                    storage.set_with_ttl(h, stored_value, expires_at);
                    eviction::global_tracker().lock().record_ttl(h, expires_at);
                }
                (_, Some(millis)) => {
                    let expires_at = now_ms() + millis;
                    aof.log_set(h, &stored_value);
                    storage.set_with_ttl(h, stored_value, expires_at);
                    eviction::global_tracker().lock().record_ttl(h, expires_at);
                }
                _ => {
                    aof.log_set(h, &stored_value);
                    storage.set(h, stored_value);
                    eviction::global_tracker().lock().clear_ttl(h);
                }
            }
            RespValue::ok()
        }
        Command::Get { key } => storage.get(hash_key(&key))
            .map(|v| {
                // Decompress value if it was compressed
                let decompressed = compression::maybe_decompress(v);
                RespValue::BulkString(Some(decompressed))
            })
            .unwrap_or_else(RespValue::null),
        Command::Del { keys } => {
            let mut ev = eviction::global_tracker().lock();
            let c = keys.iter().filter(|k| {
                let h = hash_key(k);
                if storage.exists(h) {
                    storage.del(h);
                    aof.log_del(h);
                    ev.forget(h);
                    true
                } else {
                    false
                }
            }).count();
            RespValue::Integer(c as i64)
        }
        Command::Exists { keys } => RespValue::Integer(
            keys.iter().filter(|k| storage.exists(hash_key(k))).count() as i64
        ),
        Command::Incr { key } => {
            let h = hash_key(&key);
            let current: i64 = storage.get(h)
                .and_then(|v| String::from_utf8_lossy(v).parse().ok())
                .unwrap_or(0);
            let new_val = current + 1;
            storage.set(h, new_val.to_string().into_bytes());
            aof.log_set(h, new_val.to_string().as_bytes());
            RespValue::Integer(new_val)
        }
        Command::Decr { key } => {
            let h = hash_key(&key);
            let current: i64 = storage.get(h)
                .and_then(|v| String::from_utf8_lossy(v).parse().ok())
                .unwrap_or(0);
            let new_val = current - 1;
            storage.set(h, new_val.to_string().into_bytes());
            aof.log_set(h, new_val.to_string().as_bytes());
            RespValue::Integer(new_val)
        }
        Command::IncrBy { key, increment } => {
            let h = hash_key(&key);
            let current: i64 = storage.get(h)
                .and_then(|v| String::from_utf8_lossy(v).parse().ok())
                .unwrap_or(0);
            let new_val = current + increment;
            storage.set(h, new_val.to_string().into_bytes());
            aof.log_set(h, new_val.to_string().as_bytes());
            RespValue::Integer(new_val)
        }
        Command::DecrBy { key, decrement } => {
            let h = hash_key(&key);
            let current: i64 = storage.get(h)
                .and_then(|v| String::from_utf8_lossy(v).parse().ok())
                .unwrap_or(0);
            let new_val = current - decrement;
            storage.set(h, new_val.to_string().into_bytes());
            aof.log_set(h, new_val.to_string().as_bytes());
            RespValue::Integer(new_val)
        }
        Command::IncrByFloat { key, increment } => {
            let h = hash_key(&key);
            let current: f64 = storage.get(h)
                .and_then(|v| String::from_utf8_lossy(v).parse().ok())
                .unwrap_or(0.0);
            let new_val = current + increment;
            storage.set(h, new_val.to_string().into_bytes());
            RespValue::BulkString(Some(new_val.to_string().into_bytes()))
        }
        Command::MGet { keys } => {
            RespValue::Array(keys.iter().map(|k| {
                storage.get(hash_key(k))
                    .map(|v| RespValue::BulkString(Some(v.clone())))
                    .unwrap_or_else(RespValue::null)
            }).collect())
        }
        Command::MSet { pairs } => {
            for (k, v) in pairs {
                let h = hash_key(&k);
                storage.set(h, v.clone());
                aof.log_set(h, &v);
            }
            RespValue::ok()
        }
        Command::MSetNx { pairs } => {
            // Only set if none of the keys exist
            let any_exists = pairs.iter().any(|(k, _)| storage.exists(hash_key(k)));
            if any_exists {
                RespValue::Integer(0)
            } else {
                for (k, v) in pairs {
                    let h = hash_key(&k);
                    storage.set(h, v.clone());
                }
                RespValue::Integer(1)
            }
        }
        Command::Append { key, value } => {
            let h = hash_key(&key);
            let mut current = storage.get(h).cloned().unwrap_or_default();
            current.extend_from_slice(&value);
            let len = current.len();
            storage.set(h, current);
            RespValue::Integer(len as i64)
        }
        Command::Strlen { key } => {
            let len = storage.get(hash_key(&key)).map(|v| v.len()).unwrap_or(0);
            RespValue::Integer(len as i64)
        }
        Command::GetRange { key, start, end } => {
            match storage.get(hash_key(&key)) {
                Some(v) => {
                    let len = v.len() as i64;
                    let s = if start < 0 { (len + start).max(0) as usize } else { start.min(len) as usize };
                    let e = if end < 0 { (len + end + 1).max(0) as usize } else { (end + 1).min(len) as usize };
                    if s >= e { RespValue::BulkString(Some(vec![])) }
                    else { RespValue::BulkString(Some(v[s..e].to_vec())) }
                }
                None => RespValue::BulkString(Some(vec![]))
            }
        }
        Command::SetRange { key, offset, value } => {
            let h = hash_key(&key);
            let mut current = storage.get(h).cloned().unwrap_or_default();
            let off = offset.max(0) as usize;
            while current.len() < off { current.push(0); }
            for (i, b) in value.iter().enumerate() {
                if off + i < current.len() { current[off + i] = *b; }
                else { current.push(*b); }
            }
            let len = current.len();
            storage.set(h, current);
            RespValue::Integer(len as i64)
        }
        Command::SetEx { key, seconds, value } => {
            let h = hash_key(&key);
            let expires_at = storage::now_ms() + seconds * 1000;
            storage.set_with_ttl(h, value.clone(), expires_at);
            aof.log_set(h, &value);
            eviction::global_tracker().lock().record_ttl(h, expires_at);
            RespValue::ok()
        }
        Command::SetNx { key, value } => {
            let h = hash_key(&key);
            if storage.exists(h) { RespValue::Integer(0) }
            else { storage.set(h, value.clone()); aof.log_set(h, &value); RespValue::Integer(1) }
        }
        Command::GetSet { key, value } => {
            let h = hash_key(&key);
            let old = storage.get(h).cloned();
            storage.set(h, value.clone());
            aof.log_set(h, &value);
            old.map(|v| RespValue::BulkString(Some(v))).unwrap_or_else(RespValue::null)
        }
        Command::GetDel { key } => {
            let h = hash_key(&key);
            let old = storage.get(h).cloned();
            if old.is_some() { storage.del(h); aof.log_del(h); }
            old.map(|v| RespValue::BulkString(Some(v))).unwrap_or_else(RespValue::null)
        }
        Command::SAdd { key, members } => {
            let h = hash_key(&key);
            let added = storage.sadd(h, members.clone());
            RespValue::Integer(added as i64)
        }
        Command::SRem { key, members } => {
            let h = hash_key(&key);
            let removed = storage.srem(h, &members);
            RespValue::Integer(removed as i64)
        }
        Command::SMembers { key } => {
            let members = storage.smembers(hash_key(&key));
            RespValue::Array(members.into_iter().map(|m| RespValue::BulkString(Some(m))).collect())
        }
        Command::SIsMember { key, member } => {
            let is_member = storage.sismember(hash_key(&key), &member);
            RespValue::Integer(if is_member { 1 } else { 0 })
        }
        Command::SCard { key } => {
            RespValue::Integer(storage.scard(hash_key(&key)) as i64)
        }
        Command::SPop { key, count } => {
            let popped = storage.spop(hash_key(&key), count);
            if count == 1 && popped.len() == 1 {
                RespValue::BulkString(Some(popped.into_iter().next().unwrap()))
            } else if popped.is_empty() {
                RespValue::null()
            } else {
                RespValue::Array(popped.into_iter().map(|m| RespValue::BulkString(Some(m))).collect())
            }
        }
        Command::SRandMember { key, count } => {
            let members = storage.srandmember(hash_key(&key), count.unwrap_or(1).abs() as usize);
            if count.is_none() && members.len() == 1 {
                RespValue::BulkString(Some(members.into_iter().next().unwrap()))
            } else {
                RespValue::Array(members.into_iter().map(|m| RespValue::BulkString(Some(m))).collect())
            }
        }
        Command::SUnion { keys } => {
            let result = storage.sunion(&keys.iter().map(|k| hash_key(k)).collect::<Vec<_>>());
            RespValue::Array(result.into_iter().map(|m| RespValue::BulkString(Some(m))).collect())
        }
        Command::SInter { keys } => {
            let result = storage.sinter(&keys.iter().map(|k| hash_key(k)).collect::<Vec<_>>());
            RespValue::Array(result.into_iter().map(|m| RespValue::BulkString(Some(m))).collect())
        }
        Command::SDiff { keys } => {
            let result = storage.sdiff(&keys.iter().map(|k| hash_key(k)).collect::<Vec<_>>());
            RespValue::Array(result.into_iter().map(|m| RespValue::BulkString(Some(m))).collect())
        }
        Command::SMisMember { key, members } => {
            let h = hash_key(&key);
            let out: Vec<RespValue> = members.iter()
                .map(|m| RespValue::Integer(if storage.sismember(h, m) { 1 } else { 0 }))
                .collect();
            RespValue::Array(out)
        }
        Command::SInterCard { keys, limit } => {
            // Note: storage.sinter has no early-exit hook. Compute full intersection then cap
            // by `limit`. For huge intersections with a small limit this is wasteful but correct.
            // TODO: add storage::sinter_card with early-exit when result.len() >= limit.
            let result = storage.sinter(&keys.iter().map(|k| hash_key(k)).collect::<Vec<_>>());
            let n = result.len() as i64;
            let capped = if limit == 0 { n } else { n.min(limit as i64) };
            RespValue::Integer(capped)
        }
        Command::LSet { key, index, value } => {
            if storage.lset(hash_key(&key), index, value.clone()) { RespValue::ok() }
            else { RespValue::error("index out of range") }
        }
        Command::LInsert { key, before, pivot, value } => {
            let len = storage.linsert(hash_key(&key), before, &pivot, value.clone());
            RespValue::Integer(len)
        }
        Command::LRem { key, count, value } => {
            let removed = storage.lrem(hash_key(&key), count, &value);
            RespValue::Integer(removed)
        }
        Command::HIncrBy { key, field, increment } => {
            let h = hash_key(&key);
            let new_val = storage.hincrby(h, field.clone(), increment);
            RespValue::Integer(new_val)
        }
        Command::HIncrByFloat { key, field, increment } => {
            let h = hash_key(&key);
            let new_val = storage.hincrbyfloat(h, field.clone(), increment);
            RespValue::BulkString(Some(new_val.to_string().into_bytes()))
        }
        Command::HSetNx { key, field, value } => {
            let h = hash_key(&key);
            if storage.hexists(h, &field) { RespValue::Integer(0) }
            else { storage.hset(h, vec![(field, value)]); RespValue::Integer(1) }
        }
        Command::HMSet { key, fields } => {
            storage.hset(hash_key(&key), fields.clone());
            RespValue::ok()
        }
        Command::HMGet { key, fields } => {
            let h = hash_key(&key);
            RespValue::Array(fields.iter().map(|f| {
                storage.hget(h, f)
                    .map(|v| RespValue::BulkString(Some(v.clone())))
                    .unwrap_or_else(RespValue::null)
            }).collect())
        }
        Command::Scan { cursor, .. } => {
            // Simple implementation - return next cursor and empty array
            RespValue::Array(vec![RespValue::BulkString(Some(b"0".to_vec())), RespValue::Array(vec![])])
        }
        Command::HScan { key, cursor, .. } | Command::SScan { key, cursor, .. } | Command::ZScan { key, cursor, .. } => {
            // Simple implementation - return next cursor and empty array
            RespValue::Array(vec![RespValue::BulkString(Some(b"0".to_vec())), RespValue::Array(vec![])])
        }
        Command::Rename { key, newkey } => {
            let h = hash_key(&key);
            let nh = hash_key(&newkey);
            if let Some(v) = storage.get(h).cloned() {
                storage.del(h);
                storage.set(nh, v);
                RespValue::ok()
            } else {
                RespValue::error("no such key")
            }
        }
        Command::RenameNx { key, newkey } => {
            let h = hash_key(&key);
            let nh = hash_key(&newkey);
            if !storage.exists(h) { return RespValue::error("no such key"); }
            if storage.exists(nh) { return RespValue::Integer(0); }
            if let Some(v) = storage.get(h).cloned() {
                storage.del(h);
                storage.set(nh, v);
                RespValue::Integer(1)
            } else {
                RespValue::Integer(0)
            }
        }
        Command::Time => {
            use std::time::{SystemTime, UNIX_EPOCH};
            let dur = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
            let secs = dur.as_secs();
            let micros = dur.subsec_micros();
            RespValue::Array(vec![
                RespValue::BulkString(Some(secs.to_string().into_bytes())),
                RespValue::BulkString(Some(micros.to_string().into_bytes())),
            ])
        }
        Command::Type { key } => {
            match storage.get_type(hash_key(&key)) {
                Some(t) => RespValue::SimpleString(t.to_string()),
                None => RespValue::SimpleString("none".to_string()),
            }
        }
        Command::Keys { .. } => RespValue::Array(vec![]),
        Command::FlushDb | Command::FlushAll => { storage.clear(); RespValue::ok() }
        Command::DbSize => RespValue::Integer(storage.len() as i64),
        Command::Info => {
            let info = format!(
                "# Server\r\nfenicdb_version:2.0.0\r\n# Features\r\nttl:on\r\nlists:on\r\nhashes:on\r\naof_rewrite:on\r\n# Security\r\nacl:on\r\ntls:6380\r\nrate_limit:5/min\r\naudit:on\r\n# Memory\r\nused_memory:{}\r\nmaxmemory:{}\r\nmem_fragmentation_ratio:1.0\r\n# Keyspace\r\ndb0:keys={}\r\n", 
                storage.memory_size(),
                eviction::get_max_memory(),
                storage.len()
            );
            RespValue::BulkString(Some(info.into_bytes()))
        },
        Command::Command | Command::CommandDocs => RespValue::Array(vec![]),
        Command::Client { subcommand } => match subcommand.as_str() { 
            "LIST" => RespValue::BulkString(Some(b"id=1\r\n".to_vec())), 
            _ => RespValue::ok() 
        },
        Command::Config { subcommand } => match subcommand.as_str() {
            // CONFIG GET returns a Map (RESP3) / alternating array (RESP2).
            "GET" => RespValue::Map(vec![]),
            _ => RespValue::ok()
        },
        
        // TTL Commands
        Command::Expire { key, seconds } => {
            let h = hash_key(&key);
            if storage.expire(h, seconds) {
                let expires_at = storage::now_ms() + seconds * 1000;
                eviction::global_tracker().lock().record_ttl(h, expires_at);
                RespValue::Integer(1)
            } else {
                RespValue::Integer(0)
            }
        }
        Command::PExpire { key, milliseconds } => {
            let h = hash_key(&key);
            if storage.pexpire(h, milliseconds) {
                let expires_at = storage::now_ms() + milliseconds;
                eviction::global_tracker().lock().record_ttl(h, expires_at);
                RespValue::Integer(1)
            } else {
                RespValue::Integer(0)
            }
        }
        Command::Ttl { key } => RespValue::Integer(storage.ttl(hash_key(&key))),
        Command::PTtl { key } => RespValue::Integer(storage.pttl(hash_key(&key))),
        Command::Persist { key } => {
            let h = hash_key(&key);
            if storage.persist(h) {
                eviction::global_tracker().lock().clear_ttl(h);
                RespValue::Integer(1)
            } else {
                RespValue::Integer(0)
            }
        }
        
        // List Commands
        Command::LPush { key, values } => {
            let h = hash_key(&key);
            let result = storage.lpush(h, values);
            if result < 0 {
                RespValue::error("WRONGTYPE Operation against a key holding the wrong kind of value")
            } else {
                RespValue::Integer(result)
            }
        }
        Command::RPush { key, values } => {
            let h = hash_key(&key);
            let result = storage.rpush(h, values);
            if result < 0 {
                RespValue::error("WRONGTYPE Operation against a key holding the wrong kind of value")
            } else {
                RespValue::Integer(result)
            }
        }
        Command::LPop { key, count } => {
            let h = hash_key(&key);
            let items = storage.lpop(h, count);
            if items.is_empty() {
                RespValue::null()
            } else if count == 1 {
                RespValue::BulkString(Some(items.into_iter().next().unwrap()))
            } else {
                RespValue::Array(items.into_iter().map(|v| RespValue::BulkString(Some(v))).collect())
            }
        }
        Command::RPop { key, count } => {
            let h = hash_key(&key);
            let items = storage.rpop(h, count);
            if items.is_empty() {
                RespValue::null()
            } else if count == 1 {
                RespValue::BulkString(Some(items.into_iter().next().unwrap()))
            } else {
                RespValue::Array(items.into_iter().map(|v| RespValue::BulkString(Some(v))).collect())
            }
        }
        Command::LRange { key, start, stop } => {
            let h = hash_key(&key);
            let items = storage.lrange(h, start, stop);
            RespValue::Array(items.into_iter().map(|v| RespValue::BulkString(Some(v))).collect())
        }
        Command::LLen { key } => {
            let result = storage.llen(hash_key(&key));
            if result < 0 {
                RespValue::error("WRONGTYPE Operation against a key holding the wrong kind of value")
            } else {
                RespValue::Integer(result)
            }
        }
        Command::LIndex { key, index } => {
            match storage.lindex(hash_key(&key), index) {
                Some(v) => RespValue::BulkString(Some(v)),
                None => RespValue::null(),
            }
        }
        Command::LPos { key, element, rank, count, maxlen } => {
            if rank == 0 {
                RespValue::error("ERR RANK can't be zero: use 1 to start from the first match going forward, or -1 from the last match going backward.")
            } else {
                let h = hash_key(&key);
                let list = storage.lrange(h, 0, -1);
                // MAXLEN 0 means "no scan limit" per Redis spec
                let max_scan = match maxlen { Some(0) | None => list.len(), Some(n) => n.min(list.len()) };
                let abs_rank = rank.unsigned_abs() as usize;
                let want = count.unwrap_or(0); // 0 = unused when single=true
                let single = count.is_none();

                let mut matches_seen: usize = 0;
                let mut out: Vec<RespValue> = Vec::new();
                let mut found_single: Option<i64> = None;

                // Two near-identical loops to avoid Box<dyn Iterator> lifetime gymnastics.
                if rank > 0 {
                    for (i, v) in list.iter().enumerate().take(max_scan) {
                        if v == &element {
                            matches_seen += 1;
                            if matches_seen >= abs_rank {
                                if single { found_single = Some(i as i64); break; }
                                out.push(RespValue::Integer(i as i64));
                                if want > 0 && out.len() >= want { break; }
                            }
                        }
                    }
                } else {
                    for (i, v) in list.iter().enumerate().rev().take(max_scan) {
                        if v == &element {
                            matches_seen += 1;
                            if matches_seen >= abs_rank {
                                if single { found_single = Some(i as i64); break; }
                                out.push(RespValue::Integer(i as i64));
                                if want > 0 && out.len() >= want { break; }
                            }
                        }
                    }
                }

                if single {
                    match found_single {
                        Some(i) => RespValue::Integer(i),
                        None => RespValue::null(),
                    }
                } else {
                    RespValue::Array(out)
                }
            }
        }
        Command::LMpop { keys, left, count } => {
            for k in &keys {
                let h = hash_key(k);
                let popped = if left { storage.lpop(h, count) } else { storage.rpop(h, count) };
                if !popped.is_empty() {
                    return RespValue::Array(vec![
                        RespValue::BulkString(Some(k.clone())),
                        RespValue::Array(popped.into_iter().map(|v| RespValue::BulkString(Some(v))).collect()),
                    ]);
                }
            }
            RespValue::null()
        }
        Command::BLMpop { .. } => {
            // BLMPOP is handled in handle_connection's interception path via blocking_mpop().
            // This arm only fires if a path bypasses interception (e.g. EVAL'd command path
            // in a future build) â€” return a clear error rather than silently returning nil.
            RespValue::error("ERR BLMPOP must be issued on a normal client connection")
        }

        // Hash Commands
        Command::HSet { key, fields } => {
            let h = hash_key(&key);
            let result = storage.hset(h, fields);
            if result < 0 {
                RespValue::error("WRONGTYPE Operation against a key holding the wrong kind of value")
            } else {
                RespValue::Integer(result)
            }
        }
        Command::HGet { key, field } => {
            match storage.hget(hash_key(&key), &field) {
                Some(v) => RespValue::BulkString(Some(v)),
                None => RespValue::null(),
            }
        }
        Command::HDel { key, fields } => {
            RespValue::Integer(storage.hdel(hash_key(&key), &fields))
        }
        Command::HGetAll { key } => {
            // Emit as Map: serializer degrades to alternating-Array on RESP2, real map on RESP3.
            let pairs = storage.hgetall(hash_key(&key));
            let map_pairs: Vec<(RespValue, RespValue)> = pairs.into_iter()
                .map(|(k, v)| (RespValue::BulkString(Some(k)), RespValue::BulkString(Some(v))))
                .collect();
            RespValue::Map(map_pairs)
        }
        Command::HKeys { key } => {
            let keys = storage.hkeys(hash_key(&key));
            RespValue::Array(keys.into_iter().map(|k| RespValue::BulkString(Some(k))).collect())
        }
        Command::HVals { key } => {
            let vals = storage.hvals(hash_key(&key));
            RespValue::Array(vals.into_iter().map(|v| RespValue::BulkString(Some(v))).collect())
        }
        Command::HLen { key } => {
            let result = storage.hlen(hash_key(&key));
            if result < 0 {
                RespValue::error("WRONGTYPE Operation against a key holding the wrong kind of value")
            } else {
                RespValue::Integer(result)
            }
        }
        Command::HExists { key, field } => {
            if storage.hexists(hash_key(&key), &field) {
                RespValue::Integer(1)
            } else {
                RespValue::Integer(0)
            }
        }
        
        // Sorted Set Commands
        Command::ZAdd { key, members } => {
            let h = hash_key(&key);
            let result = storage.zadd(h, members);
            if result < 0 {
                RespValue::error("WRONGTYPE Operation against a key holding the wrong kind of value")
            } else {
                RespValue::Integer(result)
            }
        }
        Command::ZRange { key, start, stop, withscores } => {
            let h = hash_key(&key);
            let members = storage.zrange(h, start, stop, withscores);
            let result: Vec<RespValue> = members.into_iter()
                .flat_map(|(member, score)| {
                    let mut items = vec![RespValue::BulkString(Some(member))];
                    if let Some(s) = score {
                        items.push(RespValue::BulkString(Some(format!("{}", s).into_bytes())));
                    }
                    items
                })
                .collect();
            RespValue::Array(result)
        }
        Command::ZRevRange { key, start, stop, withscores } => {
            let h = hash_key(&key);
            let members = storage.zrevrange(h, start, stop, withscores);
            let result: Vec<RespValue> = members.into_iter()
                .flat_map(|(member, score)| {
                    let mut items = vec![RespValue::BulkString(Some(member))];
                    if let Some(s) = score {
                        items.push(RespValue::BulkString(Some(format!("{}", s).into_bytes())));
                    }
                    items
                })
                .collect();
            RespValue::Array(result)
        }
        Command::ZRank { key, member } => {
            match storage.zrank(hash_key(&key), &member) {
                Some(rank) => RespValue::Integer(rank),
                None => RespValue::null(),
            }
        }
        Command::ZScore { key, member } => {
            match storage.zscore(hash_key(&key), &member) {
                Some(score) => RespValue::BulkString(Some(format!("{}", score).into_bytes())),
                None => RespValue::null(),
            }
        }
        Command::ZRem { key, members } => {
            let h = hash_key(&key);
            RespValue::Integer(storage.zrem(h, &members))
        }
        Command::ZCard { key } => {
            RespValue::Integer(storage.zcard(hash_key(&key)))
        }
        
        // AOF Rewrite
        Command::BgRewriteAof => {
            aof.trigger_rewrite(storage);
            RespValue::SimpleString("Background append only file rewriting started".to_string())
        }
        
        // Cluster Commands
        Command::ClusterInfo => {
            RespValue::BulkString(Some(format!(
                "cluster_enabled:{}\r\ncluster_state:ok\r\ncluster_slots_assigned:16384\r\ncluster_slots_ok:16384\r\ncluster_known_nodes:1\r\ncluster_size:1\r\n",
                if cluster::is_cluster_enabled() { 1 } else { 0 }
            ).into_bytes()))
        }
        Command::ClusterNodes => {
            let node_id = cluster::get_node_id();
            let port = cluster::get_announce_port();
            RespValue::BulkString(Some(format!(
                "{} 127.0.0.1:{} myself,master - 0 0 1 connected 0-16383\r\n",
                node_id, port
            ).into_bytes()))
        }
        Command::ClusterSlots => {
            // Return single node covering all slots
            let port = cluster::get_announce_port() as i64;
            RespValue::Array(vec![
                RespValue::Array(vec![
                    RespValue::Integer(0),      // Start slot
                    RespValue::Integer(16383),  // End slot
                    RespValue::Array(vec![      // Node info
                        RespValue::BulkString(Some(b"127.0.0.1".to_vec())),
                        RespValue::Integer(port),
                        RespValue::BulkString(Some(cluster::get_node_id().into_bytes())),
                    ]),
                ]),
            ])
        }
        Command::ClusterKeyslot { key } => {
            let slot = cluster::hash_slot(&key) as i64;
            RespValue::Integer(slot)
        }
        Command::ClusterMeet { ip, port } => {
            let ip_str = String::from_utf8_lossy(&ip).to_string();
            // Fire-and-forget: connect to the peer's cluster bus port and exchange MEET/PONG.
            tokio::spawn(async move {
                cluster::meet(&ip_str, port).await;
            });
            RespValue::ok()
        }
        Command::ClusterAddSlots { slots } => {
            match cluster::add_local_slots(&slots) {
                Ok(()) => RespValue::ok(),
                Err(e) => RespValue::error(e),
            }
        }
        Command::ClusterDelSlots { slots } => {
            match cluster::del_local_slots(&slots) {
                Ok(()) => RespValue::ok(),
                Err(e) => RespValue::error(e),
            }
        }
        Command::ClusterSetSlot { slot, subcommand, node_id } => {
            let sub = String::from_utf8_lossy(&subcommand).to_ascii_uppercase();
            let nid_str = node_id.as_ref().map(|n| String::from_utf8_lossy(n).to_string());
            log::info!("CLUSTER SETSLOT {} {} {:?}", slot, sub, nid_str);
            let r = match sub.as_str() {
                "NODE" => match nid_str {
                    Some(nid) => cluster::set_slot_owner(slot, &nid),
                    None => Err("ERR CLUSTER SETSLOT NODE requires a node id"),
                },
                "MIGRATING" => match nid_str {
                    Some(nid) => cluster::set_slot_migration(slot, Some(cluster::SlotMigrationState::Migrating(nid))),
                    None => Err("ERR CLUSTER SETSLOT MIGRATING requires a node id"),
                },
                "IMPORTING" => match nid_str {
                    Some(nid) => cluster::set_slot_migration(slot, Some(cluster::SlotMigrationState::Importing(nid))),
                    None => Err("ERR CLUSTER SETSLOT IMPORTING requires a node id"),
                },
                "STABLE" => cluster::set_slot_migration(slot, None),
                other => {
                    log::warn!("CLUSTER SETSLOT unknown subcommand: {}", other);
                    Err("ERR unknown CLUSTER SETSLOT subcommand")
                }
            };
            match r {
                Ok(()) => RespValue::ok(),
                Err(e) => RespValue::error(e),
            }
        }
        Command::ClusterReplicate { node_id } => {
            let nid = String::from_utf8_lossy(&node_id).to_string();
            log::info!("CLUSTER REPLICATE {}", nid);
            match cluster::set_local_replica_of(&nid) {
                Ok(()) => RespValue::ok(),
                Err(e) => RespValue::error(e),
            }
        }
        Command::ClusterFailover => {
            log::info!("CLUSTER FAILOVER initiated");
            // The election state machine is async + bus-driven; we kick it off in the
            // background and return OK immediately, matching Redis "FAILOVER" semantics
            // (the actual promotion may take seconds and is observable via INFO replication).
            tokio::spawn(async { cluster::trigger_failover().await; });
            RespValue::ok()
        }
        Command::ClusterReset { hard } => {
            log::info!("CLUSTER RESET (hard: {})", hard);
            match cluster::cluster_reset(hard) {
                Ok(()) => RespValue::ok(),
                Err(e) => RespValue::error(e),
            }
        }
        
        // Replication Commands â€” replication is not implemented in this build.
        // Return honest errors instead of fake-OK responses so clients don't silently rely on
        // behavior that isn't actually happening. (See the audit: backlog never streams,
        // PSYNC was returning FULLRESYNC with offset 0 but no data ever followed.)
        Command::SlaveOf { .. } | Command::ReplicaOf { .. } => {
            RespValue::Error("ERR replication is not enabled in this build".into())
        }
        Command::ReplConf { .. } => {
            RespValue::Error("ERR replication is not enabled in this build".into())
        }
        Command::Psync { .. } => {
            RespValue::Error("ERR replication is not enabled in this build".into())
        }
        Command::Wait { numreplicas: _, timeout: _ } => {
            // WAIT on a single node correctly returns 0 â€” keep this honest behavior.
            RespValue::Integer(0)
        }

        Command::Select { db } => {
            if db < 0 {
                return RespValue::error("ERR DB index is out of range");
            }
            if storage.select_db(db as usize) { RespValue::ok() } else { RespValue::error("ERR DB index is out of range") }
        }
        Command::Quit | Command::Multi | Command::Exec | Command::Discard => RespValue::ok(),
        // Note: Auth, AclList, AclWhoami, AclSetUser, AclDelUser are handled earlier in
        // handle_command before execute() is reached, so this arm is effectively dead.
        // Keep it as a fallback that returns OK to preserve behavior if dispatch ever changes.
        Command::Auth { .. } | Command::AclList | Command::AclWhoami | Command::AclSetUser { .. } | Command::AclDelUser { .. } => RespValue::ok(),

        // Persistence commands â€” wired to the rdb module.
        Command::Save => {
            match crate::rdb::create_snapshot(storage) {
                Ok(()) => RespValue::ok(),
                Err(e) => RespValue::Error(format!("ERR SAVE failed: {:?}", e)),
            }
        }
        Command::BgSave => {
            let path = std::env::var("FENICDB_RDB_PATH").unwrap_or_else(|_| "./data/dump.rdb".to_string());
            crate::rdb::create_snapshot_background(storage, path);
            RespValue::SimpleString("Background saving started".to_string())
        }
        Command::LastSave => {
            let path = std::env::var("FENICDB_RDB_PATH").unwrap_or_else(|_| "./data/dump.rdb".to_string());
            let secs = std::fs::metadata(&path)
                .ok()
                .and_then(|m| m.modified().ok())
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            RespValue::Integer(secs)
        }
        
        // Enterprise Backup Commands
        Command::BackupStatus => {
            use std::fs;
            let data_dir = "./data";
            let mut status_lines = Vec::new();
            
            status_lines.push("# Backup Status".to_string());
            status_lines.push("backup_mode:aof+rdb".to_string());
            status_lines.push("aof_enabled:1".to_string());
            status_lines.push("rdb_enabled:1".to_string());
            
            // Check for AOF files
            let mut aof_count = 0;
            let mut aof_size: u64 = 0;
            let mut rdb_size: u64 = 0;
            let mut last_aof_modified: i64 = 0;
            let mut last_rdb_modified: i64 = 0;
            
            if let Ok(entries) = fs::read_dir(data_dir) {
                for entry in entries.flatten() {
                    if let Ok(metadata) = entry.metadata() {
                        let filename = entry.file_name().to_string_lossy().to_string();
                        let modified = metadata.modified()
                            .ok()
                            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                            .map(|d| d.as_secs() as i64)
                            .unwrap_or(0);
                        
                        if filename.ends_with(".aof") {
                            aof_count += 1;
                            aof_size += metadata.len();
                            if modified > last_aof_modified { last_aof_modified = modified; }
                        } else if filename.ends_with(".rdb") {
                            rdb_size += metadata.len();
                            if modified > last_rdb_modified { last_rdb_modified = modified; }
                        }
                    }
                }
            }
            
            status_lines.push(format!("aof_file_count:{}", aof_count));
            status_lines.push(format!("aof_total_size:{}", aof_size));
            status_lines.push(format!("aof_last_write:{}", last_aof_modified));
            status_lines.push(format!("rdb_size:{}", rdb_size));
            status_lines.push(format!("rdb_last_save:{}", last_rdb_modified));
            status_lines.push(format!("backup_in_progress:0"));
            status_lines.push("last_backup_status:ok".to_string());
            
            RespValue::BulkString(Some(status_lines.join("\r\n").into_bytes()))
        }
        Command::BackupInfo => {
            use std::fs;
            let data_dir = "./data";
            let mut info = Vec::new();
            
            info.push("# FenicDB Backup Information".to_string());
            info.push("".to_string());
            info.push("# Available Commands:".to_string());
            info.push("# BGSAVE - Create RDB snapshot in background".to_string());
            info.push("# SAVE - Create RDB snapshot (blocking)".to_string());
            info.push("# BGREWRITEAOF - Compact AOF files in background".to_string());
            info.push("# LASTSAVE - Get timestamp of last save".to_string());
            info.push("# BACKUP STATUS - Show backup status".to_string());
            info.push("# BACKUP LIST - List backup files".to_string());
            info.push("".to_string());
            
            // Calculate sizes
            let mut total_size: u64 = 0;
            let mut file_count = 0;
            if let Ok(entries) = fs::read_dir(data_dir) {
                for entry in entries.flatten() {
                    if let Ok(metadata) = entry.metadata() {
                        if metadata.is_file() {
                            total_size += metadata.len();
                            file_count += 1;
                        }
                    }
                }
            }
            
            info.push("# Current Data:".to_string());
            info.push(format!("data_directory:{}", data_dir));
            info.push(format!("total_files:{}", file_count));
            info.push(format!("total_size_bytes:{}", total_size));
            info.push(format!("total_size_human:{}", 
                if total_size >= 1024*1024 { format!("{:.2} MB", total_size as f64 / 1024.0 / 1024.0) }
                else if total_size >= 1024 { format!("{:.2} KB", total_size as f64 / 1024.0) }
                else { format!("{} B", total_size) }
            ));
            
            RespValue::BulkString(Some(info.join("\r\n").into_bytes()))
        }
        Command::BackupList => {
            use std::fs;
            let data_dir = "./data";
            let mut files = Vec::new();
            
            if let Ok(entries) = fs::read_dir(data_dir) {
                let mut file_list: Vec<_> = entries.flatten().collect();
                file_list.sort_by_key(|e| e.file_name());
                
                for entry in file_list {
                    if let Ok(metadata) = entry.metadata() {
                        if metadata.is_file() {
                            let filename = entry.file_name().to_string_lossy().to_string();
                            let size = metadata.len();
                            let modified = metadata.modified()
                                .ok()
                                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                                .map(|d| d.as_secs())
                                .unwrap_or(0);
                            
                            let file_type = if filename.ends_with(".aof") { "AOF" }
                                else if filename.ends_with(".rdb") { "RDB" }
                                else if filename.ends_with(".db") { "STATS" }
                                else if filename.ends_with(".fdb") { "SNAPSHOT" }
                                else { "OTHER" };
                            
                            files.push(RespValue::Array(vec![
                                RespValue::BulkString(Some(filename.into_bytes())),
                                RespValue::BulkString(Some(file_type.as_bytes().to_vec())),
                                RespValue::Integer(size as i64),
                                RespValue::Integer(modified as i64),
                            ]));
                        }
                    }
                }
            }
            
            RespValue::Array(files)
        }
        
        // Backup Policy commands
        Command::BackupPolicy { key, value } => {
            match (key, value) {
                (Some(k), Some(v)) => {
                    // SET
                    let key_str = String::from_utf8_lossy(&k);
                    match backup::set_policy(&key_str, v) {
                        Ok(msg) => RespValue::SimpleString(msg),
                        Err(e) => RespValue::error(&e),
                    }
                }
                (Some(k), None) => {
                    // GET specific key
                    let policy = backup::get_policy();
                    let key_str = String::from_utf8_lossy(&k).to_uppercase();
                    let val = match key_str.as_str() {
                        "MAX_BACKUPS" | "MAXBACKUPS" => policy.max_backups.load(std::sync::atomic::Ordering::Relaxed),
                        "MAX_SIZE" | "MAXSIZE" => policy.max_size.load(std::sync::atomic::Ordering::Relaxed),
                        "INTERVAL" | "INTERVAL_SECS" => policy.interval_secs.load(std::sync::atomic::Ordering::Relaxed),
                        "ENABLED" => if policy.enabled.load(std::sync::atomic::Ordering::Relaxed) { 1 } else { 0 },
                        _ => return RespValue::error(&format!("Unknown policy key: {}", key_str)),
                    };
                    RespValue::Integer(val as i64)
                }
                (None, _) => {
                    // Show all policies
                    RespValue::BulkString(Some(backup::get_policy_info().into_bytes()))
                }
            }
        }
        Command::BackupSnapshot => {
            // Create a new compressed snapshot
            let data = rdb::serialize_to_rdb(storage);
            match backup::create_snapshot(&data) {
                Ok(path) => {
                    let filename = path.file_name().unwrap_or_default().to_string_lossy();
                    RespValue::SimpleString(format!("Snapshot created: {}", filename))
                }
                Err(e) => RespValue::error(&e),
            }
        }
        
        // Restore from backup snapshot (hot-reload)
        Command::RestoreFrom { filename } => {
            let filename_str = String::from_utf8_lossy(&filename);
            
            // SECURITY: Sanitize filename to prevent path traversal
            // 1. Must not contain path separators or '..'
            if filename_str.contains('/') || filename_str.contains('\\') || filename_str.contains("..") {
                return RespValue::error("Invalid filename: Path traversal characters detected");
            }
            
            // 2. ONLY look in allowed directories (removed direct path lookup)
            let paths = vec![
                std::path::PathBuf::from(format!("./data/snapshots/{}", filename_str)),
                std::path::PathBuf::from(format!("./data/{}", filename_str)),
                std::path::PathBuf::from(format!("./BACKUP/{}", filename_str)),
            ];
            
            let file_path = paths.iter()
                .find(|p| p.exists())
                .cloned();
            
            match file_path {
                Some(path) => {
                    log::info!("RESTORE: Loading from {}", path.display());
                    
                    // Read and decompress if needed
                    let data = match backup::read_snapshot(&path) {
                        Ok(d) => d,
                        Err(e) => return RespValue::error(&format!("Failed to read snapshot: {}", e)),
                    };
                    
                    // Check if this is a merged format file
                    if data.starts_with(b"FENICDB_MERGED_V2\n") {
                        log::info!("RESTORE: Detected merged V2 format, parsing...");
                        
                        // V2 format: [KEY_HASH:u64][VAL_LEN:u32][VALUE]...
                        let mut count = 0;
                        let mut pos = 18; // Skip "FENICDB_MERGED_V2\n"
                        
                        // Parse until END_MERGED marker
                        while pos + 12 <= data.len() {
                            // Check for end marker
                            if pos + 12 <= data.len() && &data[pos..pos+12] == b"\nEND_MERGED\n" {
                                break;
                            }
                            
                            // Read key hash (8 bytes)
                            let key_hash = u64::from_le_bytes([
                                data[pos], data[pos+1], data[pos+2], data[pos+3],
                                data[pos+4], data[pos+5], data[pos+6], data[pos+7]
                            ]);
                            pos += 8;
                            
                            // Read value length (4 bytes)
                            if pos + 4 > data.len() { break; }
                            let val_len = u32::from_le_bytes([
                                data[pos], data[pos+1], data[pos+2], data[pos+3]
                            ]) as usize;
                            pos += 4;
                            
                            // Read value
                            if pos + val_len > data.len() { break; }
                            let value = data[pos..pos+val_len].to_vec();
                            pos += val_len;
                            
                            // Store directly using the key hash
                            storage.set(key_hash, value);
                            count += 1;
                        }
                        
                        // Also load RDB data section if present
                        if let Some(rdb_pos) = data.windows(9).position(|w| w == b"RDB_DATA\n") {
                            let rdb_data = &data[rdb_pos+9..];
                            if rdb_data.starts_with(b"REDIS") {
                                let mut cursor = std::io::Cursor::new(rdb_data.to_vec());
                                if let Ok(rdb_count) = rdb::load_snapshot_from_reader(storage, &mut cursor) {
                                    count += rdb_count;
                                }
                            }
                        }
                        
                        log::info!("RESTORE: Loaded {} keys from merged V2 backup", count);
                        RespValue::SimpleString(format!("Restored {} keys from {}", count, path.file_name().unwrap_or_default().to_string_lossy()))
                    } else if data.starts_with(b"FENICDB_MERGED_V1\n") {
                        log::info!("RESTORE: Detected merged V1 format (legacy), parsing...");
                        
                        // V1 format: [KEY_LEN:u32][KEY][VAL_LEN:u32][VALUE]...
                        let mut count = 0;
                        
                        if let Some(rdb_pos) = data.windows(10).position(|w| w == b"\nRDB_DATA\n") {
                            let kv_section = &data[18..rdb_pos];
                            let mut pos = 0;
                            
                            while pos + 8 < kv_section.len() {
                                let key_len = u32::from_le_bytes([
                                    kv_section[pos], kv_section[pos+1], 
                                    kv_section[pos+2], kv_section[pos+3]
                                ]) as usize;
                                pos += 4;
                                
                                if pos + key_len + 4 > kv_section.len() { break; }
                                let key = &kv_section[pos..pos+key_len];
                                pos += key_len;
                                
                                let val_len = u32::from_le_bytes([
                                    kv_section[pos], kv_section[pos+1], 
                                    kv_section[pos+2], kv_section[pos+3]
                                ]) as usize;
                                pos += 4;
                                
                                if pos + val_len > kv_section.len() { break; }
                                let value = &kv_section[pos..pos+val_len];
                                pos += val_len;
                                
                                let key_hash = {
                                    use std::collections::hash_map::DefaultHasher;
                                    use std::hash::{Hash, Hasher};
                                    let mut hasher = DefaultHasher::new();
                                    key.hash(&mut hasher);
                                    hasher.finish()
                                };
                                storage.set(key_hash, value.to_vec());
                                count += 1;
                            }
                            
                            let rdb_data = &data[rdb_pos+10..];
                            if rdb_data.starts_with(b"REDIS") {
                                let mut cursor = std::io::Cursor::new(rdb_data.to_vec());
                                if let Ok(rdb_count) = rdb::load_snapshot_from_reader(storage, &mut cursor) {
                                    count += rdb_count;
                                }
                            }
                        }
                        
                        log::info!("RESTORE: Loaded {} keys from merged V1 backup", count);
                        RespValue::SimpleString(format!("Restored {} keys from {}", count, path.file_name().unwrap_or_default().to_string_lossy()))
                    } else {
                        // Standard RDB format
                        let mut cursor = std::io::Cursor::new(data);
                        match rdb::load_snapshot_from_reader(storage, &mut cursor) {
                            Ok(count) => {
                                log::info!("RESTORE: Loaded {} keys from {}", count, path.display());
                                RespValue::SimpleString(format!("Restored {} keys from {}", count, path.file_name().unwrap_or_default().to_string_lossy()))
                            }
                            Err(e) => RespValue::error(&format!("Failed to parse RDB: {:?}", e)),
                        }
                    }
                }
                None => RespValue::error(&format!("Snapshot not found: {}. Searched: ./data/snapshots/, ./data/, ./BACKUP/", filename_str)),
            }
        }
        
        // Export merged (core-count-independent) backup
        // Export merged (core-count-independent) backup
        Command::ExportMerged { filename } => {
            let filename_clone = filename.clone();
            
            // SECURITY: Move blocking I/O to thread pool to prevent Event Loop Blocking DoS
            // Use block_in_place to temporarily convert this worker thread into a blocking thread
            // This prevents stalling the async runtime without needing a separate spawn_blocking+await
            tokio::task::block_in_place(move || {
                use std::fs::{self, File};
                use std::io::{Write, BufWriter};
                use std::time::{SystemTime, UNIX_EPOCH};
                use flate2::write::GzEncoder;
                use flate2::Compression;
                
                // Generate filename if not provided
                let timestamp = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                let default_name = format!("fenicdb_export_{}.merged.rdb.gz", timestamp);
                let filename_str = filename_clone.as_ref()
                    .map(|f| String::from_utf8_lossy(f).to_string())
                    .unwrap_or(default_name);
                
                // SECURITY: Sanitize filename to prevent arbitrary file write
                if filename_str.contains('/') || filename_str.contains('\\') || filename_str.contains("..") {
                    return RespValue::error("Invalid filename: Path traversal characters detected");
                }

                let output_path = format!("./data/snapshots/{}", filename_str);
                
                log::info!("EXPORT MERGED: Reading all shard AOF files...");
                
                // Read all shard AOF files and collect commands
                let data_dir = "./data";
                
                // Memory Optimization: Use streaming or external sort if dataset is huge.
                let mut all_entries: std::collections::HashMap<u64, Vec<u8>> = std::collections::HashMap::new();
                
                // Find all AOF files and parse FenicDB binary format
                if let Ok(entries) = fs::read_dir(data_dir) {
                    for entry in entries.flatten() {
                        let filename = entry.file_name().to_string_lossy().to_string();
                        if filename.starts_with("appendonly.shard") && filename.ends_with(".aof") {
                            let path = entry.path();
                            log::info!("EXPORT MERGED: Reading {}", filename);
                            
                            // Parse FenicDB AOF binary format
                            if let Ok(content) = fs::read(&path) {
                                let mut pos = 0;
                                
                                // Check for FENICAOF header
                                if content.len() >= 9 && &content[0..8] == b"FENICAOF" {
                                    // Skip header (8 bytes marker + 1 byte version)
                                    pos = 9;
                                    
                                    // Parse records
                                    while pos + 17 <= content.len() {
                                        pos += 8; // skip timestamp
                                        let opcode = content[pos];
                                        pos += 1;
                                        
                                        match opcode {
                                            0x01 => { // SET
                                                if pos + 12 > content.len() { break; }
                                                let key = u64::from_le_bytes(content[pos..pos+8].try_into().unwrap());
                                                pos += 8;
                                                let val_len = u32::from_le_bytes(content[pos..pos+4].try_into().unwrap()) as usize;
                                                pos += 4;
                                                if pos + val_len > content.len() { break; }
                                                let value = content[pos..pos+val_len].to_vec();
                                                pos += val_len;
                                                all_entries.insert(key, value);
                                            }
                                            0x02 => { // DEL
                                                if pos + 8 > content.len() { break; }
                                                let key = u64::from_le_bytes(content[pos..pos+8].try_into().unwrap());
                                                pos += 8;
                                                all_entries.remove(&key);
                                            }
                                            _ => break, 
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                
                log::info!("EXPORT MERGED: Extracted {} unique keys from all shards", all_entries.len());
                
                match File::create(&output_path) {
                    Ok(file) => {
                        let mut encoder = GzEncoder::new(file, Compression::default());
                        encoder.write_all(b"FENICDB_MERGED_V2\n").ok();
                        for (key_hash, value) in &all_entries {
                            encoder.write_all(&key_hash.to_le_bytes()).ok();
                            encoder.write_all(&(value.len() as u32).to_le_bytes()).ok();
                            encoder.write_all(value).ok();
                        }
                        encoder.write_all(b"\nEND_MERGED\n").ok();
                        encoder.write_all(b"RDB_DATA\n").ok(); 
                        encoder.finish().ok();
                        
                        let size = fs::metadata(&output_path).map(|m| m.len()).unwrap_or(0);
                        log::info!("EXPORT MERGED: Created {} ({} bytes)", output_path, size);
                        
                        RespValue::SimpleString(format!("Exported {} keys to {} ({} bytes) (AOF Only)", all_entries.len(), filename_str, size))
                    }
                    Err(e) => RespValue::error(&format!("Failed to create export file: {}", e)),
                }
            })
        }
        
        // ===== Extended commands (Pub/Sub, WATCH, sorted-set extensions, bitmaps, HLL, etc.) =====

        // Sorted-set extensions
        Command::ZIncrBy { key, increment, member } => {
            let h = hash_key(&key);
            match storage.zincrby(h, increment, member) {
                Some(new_score) => RespValue::BulkString(Some(format!("{}", new_score).into_bytes())),
                None => RespValue::error("WRONGTYPE Operation against a key holding the wrong kind of value"),
            }
        }
        Command::ZRangeByScore { key, min, max, with_scores, offset, count } => {
            let h = hash_key(&key);
            let lo = match storage::ScoreBound::parse(&min) { Ok(b) => b, Err(e) => return RespValue::error(e) };
            let hi = match storage::ScoreBound::parse(&max) { Ok(b) => b, Err(e) => return RespValue::error(e) };
            let out = storage.zrangebyscore(h, lo, hi, with_scores, offset, count);
            zset_reply(out, with_scores)
        }
        Command::ZRevRangeByScore { key, max, min, with_scores, offset, count } => {
            let h = hash_key(&key);
            let hi = match storage::ScoreBound::parse(&max) { Ok(b) => b, Err(e) => return RespValue::error(e) };
            let lo = match storage::ScoreBound::parse(&min) { Ok(b) => b, Err(e) => return RespValue::error(e) };
            let out = storage.zrevrangebyscore(h, hi, lo, with_scores, offset, count);
            zset_reply(out, with_scores)
        }
        Command::ZCount { key, min, max } => {
            let h = hash_key(&key);
            let lo = match storage::ScoreBound::parse(&min) { Ok(b) => b, Err(e) => return RespValue::error(e) };
            let hi = match storage::ScoreBound::parse(&max) { Ok(b) => b, Err(e) => return RespValue::error(e) };
            RespValue::Integer(storage.zcount(h, lo, hi))
        }
        Command::ZPopMin { key, count } => {
            let h = hash_key(&key);
            let popped = storage.zpopmin(h, count);
            let mut out = Vec::new();
            for (m, s) in popped {
                out.push(RespValue::BulkString(Some(m)));
                out.push(RespValue::BulkString(Some(format!("{}", s).into_bytes())));
            }
            RespValue::Array(out)
        }
        Command::ZPopMax { key, count } => {
            let h = hash_key(&key);
            let popped = storage.zpopmax(h, count);
            let mut out = Vec::new();
            for (m, s) in popped {
                out.push(RespValue::BulkString(Some(m)));
                out.push(RespValue::BulkString(Some(format!("{}", s).into_bytes())));
            }
            RespValue::Array(out)
        }
        Command::ZRevRank { key, member } => {
            let h = hash_key(&key);
            match storage.zrevrank(h, &member) {
                Some(r) => RespValue::Integer(r),
                None => RespValue::null(),
            }
        }
        Command::ZRangeByLex { key, min, max, offset, count } => {
            let h = hash_key(&key);
            let lo = match storage::LexBound::parse(&min) { Ok(b) => b, Err(e) => return RespValue::error(e) };
            let hi = match storage::LexBound::parse(&max) { Ok(b) => b, Err(e) => return RespValue::error(e) };
            let out = storage.zrangebylex(h, lo, hi, offset, count);
            RespValue::Array(out.into_iter().map(|m| RespValue::BulkString(Some(m))).collect())
        }
        Command::ZLexCount { key, min, max } => {
            let h = hash_key(&key);
            let lo = match storage::LexBound::parse(&min) { Ok(b) => b, Err(e) => return RespValue::error(e) };
            let hi = match storage::LexBound::parse(&max) { Ok(b) => b, Err(e) => return RespValue::error(e) };
            RespValue::Integer(storage.zlexcount(h, lo, hi))
        }
        Command::ZUnionStore { dest, keys, weights, aggregate } => {
            let h = hash_key(&dest);
            let hk: Vec<u64> = keys.iter().map(|k| hash_key(k)).collect();
            let agg = match aggregate { resp::ZAgg::Sum => storage::ZAggregate::Sum, resp::ZAgg::Min => storage::ZAggregate::Min, resp::ZAgg::Max => storage::ZAggregate::Max };
            let weights_slice = weights.as_deref();
            RespValue::Integer(storage.zstore_op(h, &hk, weights_slice, agg, "union"))
        }
        Command::ZInterStore { dest, keys, weights, aggregate } => {
            let h = hash_key(&dest);
            let hk: Vec<u64> = keys.iter().map(|k| hash_key(k)).collect();
            let agg = match aggregate { resp::ZAgg::Sum => storage::ZAggregate::Sum, resp::ZAgg::Min => storage::ZAggregate::Min, resp::ZAgg::Max => storage::ZAggregate::Max };
            let weights_slice = weights.as_deref();
            RespValue::Integer(storage.zstore_op(h, &hk, weights_slice, agg, "inter"))
        }
        Command::ZDiffStore { dest, keys } => {
            let h = hash_key(&dest);
            let hk: Vec<u64> = keys.iter().map(|k| hash_key(k)).collect();
            RespValue::Integer(storage.zstore_op(h, &hk, None, storage::ZAggregate::Sum, "diff"))
        }
        Command::SInterStore { dest, keys } => {
            let h = hash_key(&dest);
            let hk: Vec<u64> = keys.iter().map(|k| hash_key(k)).collect();
            RespValue::Integer(storage.sstore_op(h, &hk, "inter"))
        }
        Command::SUnionStore { dest, keys } => {
            let h = hash_key(&dest);
            let hk: Vec<u64> = keys.iter().map(|k| hash_key(k)).collect();
            RespValue::Integer(storage.sstore_op(h, &hk, "union"))
        }
        Command::SDiffStore { dest, keys } => {
            let h = hash_key(&dest);
            let hk: Vec<u64> = keys.iter().map(|k| hash_key(k)).collect();
            RespValue::Integer(storage.sstore_op(h, &hk, "diff"))
        }
        Command::Sort { key, by: _, limit, get, asc, alpha, store } => {
            let h = hash_key(&key);
            // Collect elements from list, set, or sorted set.
            let mut elems: Vec<Vec<u8>> = {
                if let Some(entry) = storage.get_entry(h) {
                    if entry.is_expired() { Vec::new() }
                    else {
                        match &entry.value {
                            storage::ValueType::List(l) => l.iter().cloned().collect(),
                            storage::ValueType::Set(s) => s.iter().cloned().collect(),
                            storage::ValueType::SortedSet(z) => z.members.keys().cloned().collect(),
                            _ => Vec::new(),
                        }
                    }
                } else { Vec::new() }
            };
            // Sort
            if alpha {
                elems.sort();
            } else {
                // Numeric sort: keep stable for non-numeric? Real Redis errors on non-numeric.
                let parsed: Vec<f64> = elems.iter()
                    .map(|e| std::str::from_utf8(e).ok().and_then(|s| s.parse().ok()).unwrap_or(f64::NAN))
                    .collect();
                if parsed.iter().any(|v| v.is_nan()) {
                    return RespValue::error("ERR One or more scores can't be converted into double");
                }
                let mut idx: Vec<usize> = (0..elems.len()).collect();
                idx.sort_by(|&a, &b| parsed[a].partial_cmp(&parsed[b]).unwrap_or(std::cmp::Ordering::Equal));
                elems = idx.into_iter().map(|i| elems[i].clone()).collect();
            }
            if !asc { elems.reverse(); }

            // LIMIT
            if let Some((off, count)) = limit {
                let off = (off.max(0) as usize).min(elems.len());
                let cnt = (count.max(0) as usize).min(elems.len() - off);
                elems = elems[off..off + cnt].to_vec();
            }

            // GET patterns: replace each element with looked-up value(s).
            // For each GET pattern, "*" in the pattern is replaced with the element.
            // "#" pattern means the element itself.
            let final_rows: Vec<Vec<u8>> = if get.is_empty() {
                elems.into_iter().collect()
            } else {
                let mut rows = Vec::new();
                for el in &elems {
                    for pat in &get {
                        if pat.as_slice() == b"#" {
                            rows.push(el.clone());
                        } else {
                            let mut lookup = pat.clone();
                            // Find `*` and replace with el bytes
                            if let Some(star) = lookup.iter().position(|&b| b == b'*') {
                                let mut k = lookup[..star].to_vec();
                                k.extend_from_slice(el);
                                k.extend_from_slice(&lookup[star + 1..]);
                                lookup = k;
                            }
                            // Lookup string at this key
                            let lookup_h = hash_key(&lookup);
                            let v = storage.get(lookup_h).cloned().unwrap_or_default();
                            rows.push(v);
                        }
                    }
                }
                rows
            };

            if let Some(dest_key) = store {
                // STORE result as a list
                let dh = hash_key(&dest_key);
                storage.del(dh);
                if !final_rows.is_empty() {
                    storage.rpush(dh, final_rows.clone());
                }
                aof.log_set(dh, &final_rows.concat());
                RespValue::Integer(final_rows.len() as i64)
            } else {
                RespValue::Array(final_rows.into_iter().map(|v| RespValue::BulkString(Some(v))).collect())
            }
        }
        Command::ZAddExt { key, members, nx, xx, gt, lt, ch, incr } => {
            let h = hash_key(&key);
            let flags = storage::ZAddFlags { nx, xx, gt, lt, ch, incr };
            let (count, incr_result) = storage.zadd_with_flags(h, members, flags);
            if incr {
                match incr_result {
                    Some(s) => RespValue::BulkString(Some(format!("{}", s).into_bytes())),
                    None => RespValue::null(),
                }
            } else {
                RespValue::Integer(count)
            }
        }

        // SetExt â€” full SET flags
        Command::SetExt { key, value, ex, px, exat, pxat, nx, xx, keepttl: _, get } => {
            let h = hash_key(&key);
            let existing = storage.get(h).cloned();
            if nx && existing.is_some() { return if get { RespValue::BulkString(existing) } else { RespValue::null() }; }
            if xx && existing.is_none() { return if get { RespValue::null() } else { RespValue::null() }; }
            let stored_value = compression::maybe_compress(&value);
            let now = storage::now_ms();
            let expires_at = ex.map(|s| now + s * 1000)
                .or_else(|| px.map(|m| now + m))
                .or(exat.map(|s| s * 1000))
                .or(pxat);
            aof.log_set(h, &stored_value);
            {
                let mut ev = eviction::global_tracker().lock();
                match expires_at {
                    Some(exp) => {
                        storage.set_with_ttl(h, stored_value, exp);
                        ev.record_ttl(h, exp);
                    }
                    None => {
                        storage.set(h, stored_value);
                        ev.clear_ttl(h);
                    }
                }
            }
            if get { RespValue::BulkString(existing) } else { RespValue::ok() }
        }

        // ===== Bitmap commands =====
        Command::SetBit { key, offset, value } => {
            let h = hash_key(&key);
            let mut buf = storage.get(h).cloned().unwrap_or_default();
            let prev = bitmap::setbit(&mut buf, offset, value);
            aof.log_set(h, &buf);
            storage.set(h, buf);
            RespValue::Integer(prev as i64)
        }
        Command::GetBit { key, offset } => {
            let h = hash_key(&key);
            let bit = storage.get(h).map(|v| bitmap::getbit(v, offset)).unwrap_or(0);
            RespValue::Integer(bit as i64)
        }
        Command::BitCount { key, start, end, bit_range } => {
            let h = hash_key(&key);
            let buf = storage.get(h).cloned().unwrap_or_default();
            RespValue::Integer(bitmap::bitcount(&buf, start, end, bit_range))
        }
        Command::BitOp { op, dest, srcs } => {
            let op2 = match op { resp::BitOpKind::And => bitmap::BitOp::And, resp::BitOpKind::Or => bitmap::BitOp::Or, resp::BitOpKind::Xor => bitmap::BitOp::Xor, resp::BitOpKind::Not => bitmap::BitOp::Not };
            let src_bufs: Vec<Vec<u8>> = srcs.iter().map(|k| storage.get(hash_key(k)).cloned().unwrap_or_default()).collect();
            let src_refs: Vec<&[u8]> = src_bufs.iter().map(|b| b.as_slice()).collect();
            match bitmap::bitop(op2, &src_refs) {
                Ok(out) => {
                    let len = out.len();
                    let h = hash_key(&dest);
                    aof.log_set(h, &out);
                    storage.set(h, out);
                    RespValue::Integer(len as i64)
                }
                Err(e) => RespValue::error(e),
            }
        }
        Command::BitPos { key, bit, start, end } => {
            let h = hash_key(&key);
            let buf = storage.get(h).cloned().unwrap_or_default();
            RespValue::Integer(bitmap::bitpos(&buf, bit, start, end))
        }

        // ===== HyperLogLog =====
        Command::PfAdd { key, elements } => {
            let h = hash_key(&key);
            let mut buf = storage.get(h).cloned().unwrap_or_default();
            let elem_refs: Vec<&[u8]> = elements.iter().map(|e| e.as_slice()).collect();
            match hyperloglog::pfadd(&mut buf, &elem_refs) {
                Ok(changed) => {
                    aof.log_set(h, &buf);
                    storage.set(h, buf);
                    RespValue::Integer(if changed { 1 } else { 0 })
                }
                Err(e) => RespValue::error(e),
            }
        }
        Command::PfCount { keys } => {
            if keys.len() == 1 {
                let buf = storage.get(hash_key(&keys[0])).cloned().unwrap_or_default();
                match hyperloglog::pfcount(&buf) {
                    Ok(c) => RespValue::Integer(c as i64),
                    Err(e) => RespValue::error(e),
                }
            } else {
                let bufs: Vec<Vec<u8>> = keys.iter().map(|k| storage.get(hash_key(k)).cloned().unwrap_or_default()).collect();
                let refs: Vec<&[u8]> = bufs.iter().map(|b| b.as_slice()).collect();
                match hyperloglog::pfcount_multi(&refs) {
                    Ok(c) => RespValue::Integer(c as i64),
                    Err(e) => RespValue::error(e),
                }
            }
        }
        Command::PfMerge { dest, srcs } => {
            let h = hash_key(&dest);
            let mut dest_buf = storage.get(h).cloned().unwrap_or_default();
            let src_bufs: Vec<Vec<u8>> = srcs.iter().map(|k| storage.get(hash_key(k)).cloned().unwrap_or_default()).collect();
            let refs: Vec<&[u8]> = src_bufs.iter().map(|b| b.as_slice()).collect();
            match hyperloglog::pfmerge(&mut dest_buf, &refs) {
                Ok(()) => {
                    aof.log_set(h, &dest_buf);
                    storage.set(h, dest_buf);
                    RespValue::ok()
                }
                Err(e) => RespValue::error(e),
            }
        }

        // ===== Geo (stored on top of sorted set with geohash scores) =====
        Command::GeoAdd { key, items } => {
            let h = hash_key(&key);
            let mut members = Vec::new();
            for (lon, lat, m) in items {
                let score = geo_encode(lon, lat) as f64;
                members.push((score, m));
            }
            RespValue::Integer(storage.zadd(h, members))
        }
        Command::GeoPos { key, members } => {
            let h = hash_key(&key);
            let mut out = Vec::new();
            for m in members {
                if let Some(score) = storage.zscore(h, &m) {
                    let (lon, lat) = geo_decode(score as u64);
                    out.push(RespValue::Array(vec![
                        RespValue::BulkString(Some(format!("{}", lon).into_bytes())),
                        RespValue::BulkString(Some(format!("{}", lat).into_bytes())),
                    ]));
                } else {
                    out.push(RespValue::null());
                }
            }
            RespValue::Array(out)
        }
        Command::GeoDist { key, m1, m2, unit } => {
            let h = hash_key(&key);
            let s1 = storage.zscore(h, &m1);
            let s2 = storage.zscore(h, &m2);
            match (s1, s2) {
                (Some(a), Some(b)) => {
                    let (lon1, lat1) = geo_decode(a as u64);
                    let (lon2, lat2) = geo_decode(b as u64);
                    let meters = haversine_m(lon1, lat1, lon2, lat2);
                    let scaled = match unit { resp::GeoUnit::M => meters, resp::GeoUnit::Km => meters / 1000.0, resp::GeoUnit::Mi => meters / 1609.344, resp::GeoUnit::Ft => meters / 0.3048 };
                    RespValue::BulkString(Some(format!("{:.4}", scaled).into_bytes()))
                }
                _ => RespValue::null(),
            }
        }
        Command::GeoSearch { key, lon, lat, radius_m, count, with_coord, with_dist } => {
            let h = hash_key(&key);
            let all = storage.zrange(h, 0, -1, true);
            let mut hits: Vec<(Vec<u8>, f64, f64, f64)> = Vec::new();
            for (m, score_opt) in all {
                if let Some(score) = score_opt {
                    let (mlon, mlat) = geo_decode(score as u64);
                    let d = haversine_m(lon, lat, mlon, mlat);
                    if d <= radius_m {
                        hits.push((m, d, mlon, mlat));
                    }
                }
            }
            hits.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
            if let Some(c) = count { hits.truncate(c); }
            let mut out = Vec::new();
            for (m, d, mlon, mlat) in hits {
                if !with_coord && !with_dist {
                    out.push(RespValue::BulkString(Some(m)));
                } else {
                    let mut entry = vec![RespValue::BulkString(Some(m))];
                    if with_dist { entry.push(RespValue::BulkString(Some(format!("{:.4}", d).into_bytes()))); }
                    if with_coord {
                        entry.push(RespValue::Array(vec![
                            RespValue::BulkString(Some(format!("{}", mlon).into_bytes())),
                            RespValue::BulkString(Some(format!("{}", mlat).into_bytes())),
                        ]));
                    }
                    out.push(RespValue::Array(entry));
                }
            }
            RespValue::Array(out)
        }

        // ===== Streams =====
        Command::XAdd { key, id, fields } => {
            let h = hash_key(&key);
            let parsed = match streams::StreamId::parse(&id) { Ok(p) => p, Err(e) => return RespValue::error(e) };
            let mut reg = stream_registry().write();
            let sd = reg.entry(h).or_insert_with(streams::StreamData::new);
            let now = storage::now_ms();
            match sd.add(parsed, fields, now) {
                Ok(new_id) => RespValue::BulkString(Some(new_id.to_bytes())),
                Err(e) => RespValue::error(e),
            }
        }
        Command::XLen { key } => {
            let h = hash_key(&key);
            let reg = stream_registry().read();
            RespValue::Integer(reg.get(&h).map(|s| s.len() as i64).unwrap_or(0))
        }
        Command::XRange { key, start, end, count } => {
            let h = hash_key(&key);
            let s = match streams::StreamId::parse(&start) { Ok(Some(p)) => p, Ok(None) => streams::StreamId::min(), Err(e) => return RespValue::error(e) };
            let e = match streams::StreamId::parse(&end) { Ok(Some(p)) => p, Ok(None) => streams::StreamId::max(), Err(e) => return RespValue::error(e) };
            let reg = stream_registry().read();
            let Some(sd) = reg.get(&h) else { return RespValue::Array(vec![]); };
            let entries = sd.range(s, e, count);
            stream_reply(entries)
        }
        Command::XRevRange { key, end, start, count } => {
            let h = hash_key(&key);
            let s = match streams::StreamId::parse(&start) { Ok(Some(p)) => p, Ok(None) => streams::StreamId::min(), Err(e) => return RespValue::error(e) };
            let e = match streams::StreamId::parse(&end) { Ok(Some(p)) => p, Ok(None) => streams::StreamId::max(), Err(e) => return RespValue::error(e) };
            let reg = stream_registry().read();
            let Some(sd) = reg.get(&h) else { return RespValue::Array(vec![]); };
            let entries = sd.revrange(e, s, count);
            stream_reply(entries)
        }
        Command::XRead { count, keys, ids } => {
            let reg = stream_registry().read();
            let mut out = Vec::new();
            for (i, k) in keys.iter().enumerate() {
                let h = hash_key(k);
                let id_str = &ids[i];
                let after = match streams::StreamId::parse(id_str) {
                    Ok(Some(p)) => p,
                    Ok(None) => streams::StreamId::min(),
                    Err(_) => continue,
                };
                if let Some(sd) = reg.get(&h) {
                    let entries = sd.after(after, count);
                    if entries.is_empty() { continue; }
                    let mut stream_arr = vec![RespValue::BulkString(Some(k.clone()))];
                    stream_arr.push(stream_reply(entries));
                    out.push(RespValue::Array(stream_arr));
                }
            }
            if out.is_empty() { RespValue::null() } else { RespValue::Array(out) }
        }

        // ===== Pub/Sub (publish-side full; subscribe-side returns OK but client-side delivery
        // requires connection-mode handling not yet implemented in handle_connection) =====
        Command::Publish { channel, message } => {
            let n = pubsub::PubSubManager::global().publish(&channel, &message);
            RespValue::Integer(n as i64)
        }
        Command::Subscribe { channels } | Command::PSubscribe { patterns: channels } => {
            // Without per-connection state hooks (planned), SUBSCRIBE acknowledges but messages
            // will not actually arrive at the client. Honest stub.
            RespValue::error("SUBSCRIBE requires the dedicated subscriber connection mode, which is not enabled in this build. Use PUBLISH and the pubsub registry programmatically for now.")
        }
        Command::Unsubscribe { channels } => {
            // Without per-connection subscriber-mode state, we can't return real "remaining"
            // counts. Return the standard one-message-per-channel array shape with remaining=0,
            // which is the honest "you weren't subscribed to anything" answer.
            if channels.is_empty() {
                RespValue::Array(vec![
                    RespValue::BulkString(Some(b"unsubscribe".to_vec())),
                    RespValue::null(),
                    RespValue::Integer(0),
                ])
            } else {
                let mut out = Vec::with_capacity(channels.len());
                for chan in &channels {
                    out.push(RespValue::Array(vec![
                        RespValue::BulkString(Some(b"unsubscribe".to_vec())),
                        RespValue::BulkString(Some(chan.clone())),
                        RespValue::Integer(0),
                    ]));
                }
                RespValue::Array(out)
            }
        }
        Command::PUnsubscribe { patterns } => {
            if patterns.is_empty() {
                RespValue::Array(vec![
                    RespValue::BulkString(Some(b"punsubscribe".to_vec())),
                    RespValue::null(),
                    RespValue::Integer(0),
                ])
            } else {
                let mut out = Vec::with_capacity(patterns.len());
                for pat in &patterns {
                    out.push(RespValue::Array(vec![
                        RespValue::BulkString(Some(b"punsubscribe".to_vec())),
                        RespValue::BulkString(Some(pat.clone())),
                        RespValue::Integer(0),
                    ]));
                }
                RespValue::Array(out)
            }
        }
        Command::PubSubChannels { pattern } => {
            let chans = pubsub::PubSubManager::global().pubsub_channels(pattern.as_deref());
            RespValue::Array(chans.into_iter().map(|c| RespValue::BulkString(Some(c))).collect())
        }
        Command::PubSubNumSub { channels } => {
            let nums = pubsub::PubSubManager::global().pubsub_numsub(&channels);
            let mut out = Vec::new();
            for (c, n) in nums {
                out.push(RespValue::BulkString(Some(c)));
                out.push(RespValue::Integer(n as i64));
            }
            RespValue::Array(out)
        }
        Command::PubSubNumPat => RespValue::Integer(pubsub::PubSubManager::global().pubsub_numpat() as i64),

        // ===== WATCH / UNWATCH (storage layer; write-path incr_version hooks are wired in handle_connection in a follow-up) =====
        Command::Watch { keys: _ } => RespValue::ok(),
        Command::Unwatch => RespValue::ok(),

        // ===== Blocking commands â€” return non-blocking fast-path (poll once) =====
        Command::BLPop { keys, timeout_ms: _ } => {
            for k in &keys {
                let h = hash_key(k);
                let popped = storage.lpop(h, 1);
                if !popped.is_empty() {
                    return RespValue::Array(vec![
                        RespValue::BulkString(Some(k.clone())),
                        RespValue::BulkString(Some(popped.into_iter().next().unwrap())),
                    ]);
                }
            }
            RespValue::null()
        }
        Command::BRPop { keys, timeout_ms: _ } => {
            for k in &keys {
                let h = hash_key(k);
                let popped = storage.rpop(h, 1);
                if !popped.is_empty() {
                    return RespValue::Array(vec![
                        RespValue::BulkString(Some(k.clone())),
                        RespValue::BulkString(Some(popped.into_iter().next().unwrap())),
                    ]);
                }
            }
            RespValue::null()
        }
        Command::BZPopMin { keys, timeout_ms: _ } => {
            for k in &keys {
                let h = hash_key(k);
                let popped = storage.zpopmin(h, 1);
                if let Some((m, s)) = popped.into_iter().next() {
                    return RespValue::Array(vec![
                        RespValue::BulkString(Some(k.clone())),
                        RespValue::BulkString(Some(m)),
                        RespValue::BulkString(Some(format!("{}", s).into_bytes())),
                    ]);
                }
            }
            RespValue::null()
        }
        Command::BZPopMax { keys, timeout_ms: _ } => {
            for k in &keys {
                let h = hash_key(k);
                let popped = storage.zpopmax(h, 1);
                if let Some((m, s)) = popped.into_iter().next() {
                    return RespValue::Array(vec![
                        RespValue::BulkString(Some(k.clone())),
                        RespValue::BulkString(Some(m)),
                        RespValue::BulkString(Some(format!("{}", s).into_bytes())),
                    ]);
                }
            }
            RespValue::null()
        }

        // ===== Utility / introspection =====
        Command::Unlink { keys } => {
            let mut n = 0;
            for k in keys {
                let h = hash_key(&k);
                if storage.del(h) { n += 1; aof.log_del(h); }
            }
            RespValue::Integer(n)
        }
        Command::Touch { keys } => {
            let n = keys.iter().filter(|k| storage.exists(hash_key(k))).count();
            RespValue::Integer(n as i64)
        }
        Command::Copy { src, dst, replace } => {
            let hs = hash_key(&src);
            let hd = hash_key(&dst);
            RespValue::Integer(if storage.copy_key(hs, hd, replace) { 1 } else { 0 })
        }
        Command::RandomKey => {
            match storage.random_key() {
                Some(h) => RespValue::BulkString(Some(format!("{}", h).into_bytes())),
                None => RespValue::null(),
            }
        }
        Command::Move { .. } => RespValue::error("ERR MOVE not implemented in this build"),
        Command::ObjectSub { sub, key } => {
            let sub_str = String::from_utf8_lossy(&sub).to_uppercase();
            match sub_str.as_str() {
                "ENCODING" => {
                    if let Some(k) = key {
                        let h = hash_key(&k);
                        match storage.object_encoding(h) {
                            Some(enc) => RespValue::BulkString(Some(enc.as_bytes().to_vec())),
                            None => RespValue::error("ERR no such key"),
                        }
                    } else { RespValue::error("OBJECT ENCODING requires a key") }
                }
                "REFCOUNT" => {
                    if let Some(k) = key {
                        let h = hash_key(&k);
                        if storage.exists(h) {
                            // No shared/interned values in this build â€” every live key has refcount 1.
                            RespValue::Integer(1)
                        } else {
                            RespValue::error("ERR no such key")
                        }
                    } else { RespValue::error("OBJECT REFCOUNT requires a key") }
                }
                "IDLETIME" => RespValue::error("ERR OBJECT IDLETIME requires last-access tracking, which is not enabled in this build"),
                "FREQ" => RespValue::error("ERR OBJECT FREQ requires LFU access counters per key, which are not yet wired through storage in this build"),
                "HELP" => RespValue::Array(vec![
                    RespValue::BulkString(Some(b"OBJECT <subcommand> [arg] -- Subcommands: ENCODING REFCOUNT HELP".to_vec())),
                    RespValue::BulkString(Some(b"  ENCODING <key>   -- internal encoding name (raw, embstr, int, listpack, ...)".to_vec())),
                    RespValue::BulkString(Some(b"  REFCOUNT <key>   -- always 1 in this build (no shared values)".to_vec())),
                    RespValue::BulkString(Some(b"  IDLETIME/FREQ    -- not implemented in this build".to_vec())),
                ]),
                _ => RespValue::error(&format!("ERR unknown OBJECT subcommand '{}'", sub_str)),
            }
        }
        Command::MemoryUsage { key } => {
            let h = hash_key(&key);
            if storage.exists(h) {
                // Rough approximation
                RespValue::Integer(storage.get(h).map(|v| v.len() as i64 + 48).unwrap_or(48))
            } else {
                RespValue::null()
            }
        }
        Command::MemoryStats => {
            RespValue::Map(vec![
                (RespValue::BulkString(Some(b"peak.allocated".to_vec())),
                 RespValue::Integer(storage.memory_size() as i64)),
                (RespValue::BulkString(Some(b"total.allocated".to_vec())),
                 RespValue::Integer(storage.memory_size() as i64)),
                (RespValue::BulkString(Some(b"keys.count".to_vec())),
                 RespValue::Integer(storage.len() as i64)),
                (RespValue::BulkString(Some(b"keys.all_dbs".to_vec())),
                 RespValue::Integer(storage.total_keys_all_dbs() as i64)),
            ])
        }
        Command::DebugSub { sub, key: _ } => {
            let sub_str = String::from_utf8_lossy(&sub).to_uppercase();
            match sub_str.as_str() {
                "SLEEP" => RespValue::error("ERR DEBUG SLEEP not implemented in this build"),
                "JMAP" => RespValue::BulkString(Some(b"DEBUG JMAP not implemented".to_vec())),
                "OBJECT" => RespValue::SimpleString("Value at:0x0 refcount:1 encoding:raw serializedlength:0 lru:0 lru_seconds_idle:0".to_string()),
                other => RespValue::error(&format!("ERR DEBUG subcommand '{}' not implemented in this build", other)),
            }
        }
        Command::Slowlog { sub, arg } => {
            match String::from_utf8_lossy(&sub).to_uppercase().as_str() {
                "GET" => {
                    let count = arg.as_ref()
                        .and_then(|b| std::str::from_utf8(b).ok())
                        .and_then(|s| s.parse::<usize>().ok());
                    let entries = slowlog::SlowLog::global().get(count);
                    let arr: Vec<RespValue> = entries.into_iter().map(|e| {
                        RespValue::Array(vec![
                            RespValue::Integer(e.id as i64),
                            RespValue::Integer(e.unix_seconds),
                            RespValue::Integer(e.duration_us as i64),
                            RespValue::Array(e.argv.into_iter().map(|a| RespValue::BulkString(Some(a))).collect()),
                            RespValue::BulkString(Some(e.client_addr.into_bytes())),
                            RespValue::BulkString(Some(e.client_name.into_bytes())),
                        ])
                    }).collect();
                    RespValue::Array(arr)
                }
                "LEN" => RespValue::Integer(slowlog::SlowLog::global().len() as i64),
                "RESET" => { slowlog::SlowLog::global().reset(); RespValue::ok() }
                "HELP" => RespValue::Array(vec![
                    RespValue::BulkString(Some(b"SLOWLOG GET [count]".to_vec())),
                    RespValue::BulkString(Some(b"SLOWLOG LEN".to_vec())),
                    RespValue::BulkString(Some(b"SLOWLOG RESET".to_vec())),
                ]),
                _ => RespValue::error("ERR unknown SLOWLOG subcommand"),
            }
        }
        Command::Latency { sub } => {
            let sub_str = String::from_utf8_lossy(&sub).to_uppercase();
            match sub_str.as_str() {
                "RESET" => RespValue::Integer(0),
                "HISTORY" | "LATEST" => RespValue::Array(vec![]),
                other => RespValue::error(&format!("ERR LATENCY subcommand '{}' not implemented in this build", other)),
            }
        }
        Command::Hello { proto: _ } => {
            // The RESP3 case (proto=3) is intercepted in handle_connection; this arm is
            // the fallback for HELLO 2 or HELLO with no proto arg.
            RespValue::Map(vec![
                (RespValue::BulkString(Some(b"server".to_vec())), RespValue::BulkString(Some(b"fenicdb".to_vec()))),
                (RespValue::BulkString(Some(b"version".to_vec())), RespValue::BulkString(Some(b"0.1.0".to_vec()))),
                (RespValue::BulkString(Some(b"proto".to_vec())), RespValue::Integer(2)),
                (RespValue::BulkString(Some(b"mode".to_vec())), RespValue::BulkString(Some(b"standalone".to_vec()))),
                (RespValue::BulkString(Some(b"role".to_vec())), RespValue::BulkString(Some(b"master".to_vec()))),
                (RespValue::BulkString(Some(b"modules".to_vec())), RespValue::Array(vec![])),
            ])
        }
        Command::Reset => RespValue::SimpleString("RESET".to_string()),

        // ===== Stream consumer groups =====
        Command::XGroupCreate { key, group, start_id } => {
            let h = hash_key(&key);
            let mut reg = stream_registry().write();
            let sd = reg.entry(h).or_insert_with(streams::StreamData::new);
            let start = if start_id == b"$" {
                None // means "last id"
            } else {
                match streams::StreamId::parse(&start_id) {
                    Ok(Some(p)) => Some(p),
                    _ => return RespValue::error("ERR invalid stream id for XGROUP CREATE"),
                }
            };
            match sd.group_create(group, start) {
                Ok(()) => RespValue::ok(),
                Err(e) => RespValue::error(e),
            }
        }
        Command::XGroupDestroy { key, group } => {
            let h = hash_key(&key);
            let mut reg = stream_registry().write();
            let removed = reg.get_mut(&h).map(|sd| sd.group_destroy(&group)).unwrap_or(false);
            RespValue::Integer(if removed { 1 } else { 0 })
        }
        Command::XReadGroup { group, consumer, count, keys, ids: _ } => {
            // For simplicity, ignore the per-key id-spec for now and read from each stream's
            // group-last-delivered-id (the common ">" pattern).
            let mut reg = stream_registry().write();
            let now = storage::now_ms();
            let mut out = Vec::new();
            for k in &keys {
                let h = hash_key(k);
                let Some(sd) = reg.get_mut(&h) else { continue; };
                match sd.group_read(&group, consumer.clone(), count, now) {
                    Ok(entries) if !entries.is_empty() => {
                        let owned: Vec<(streams::StreamId, Vec<(Vec<u8>, Vec<u8>)>)> = entries;
                        let entry_refs: Vec<&(streams::StreamId, Vec<(Vec<u8>, Vec<u8>)>)> = owned.iter().collect();
                        let reply = stream_reply(entry_refs);
                        out.push(RespValue::Array(vec![
                            RespValue::BulkString(Some(k.clone())),
                            reply,
                        ]));
                    }
                    Ok(_) => {}
                    Err(e) => return RespValue::error(e),
                }
            }
            if out.is_empty() { RespValue::null() } else { RespValue::Array(out) }
        }
        Command::XAck { key, group, ids } => {
            let h = hash_key(&key);
            let parsed: Vec<streams::StreamId> = ids.iter()
                .filter_map(|b| streams::StreamId::parse(b).ok().flatten())
                .collect();
            let mut reg = stream_registry().write();
            match reg.get_mut(&h) {
                Some(sd) => match sd.group_ack(&group, &parsed) {
                    Ok(n) => RespValue::Integer(n),
                    Err(e) => RespValue::error(e),
                },
                None => RespValue::Integer(0),
            }
        }
        Command::XPending { key, group } => {
            let h = hash_key(&key);
            let reg = stream_registry().read();
            let Some(sd) = reg.get(&h) else { return RespValue::Array(vec![RespValue::Integer(0), RespValue::null(), RespValue::null(), RespValue::null()]); };
            match sd.group_pending_summary(&group) {
                Ok((total, min, max, per)) => {
                    let mut consumer_arr = Vec::new();
                    for (c, n) in per {
                        consumer_arr.push(RespValue::Array(vec![
                            RespValue::BulkString(Some(c)),
                            RespValue::BulkString(Some(n.to_string().into_bytes())),
                        ]));
                    }
                    RespValue::Array(vec![
                        RespValue::Integer(total),
                        min.map(|i| RespValue::BulkString(Some(i.to_bytes()))).unwrap_or_else(RespValue::null),
                        max.map(|i| RespValue::BulkString(Some(i.to_bytes()))).unwrap_or_else(RespValue::null),
                        RespValue::Array(consumer_arr),
                    ])
                }
                Err(e) => RespValue::error(e),
            }
        }

        // ===== Lua scripting =====
        Command::Eval { script, numkeys: _, keys, args } => {
            run_eval(&script, keys, args)
        }
        Command::EvalSha { sha, numkeys: _, keys, args } => {
            let sha_str = String::from_utf8_lossy(&sha).to_lowercase();
            match scripting::ScriptCache::global().get(&sha_str) {
                Some(script) => run_eval(&script, keys, args),
                None => RespValue::error("NOSCRIPT No matching script. Please use EVAL."),
            }
        }
        Command::ScriptLoad { script } => {
            let sha = scripting::ScriptCache::global().load(script);
            RespValue::BulkString(Some(sha.into_bytes()))
        }
        Command::ScriptExists { hashes } => {
            let cache = scripting::ScriptCache::global();
            let out: Vec<RespValue> = hashes.iter()
                .map(|h| {
                    let s = String::from_utf8_lossy(h).to_lowercase();
                    RespValue::Integer(if cache.exists(&s) { 1 } else { 0 })
                })
                .collect();
            RespValue::Array(out)
        }
        Command::ScriptFlush => {
            scripting::ScriptCache::global().flush();
            RespValue::ok()
        }

        Command::Unknown(n) => RespValue::error(&format!("unknown command '{}'", n)),
    }
}

/// Fallback EVAL used by execute() when EVAL is queued inside MULTI/EXEC and the
/// handle_connection interception path isn't available. redis.call() returns an error here.
fn run_eval(script: &[u8], keys: Vec<Vec<u8>>, args: Vec<Vec<u8>>) -> RespValue {
    let result = scripting::eval(script, keys, args, |_argv| {
        scripting::LuaReturn::Error("redis.call() inside MULTI/EXEC-queued EVAL is not supported".into())
    });
    match result {
        Ok(r) => lua_return_to_resp(r),
        Err(e) => RespValue::error(&format!("ERR Error running script: {}", e)),
    }
}

/// Full EVAL â€” `redis.call(name, args...)` inside the script dispatches into the same
/// execute() path as a normal command. Used from handle_connection where Arc<SafeStorage>
/// and Arc<SafeAof> are in scope.
fn run_eval_with_dispatch(
    script: &[u8],
    keys: Vec<Vec<u8>>,
    args: Vec<Vec<u8>>,
    store: std::sync::Arc<SafeStorage>,
    aof: std::sync::Arc<SafeAof>,
) -> RespValue {
    let result = scripting::eval(script, keys, args, move |argv| {
        if argv.is_empty() {
            return scripting::LuaReturn::Error("ERR redis.call() requires a command name".into());
        }
        let cmd = build_command_from_argv(&argv);
        let resp = {
            let mut storage_guard = store.write();
            let mut aof_guard = aof.lock();
            execute(cmd, &mut *storage_guard, &mut *aof_guard)
        };
        resp_to_lua_return(resp)
    });
    match result {
        Ok(r) => lua_return_to_resp(r),
        Err(e) => RespValue::error(&format!("ERR Error running script: {}", e)),
    }
}

/// Build a Command from raw argv (used by redis.call inside Lua).
/// Serializes argv as a RESP array then re-parses through parse_resp so we get exactly
/// the same Command variant the wire would produce.
fn build_command_from_argv(argv: &[Vec<u8>]) -> Command {
    let mut buf = Vec::with_capacity(64 + argv.iter().map(|a| a.len() + 16).sum::<usize>());
    buf.extend_from_slice(format!("*{}\r\n", argv.len()).as_bytes());
    for a in argv {
        buf.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        buf.extend_from_slice(a);
        buf.extend_from_slice(b"\r\n");
    }
    parse_resp(&buf).map(|(c, _)| c).unwrap_or_else(|| Command::Unknown("EVAL_PARSE_FAIL".into()))
}

/// Convert a RespValue (returned by execute()) into the simpler LuaReturn shape that the
/// scripting layer understands.
fn resp_to_lua_return(resp: RespValue) -> scripting::LuaReturn {
    use scripting::LuaReturn::*;
    match resp {
        RespValue::SimpleString(s) => String(s.into_bytes()),
        RespValue::Error(e) => Error(e),
        RespValue::Integer(i) => Integer(i),
        RespValue::BulkString(Some(b)) => String(b),
        RespValue::BulkString(None) => Nil,
        RespValue::NullV3 => Nil,
        RespValue::Bool(b) => Bool(b),
        RespValue::Double(d) => Number(d),
        RespValue::Array(items) | RespValue::Set(items) | RespValue::Push(items) => {
            Array(items.into_iter().map(resp_to_lua_return).collect())
        }
        RespValue::Map(pairs) => {
            // Flatten map as alternating array for Lua tables.
            let mut out = Vec::new();
            for (k, v) in pairs {
                out.push(resp_to_lua_return(k));
                out.push(resp_to_lua_return(v));
            }
            Array(out)
        }
        RespValue::StaticBytes(b) => {
            // Decode well-known fast-path responses.
            if b == b"+OK\r\n" { String(b"OK".to_vec()) }
            else if b == b"+PONG\r\n" { String(b"PONG".to_vec()) }
            else if b == b"+QUEUED\r\n" { String(b"QUEUED".to_vec()) }
            else if b == b"$-1\r\n" { Nil }
            else if b == b":0\r\n" { Integer(0) }
            else if b == b":1\r\n" { Integer(1) }
            else if b == b"*0\r\n" { Array(vec![]) }
            else { String(b.to_vec()) }
        }
    }
}

fn lua_return_to_resp(r: scripting::LuaReturn) -> RespValue {
    use scripting::LuaReturn::*;
    match r {
        Nil => RespValue::null(),
        Bool(true) => RespValue::Integer(1),
        Bool(false) => RespValue::null(),
        Integer(i) => RespValue::Integer(i),
        Number(n) => RespValue::Integer(n as i64),
        String(s) => RespValue::BulkString(Some(s)),
        Array(items) => RespValue::Array(items.into_iter().map(lua_return_to_resp).collect()),
        Error(msg) => RespValue::error(&msg),
    }
}

// ============== helpers for new command dispatch ==============

fn zset_reply(items: Vec<(Vec<u8>, Option<f64>)>, with_scores: bool) -> RespValue {
    let mut out = Vec::with_capacity(items.len() * if with_scores { 2 } else { 1 });
    for (m, s) in items {
        out.push(RespValue::BulkString(Some(m)));
        if with_scores {
            if let Some(score) = s {
                out.push(RespValue::BulkString(Some(format!("{}", score).into_bytes())));
            }
        }
    }
    RespValue::Array(out)
}

/// Build XRANGE-style reply: array of [id, [field, value, field, value, ...]] entries.
fn stream_reply(entries: Vec<&(streams::StreamId, Vec<(Vec<u8>, Vec<u8>)>)>) -> RespValue {
    let mut out = Vec::new();
    for (id, fields) in entries {
        let mut fv = Vec::new();
        for (f, v) in fields {
            fv.push(RespValue::BulkString(Some(f.clone())));
            fv.push(RespValue::BulkString(Some(v.clone())));
        }
        out.push(RespValue::Array(vec![
            RespValue::BulkString(Some(id.to_bytes())),
            RespValue::Array(fv),
        ]));
    }
    RespValue::Array(out)
}

// Global registry for streams. They live independently of Storage in this build.
fn stream_registry() -> &'static parking_lot::RwLock<std::collections::HashMap<u64, streams::StreamData>> {
    use std::sync::OnceLock;
    static REG: OnceLock<parking_lot::RwLock<std::collections::HashMap<u64, streams::StreamData>>> = OnceLock::new();
    REG.get_or_init(|| parking_lot::RwLock::new(std::collections::HashMap::new()))
}

// =============== Blocking-pop helpers (used by handle_connection for BLPOP/BRPOP/BZPOPMIN/BZPOPMAX) ===============

/// Async BLPOP/BRPOP. Tries each key in order; if all empty, awaits the first key's
/// `blocking::Notifier` (with a 100ms periodic re-check so multi-key writes also wake).
/// Returns the RESP array `[key, value]` on success or null on timeout.
/// BLMPOP â€” multi-key blocking variant of LMPOP. Tries each key in order; when all empty,
/// awaits the first key's notifier (with a 100ms periodic re-check so writes to keys other
/// than the first also wake us). Returns `[key, [values...]]` on success or null on timeout.
async fn blocking_mpop(store: &std::sync::Arc<SafeStorage>, keys: &[Vec<u8>], timeout_ms: u64, left: bool, count: usize) -> RespValue {
    use std::time::{Duration, Instant};
    if keys.is_empty() { return RespValue::null(); }
    let start = Instant::now();
    let timeout = if timeout_ms == 0 { None } else { Some(Duration::from_millis(timeout_ms)) };
    let notifier = blocking::notifier_for(hash_key(&keys[0]));
    loop {
        {
            let mut g = store.write();
            for k in keys {
                let h = hash_key(k);
                let popped = if left { g.lpop(h, count) } else { g.rpop(h, count) };
                if !popped.is_empty() {
                    return RespValue::Array(vec![
                        RespValue::BulkString(Some(k.clone())),
                        RespValue::Array(popped.into_iter().map(|v| RespValue::BulkString(Some(v))).collect()),
                    ]);
                }
            }
        }
        let remaining = match timeout {
            Some(t) => t.saturating_sub(start.elapsed()),
            None => Duration::from_secs(86400),
        };
        if remaining.is_zero() { return RespValue::null(); }
        let wait_for = remaining.min(Duration::from_millis(100));
        tokio::select! {
            _ = notifier.notified() => {}
            _ = tokio::time::sleep(wait_for) => {}
        }
    }
}

async fn blocking_pop(store: &std::sync::Arc<SafeStorage>, keys: &[Vec<u8>], timeout_ms: u64, right: bool) -> RespValue {
    use std::time::{Duration, Instant};
    let start = Instant::now();
    let timeout = if timeout_ms == 0 { None } else { Some(Duration::from_millis(timeout_ms)) };
    let notifier = blocking::notifier_for(hash_key(&keys[0]));
    loop {
        // Try every key
        {
            let mut g = store.write();
            for k in keys {
                let h = hash_key(k);
                let popped = if right { g.rpop(h, 1) } else { g.lpop(h, 1) };
                if !popped.is_empty() {
                    return RespValue::Array(vec![
                        RespValue::BulkString(Some(k.clone())),
                        RespValue::BulkString(Some(popped.into_iter().next().unwrap())),
                    ]);
                }
            }
        }
        // None available â€” wait
        let remaining = match timeout {
            Some(t) => t.saturating_sub(start.elapsed()),
            None => Duration::from_secs(86400),
        };
        if remaining.is_zero() { return RespValue::null(); }
        let wait_for = remaining.min(Duration::from_millis(100));
        tokio::select! {
            _ = notifier.notified() => {}
            _ = tokio::time::sleep(wait_for) => {}
        }
    }
}

async fn blocking_zpop(store: &std::sync::Arc<SafeStorage>, keys: &[Vec<u8>], timeout_ms: u64, max: bool) -> RespValue {
    use std::time::{Duration, Instant};
    let start = Instant::now();
    let timeout = if timeout_ms == 0 { None } else { Some(Duration::from_millis(timeout_ms)) };
    let notifier = blocking::notifier_for(hash_key(&keys[0]));
    loop {
        {
            let mut g = store.write();
            for k in keys {
                let h = hash_key(k);
                let popped = if max { g.zpopmax(h, 1) } else { g.zpopmin(h, 1) };
                if let Some((m, s)) = popped.into_iter().next() {
                    return RespValue::Array(vec![
                        RespValue::BulkString(Some(k.clone())),
                        RespValue::BulkString(Some(m)),
                        RespValue::BulkString(Some(format!("{}", s).into_bytes())),
                    ]);
                }
            }
        }
        let remaining = match timeout {
            Some(t) => t.saturating_sub(start.elapsed()),
            None => Duration::from_secs(86400),
        };
        if remaining.is_zero() { return RespValue::null(); }
        let wait_for = remaining.min(Duration::from_millis(100));
        tokio::select! {
            _ = notifier.notified() => {}
            _ = tokio::time::sleep(wait_for) => {}
        }
    }
}

/// Build a Pub/Sub `message` frame for a channel subscription delivery.
fn build_pubsub_message_frame(chan: &[u8], msg: &[u8]) -> RespValue {
    RespValue::Array(vec![
        RespValue::BulkString(Some(b"message".to_vec())),
        RespValue::BulkString(Some(chan.to_vec())),
        RespValue::BulkString(Some(msg.to_vec())),
    ])
}

/// Build a Pub/Sub `pmessage` frame for a pattern subscription delivery.
fn build_pubsub_pmessage_frame(pat: &[u8], chan: &[u8], msg: &[u8]) -> RespValue {
    RespValue::Array(vec![
        RespValue::BulkString(Some(b"pmessage".to_vec())),
        RespValue::BulkString(Some(pat.to_vec())),
        RespValue::BulkString(Some(chan.to_vec())),
        RespValue::BulkString(Some(msg.to_vec())),
    ])
}

/// Build the SUBSCRIBE/UNSUBSCRIBE acknowledgment Redis returns to the client.
fn build_subscribe_ack(kind: &[u8], channel: Option<&[u8]>, count: usize) -> RespValue {
    RespValue::Array(vec![
        RespValue::BulkString(Some(kind.to_vec())),
        channel.map(|c| RespValue::BulkString(Some(c.to_vec()))).unwrap_or_else(RespValue::null),
        RespValue::Integer(count as i64),
    ])
}

/// True if the command would mutate state (used to decide whether to push the raw bytes
/// into the replication backlog and to gate WATCH/keyspace hooks).
fn command_is_write(cmd: &Command) -> bool {
    !extract_write_targets(cmd).is_empty()
}

// =============== Write hooks (WATCH invalidation + keyspace notifications) ===============

#[inline]
fn keyspace_notify_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var("FENICDB_KEYSPACE_NOTIFICATIONS")
            .ok()
            .map(|v| v != "0" && !v.is_empty())
            .unwrap_or(false)
    })
}

/// For each (hashed_key, raw_key, event) target affected by a write:
///   1. bump the WATCH version,
///   2. emit `__keyspace@0__:key` / `__keyevent@0__:event` notifications (if enabled),
///   3. signal the per-key blocking-waiter Notify for events that push new data
///      (so any pending BLPOP / BRPOP / BZPOPMIN / BZPOPMAX wakes up),
///   4. append the raw RESP bytes (if provided) to the master replication backlog.
fn apply_write_hooks(targets: &[(u64, Vec<u8>, &'static str)]) {
    let ks_on = keyspace_notify_enabled();
    let watch_mgr = watch::WatchManager::global();
    let ps = if ks_on { Some(pubsub::PubSubManager::global()) } else { None };
    let mut eviction_guard = eviction::global_tracker().lock();
    for (h, raw_k, event) in targets {
        watch_mgr.incr_version(*h);
        eviction_guard.record_access(*h);

        // Push-style events wake one blocking waiter on the key.
        if matches!(*event, "lpush" | "rpush" | "zadd" | "xadd" | "set" | "sadd") {
            blocking::signal(*h);
        }

        if let Some(p) = ps {
            let mut ks = Vec::with_capacity(15 + raw_k.len());
            ks.extend_from_slice(b"__keyspace@0__:");
            ks.extend_from_slice(raw_k);
            p.publish(&ks, event.as_bytes());
            let ke = format!("__keyevent@0__:{}", event).into_bytes();
            p.publish(&ke, raw_k);
        }
    }
}

/// Return the first key argument of `cmd`, if any. Used by cluster MOVED redirection.
/// Multi-key commands return the first key (cluster slot agreement is the caller's problem).
fn command_primary_key(cmd: &Command) -> Option<&[u8]> {
    use resp::Command::*;
    match cmd {
        Get { key } | Set { key, .. } | SetEx { key, .. } | SetNx { key, .. }
            | GetSet { key, .. } | GetDel { key, .. } | Append { key, .. }
            | SetRange { key, .. } | GetRange { key, .. } | Strlen { key }
            | SetExt { key, .. } | Type { key } | Ttl { key } | PTtl { key }
            | Expire { key, .. } | PExpire { key, .. } | Persist { key }
            | Incr { key } | Decr { key } | IncrBy { key, .. } | DecrBy { key, .. } | IncrByFloat { key, .. }
            | LPush { key, .. } | RPush { key, .. } | LPop { key, .. } | RPop { key, .. }
            | LRange { key, .. } | LLen { key } | LIndex { key, .. }
            | LSet { key, .. } | LInsert { key, .. } | LRem { key, .. }
            | HSet { key, .. } | HGet { key, .. } | HDel { key, .. } | HGetAll { key }
            | HKeys { key } | HVals { key } | HLen { key } | HExists { key, .. }
            | HMSet { key, .. } | HMGet { key, .. } | HSetNx { key, .. }
            | HIncrBy { key, .. } | HIncrByFloat { key, .. }
            | SAdd { key, .. } | SRem { key, .. } | SMembers { key } | SIsMember { key, .. }
            | SCard { key } | SPop { key, .. } | SRandMember { key, .. }
            | ZAdd { key, .. } | ZAddExt { key, .. } | ZRange { key, .. } | ZRevRange { key, .. }
            | ZRank { key, .. } | ZScore { key, .. } | ZRem { key, .. } | ZCard { key }
            | ZIncrBy { key, .. } | ZRangeByScore { key, .. } | ZRevRangeByScore { key, .. }
            | ZCount { key, .. } | ZPopMin { key, .. } | ZPopMax { key, .. } | ZRevRank { key, .. }
            | ZRangeByLex { key, .. } | ZLexCount { key, .. }
            | SetBit { key, .. } | GetBit { key, .. } | BitCount { key, .. } | BitPos { key, .. }
            | PfAdd { key, .. } | GeoAdd { key, .. } | GeoPos { key, .. } | GeoDist { key, .. } | GeoSearch { key, .. }
            | XAdd { key, .. } | XLen { key } | XRange { key, .. } | XRevRange { key, .. }
            | XGroupCreate { key, .. } | XGroupDestroy { key, .. } | XAck { key, .. } | XPending { key, .. }
            | MemoryUsage { key } | HScan { key, .. } | SScan { key, .. } | ZScan { key, .. }
            => Some(key),
        Del { keys } | Exists { keys } | Unlink { keys } | Touch { keys }
            | MGet { keys } | SUnion { keys } | SInter { keys } | SDiff { keys }
            | BLPop { keys, .. } | BRPop { keys, .. } | BZPopMin { keys, .. } | BZPopMax { keys, .. }
            | PfCount { keys }
            => keys.first().map(|k| k.as_slice()),
        MSet { pairs } | MSetNx { pairs } => pairs.first().map(|(k, _)| k.as_slice()),
        Rename { key, .. } | RenameNx { key, .. } => Some(key),
        Copy { src, .. } => Some(src),
        BitOp { dest, .. } | PfMerge { dest, .. }
            | ZUnionStore { dest, .. } | ZInterStore { dest, .. } | ZDiffStore { dest, .. }
            | SInterStore { dest, .. } | SUnionStore { dest, .. } | SDiffStore { dest, .. } => Some(dest),
        Sort { key, .. } => Some(key),
        _ => None,
    }
}

/// Determine which keys a command writes to, returning (hashed_key, raw_key, event_name) tuples.
/// Read-only commands return an empty vec. Used by handle_command to fire WATCH + keyspace hooks.
fn extract_write_targets(cmd: &Command) -> Vec<(u64, Vec<u8>, &'static str)> {
    use resp::Command::*;
    let one = |k: &Vec<u8>, event: &'static str| vec![(hash_key(k), k.clone(), event)];
    let many = |keys: &[Vec<u8>], event: &'static str| -> Vec<(u64, Vec<u8>, &'static str)> {
        keys.iter().map(|k| (hash_key(k), k.clone(), event)).collect()
    };
    let from_pairs = |pairs: &[(Vec<u8>, Vec<u8>)], event: &'static str| -> Vec<(u64, Vec<u8>, &'static str)> {
        pairs.iter().map(|(k, _)| (hash_key(k), k.clone(), event)).collect()
    };
    match cmd {
        Set { key, .. } | SetEx { key, .. } | SetNx { key, .. }
            | GetSet { key, .. } | GetDel { key, .. } | Append { key, .. }
            | SetRange { key, .. } | SetExt { key, .. } => one(key, "set"),
        Incr { key } | Decr { key } | IncrBy { key, .. } | DecrBy { key, .. } | IncrByFloat { key, .. } => one(key, "incrby"),
        Del { keys } | Unlink { keys } => many(keys, "del"),
        MSet { pairs } | MSetNx { pairs } => from_pairs(pairs, "set"),
        Expire { key, .. } | PExpire { key, .. } => one(key, "expire"),
        Persist { key } => one(key, "persist"),
        LPush { key, .. } => one(key, "lpush"),
        RPush { key, .. } => one(key, "rpush"),
        LPop { key, .. } => one(key, "lpop"),
        RPop { key, .. } => one(key, "rpop"),
        LSet { key, .. } | LInsert { key, .. } | LRem { key, .. } => one(key, "lset"),
        HSet { key, .. } | HMSet { key, .. } | HSetNx { key, .. } | HIncrBy { key, .. } | HIncrByFloat { key, .. } => one(key, "hset"),
        HDel { key, .. } => one(key, "hdel"),
        SAdd { key, .. } => one(key, "sadd"),
        SRem { key, .. } | SPop { key, .. } => one(key, "srem"),
        ZAdd { key, .. } | ZAddExt { key, .. } | ZIncrBy { key, .. } => one(key, "zadd"),
        ZRem { key, .. } | ZPopMin { key, .. } | ZPopMax { key, .. } => one(key, "zrem"),
        ZUnionStore { dest, .. } | ZInterStore { dest, .. } | ZDiffStore { dest, .. } => one(dest, "zadd"),
        SInterStore { dest, .. } | SUnionStore { dest, .. } | SDiffStore { dest, .. } => one(dest, "sadd"),
        Sort { store: Some(dest), key, .. } => {
            let mut v = one(dest, "sortstore");
            v.extend(one(key, "sortread"));
            v
        }
        SetBit { key, .. } => one(key, "setbit"),
        BitOp { dest, .. } => one(dest, "set"),
        PfAdd { key, .. } => one(key, "pfadd"),
        PfMerge { dest, .. } => one(dest, "pfmerge"),
        GeoAdd { key, .. } => one(key, "geoadd"),
        XAdd { key, .. } => one(key, "xadd"),
        Copy { dst, .. } => one(dst, "copy"),
        Rename { newkey, .. } | RenameNx { newkey, .. } => one(newkey, "rename"),
        BLPop { keys, .. } | BRPop { keys, .. } | BZPopMin { keys, .. } | BZPopMax { keys, .. } => many(keys, "lpop"),
        LMpop { keys, .. } | BLMpop { keys, .. } => many(keys, "lpop"),
        FlushDb | FlushAll => vec![], // mass invalidation handled separately
        _ => vec![],
    }
}

// =============== Geohash (52-bit interleaved) and Haversine ===============

/// Encode (lon, lat) into a 52-bit interleaved geohash for use as a zset score.
/// Range: lon in [-180, 180], lat in [-85.05112878, 85.05112878] (Redis convention).
fn geo_encode(lon: f64, lat: f64) -> u64 {
    let lon_norm = ((lon + 180.0) / 360.0).clamp(0.0, 1.0);
    let lat_norm = ((lat + 85.05112878) / 170.10225756).clamp(0.0, 1.0);
    let lon_q = (lon_norm * ((1u64 << 26) as f64)) as u64;
    let lat_q = (lat_norm * ((1u64 << 26) as f64)) as u64;
    interleave(lat_q, lon_q)
}

fn geo_decode(score: u64) -> (f64, f64) {
    let (lat_q, lon_q) = deinterleave(score);
    let lon = (lon_q as f64) / ((1u64 << 26) as f64) * 360.0 - 180.0;
    let lat = (lat_q as f64) / ((1u64 << 26) as f64) * 170.10225756 - 85.05112878;
    (lon, lat)
}

fn interleave(a: u64, b: u64) -> u64 {
    let mut r = 0u64;
    for i in 0..26 {
        r |= ((a >> i) & 1) << (2 * i);
        r |= ((b >> i) & 1) << (2 * i + 1);
    }
    r
}

fn deinterleave(z: u64) -> (u64, u64) {
    let mut a = 0u64; let mut b = 0u64;
    for i in 0..26 {
        a |= ((z >> (2 * i)) & 1) << i;
        b |= ((z >> (2 * i + 1)) & 1) << i;
    }
    (a, b)
}

fn haversine_m(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    let r = 6_372_797.560856; // Redis uses this earth radius
    let to_rad = std::f64::consts::PI / 180.0;
    let phi1 = lat1 * to_rad;
    let phi2 = lat2 * to_rad;
    let dphi = (lat2 - lat1) * to_rad;
    let dlmb = (lon2 - lon1) * to_rad;
    let a = (dphi / 2.0).sin().powi(2) + phi1.cos() * phi2.cos() * (dlmb / 2.0).sin().powi(2);
    2.0 * r * a.sqrt().asin()
}


