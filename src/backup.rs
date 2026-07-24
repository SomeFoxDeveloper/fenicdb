//! Backup Policy System for FenicDB
//! 
//! Features:
//! - Rolling backups (keep last N, auto-delete older)
//! - Max space quota
//! - Compressed snapshots (.rdb.gz)
//! - Auto-save interval (default: every 10 minutes)

use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH, Duration};
use flate2::write::GzEncoder;
use flate2::read::GzDecoder;
use flate2::Compression;

/// Backup policy configuration
pub struct BackupPolicy {
    /// Maximum number of backups to keep (default: 2)
    pub max_backups: AtomicU64,
    /// Maximum total size of backups in bytes (0 = unlimited)
    pub max_size: AtomicU64,
    /// Auto-save interval in seconds (default: 600 = 10 minutes, 0 = disabled)
    pub interval_secs: AtomicU64,
    /// Whether auto-backup is enabled
    pub enabled: AtomicBool,
}

impl Default for BackupPolicy {
    fn default() -> Self {
        // Read defaults from environment variables
        let interval = std::env::var("FENICDB_BACKUP_INTERVAL")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(600); // Default 10 minutes
        
        let max_backups = std::env::var("FENICDB_MAX_BACKUPS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(2);
        
        let max_size = std::env::var("FENICDB_MAX_BACKUP_SIZE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0); // Unlimited
        
        Self {
            max_backups: AtomicU64::new(max_backups),
            max_size: AtomicU64::new(max_size),
            interval_secs: AtomicU64::new(interval),
            enabled: AtomicBool::new(true),
        }
    }
}

static BACKUP_POLICY: std::sync::OnceLock<BackupPolicy> = std::sync::OnceLock::new();

pub fn get_policy() -> &'static BackupPolicy {
    BACKUP_POLICY.get_or_init(BackupPolicy::default)
}

/// Get snapshots directory path
pub fn snapshots_dir() -> PathBuf {
    let dir = PathBuf::from("./data/snapshots");
    if !dir.exists() {
        let _ = fs::create_dir_all(&dir);
    }
    dir
}

/// Generate timestamp string for backup filename
fn timestamp_str() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    
    // Convert to human-readable format: YYYY-MM-DD_HH-MM-SS
    let days_since_epoch = secs / 86400;
    let time_of_day = secs % 86400;
    let hours = time_of_day / 3600;
    let minutes = (time_of_day % 3600) / 60;
    let seconds = time_of_day % 60;
    
    let years_since_1970 = days_since_epoch / 365;
    let year = 1970 + years_since_1970;
    let remaining_days = days_since_epoch % 365;
    let month = (remaining_days / 30) + 1;
    let day = (remaining_days % 30) + 1;
    
    format!("{:04}-{:02}-{:02}_{:02}-{:02}-{:02}", year, month, day, hours, minutes, seconds)
}

/// Create a compressed snapshot backup
/// Returns the path to the created backup file
pub fn create_snapshot(data: &[u8]) -> Result<PathBuf, String> {
    let dir = snapshots_dir();
    let timestamp = timestamp_str();
    let filename = format!("snapshot_{}.rdb.gz", timestamp);
    let path = dir.join(&filename);
    
    // Compress with gzip
    let file = File::create(&path).map_err(|e| format!("Failed to create snapshot file: {}", e))?;
    let mut encoder = GzEncoder::new(file, Compression::default());
    encoder.write_all(data).map_err(|e| format!("Failed to write snapshot: {}", e))?;
    encoder.finish().map_err(|e| format!("Failed to finish compression: {}", e))?;
    
    log::info!("Created backup snapshot: {} ({} bytes compressed)", filename, 
        fs::metadata(&path).map(|m| m.len()).unwrap_or(0));
    
    // Apply rolling policy - delete old backups
    enforce_policy()?;
    
    Ok(path)
}

/// Create snapshot from current database state
pub fn create_snapshot_from_storage(storage: &crate::storage::Storage) -> Result<PathBuf, String> {
    // Serialize storage to RDB format
    let data = crate::rdb::serialize_to_rdb(storage);
    create_snapshot(&data)
}

/// Decompress and read a snapshot file
pub fn read_snapshot(path: &Path) -> Result<Vec<u8>, String> {
    let file = File::open(path).map_err(|e| format!("Failed to open snapshot: {}", e))?;
    
    if path.extension().and_then(|e| e.to_str()) == Some("gz") {
        // Decompress gzip
        let mut decoder = GzDecoder::new(file);
        let mut data = Vec::new();
        
        // SECURITY: Limit decompression size to prevent Zip Bombs (DoS)
        // Max 8GB or reasonable limit
        use std::io::Read;
        decoder.take(8 * 1024 * 1024 * 1024).read_to_end(&mut data).map_err(|e| format!("Failed to decompress: {}", e))?;
        Ok(data)
    } else {
        // Read raw
        let mut file = file;
        let mut data = Vec::new();
        file.read_to_end(&mut data).map_err(|e| format!("Failed to read: {}", e))?;
        Ok(data)
    }
}

/// List all snapshots in order (newest first)
pub fn list_snapshots() -> Vec<SnapshotInfo> {
    let dir = snapshots_dir();
    let mut snapshots = Vec::new();
    
    if let Ok(entries) = fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let filename = entry.file_name().to_string_lossy().to_string();
            if filename.ends_with(".rdb.gz") || filename.ends_with(".rdb") {
                if let Ok(metadata) = entry.metadata() {
                    let modified = metadata.modified()
                        .ok()
                        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                        .map(|d| d.as_secs())
                        .unwrap_or(0);
                    
                    snapshots.push(SnapshotInfo {
                        filename,
                        path: entry.path(),
                        size: metadata.len(),
                        modified,
                        compressed: entry.path().extension().and_then(|e| e.to_str()) == Some("gz"),
                    });
                }
            }
        }
    }
    
    // Sort by modified time, newest first
    snapshots.sort_by(|a, b| b.modified.cmp(&a.modified));
    snapshots
}

#[derive(Debug, Clone)]
pub struct SnapshotInfo {
    pub filename: String,
    pub path: PathBuf,
    pub size: u64,
    pub modified: u64,
    pub compressed: bool,
}

/// Enforce backup policy - delete old backups if needed
pub fn enforce_policy() -> Result<(), String> {
    let policy = get_policy();
    let max_backups = policy.max_backups.load(Ordering::Relaxed);
    let max_size = policy.max_size.load(Ordering::Relaxed);
    
    let mut snapshots = list_snapshots();
    
    // Enforce max_backups limit
    if max_backups > 0 && snapshots.len() > max_backups as usize {
        // Delete oldest backups beyond limit
        for snapshot in snapshots.drain(max_backups as usize..) {
            log::info!("Rolling backup: deleting old snapshot {}", snapshot.filename);
            let _ = fs::remove_file(&snapshot.path);
        }
    }
    
    // Enforce max_size limit
    if max_size > 0 {
        let mut snapshots = list_snapshots(); // Refresh list
        let mut total_size: u64 = snapshots.iter().map(|s| s.size).sum();
        
        // Delete oldest until under limit (keep at least 1)
        while total_size > max_size && snapshots.len() > 1 {
            if let Some(oldest) = snapshots.pop() {
                log::info!("Size limit: deleting snapshot {} ({} bytes)", oldest.filename, oldest.size);
                let _ = fs::remove_file(&oldest.path);
                total_size -= oldest.size;
            }
        }
    }
    
    Ok(())
}

/// Get total size of all snapshots
pub fn total_snapshot_size() -> u64 {
    list_snapshots().iter().map(|s| s.size).sum()
}

/// Set backup policy value
pub fn set_policy(key: &str, value: u64) -> Result<String, String> {
    let policy = get_policy();
    
    match key.to_uppercase().as_str() {
        "MAX_BACKUPS" | "MAXBACKUPS" => {
            policy.max_backups.store(value, Ordering::Relaxed);
            Ok(format!("max_backups set to {}", value))
        }
        "MAX_SIZE" | "MAXSIZE" => {
            policy.max_size.store(value, Ordering::Relaxed);
            Ok(format!("max_size set to {} bytes", value))
        }
        "INTERVAL" | "INTERVAL_SECS" => {
            policy.interval_secs.store(value, Ordering::Relaxed);
            Ok(format!("auto-save interval set to {} seconds", value))
        }
        "ENABLED" => {
            policy.enabled.store(value != 0, Ordering::Relaxed);
            Ok(format!("auto-backup {}", if value != 0 { "enabled" } else { "disabled" }))
        }
        _ => Err(format!("Unknown policy key: {}. Valid: max_backups, max_size, interval, enabled", key))
    }
}

/// Get current policy settings as string
pub fn get_policy_info() -> String {
    let policy = get_policy();
    let snapshots = list_snapshots();
    let total_size = total_snapshot_size();
    
    format!(
        "# Backup Policy\r\n\
         max_backups:{}\r\n\
         max_size:{}\r\n\
         interval_secs:{}\r\n\
         enabled:{}\r\n\
         # Current State\r\n\
         snapshot_count:{}\r\n\
         total_size:{}\r\n\
         snapshots_dir:{}",
        policy.max_backups.load(Ordering::Relaxed),
        policy.max_size.load(Ordering::Relaxed),
        policy.interval_secs.load(Ordering::Relaxed),
        policy.enabled.load(Ordering::Relaxed),
        snapshots.len(),
        total_size,
        snapshots_dir().display()
    )
}

/// Start background auto-backup thread
pub fn start_auto_backup<F>(create_fn: F) 
where 
    F: Fn() -> Result<(), String> + Send + 'static
{
    std::thread::spawn(move || {
        log::info!("Auto-backup thread started");
        
        loop {
            let policy = get_policy();
            let interval = policy.interval_secs.load(Ordering::Relaxed);
            let enabled = policy.enabled.load(Ordering::Relaxed);
            
            if enabled && interval > 0 {
                std::thread::sleep(Duration::from_secs(interval));
                
                if policy.enabled.load(Ordering::Relaxed) {
                    log::info!("Auto-backup: creating snapshot...");
                    match create_fn() {
                        Ok(()) => log::info!("Auto-backup: snapshot created successfully"),
                        Err(e) => log::error!("Auto-backup failed: {}", e),
                    }
                }
            } else {
                // Check again in 60 seconds if disabled
                std::thread::sleep(Duration::from_secs(60));
            }
        }
    });
}
