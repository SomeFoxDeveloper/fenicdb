//! Periodic Snapshot Module
//!
//! Saves database state to disk every N seconds for durability without
//! per-operation write overhead. Optimized for Docker deployments.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::Duration;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write, BufReader, Read};
use std::path::Path;

/// Snapshot configuration
const SNAPSHOT_MAGIC: &[u8] = b"FENICSNAP";
const SNAPSHOT_VERSION: u8 = 1;

/// Snapshot manager for periodic saves
pub struct SnapshotManager {
    interval_secs: u64,
    filename: String,
    temp_filename: String,
    running: Arc<AtomicBool>,
    last_save: Arc<AtomicU64>,
}

impl SnapshotManager {
    /// Create a new snapshot manager
    pub fn new(interval_secs: u64, filename: String) -> Self {
        Self {
            interval_secs,
            temp_filename: format!("{}.tmp", filename),
            filename,
            running: Arc::new(AtomicBool::new(false)),
            last_save: Arc::new(AtomicU64::new(0)),
        }
    }
    
    /// Get snapshot interval from environment or default (30 seconds)
    pub fn from_env(filename: String) -> Self {
        let interval = std::env::var("FENICDB_SNAPSHOT_INTERVAL")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(30);
        Self::new(interval, filename)
    }
    
    /// Check if snapshots are enabled
    pub fn is_enabled() -> bool {
        std::env::var("FENICDB_SNAPSHOT")
            .map(|v| v == "true" || v == "1")
            .unwrap_or(true) // Default enabled for Docker
    }
    
    /// Get the last save timestamp
    pub fn last_save_time(&self) -> u64 {
        self.last_save.load(Ordering::Relaxed)
    }
    
    /// Start the background snapshot thread
    pub fn start_background_save<F>(&self, get_data: F)
    where
        F: Fn() -> Vec<(u64, Vec<u8>)> + Send + 'static,
    {
        if !Self::is_enabled() {
            return;
        }
        
        let running = self.running.clone();
        let last_save = self.last_save.clone();
        let interval = self.interval_secs;
        let file = self.filename.clone();
        let temp = self.temp_filename.clone();
        
        running.store(true, Ordering::SeqCst);
        
        thread::spawn(move || {
            log::info!("Snapshot: Background save started (every {}s)", interval);
            
            while running.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_secs(interval));
                
                if !running.load(Ordering::SeqCst) {
                    break;
                }
                
                let data = get_data();
                if data.is_empty() {
                    continue;
                }
                
                let t = temp.clone();
                let f = file.clone();
                match save_snapshot(&data, &t, &f) {
                    Ok(count) => {
                        last_save.store(now_ms(), Ordering::SeqCst);
                        log::info!("Snapshot: Saved {} keys to disk ({})", count, f);
                    }
                    Err(e) => {
                        log::error!("Snapshot: Save failed: {}", e);
                    }
                }
            }
            
            log::info!("Snapshot: Background save stopped");
        });
    }
    
    /// Stop the background snapshot thread
    pub fn stop(&self) {
        self.running.store(false, Ordering::SeqCst);
    }
}

/// Save snapshot to disk (atomic write)
fn save_snapshot(data: &[(u64, Vec<u8>)], temp_path: &str, final_path: &str) -> std::io::Result<usize> {
    // Ensure data directory exists
    if let Some(parent) = Path::new(final_path).parent() {
        std::fs::create_dir_all(parent)?;
    }
    
    // Write to temp file first
    let file = File::create(temp_path)?;
    let mut writer = BufWriter::with_capacity(65536, file);
    
    // Write header
    writer.write_all(SNAPSHOT_MAGIC)?;
    writer.write_all(&[SNAPSHOT_VERSION])?;
    writer.write_all(&(data.len() as u64).to_le_bytes())?;
    
    // Write each key-value pair
    for (key_hash, value) in data {
        writer.write_all(&key_hash.to_le_bytes())?;
        // SECURITY: Check for overflow before casting
        let value_len = u32::try_from(value.len()).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "Value too large (max 4GB)")
        })?;
        writer.write_all(&value_len.to_le_bytes())?;
        writer.write_all(value)?;
    }
    
    // Flush and sync
    writer.flush()?;
    drop(writer);
    
    // Atomic rename
    std::fs::rename(temp_path, final_path)?;
    
    Ok(data.len())
}

/// Load snapshot from disk
pub fn load_snapshot(filename: &str) -> std::io::Result<Vec<(u64, Vec<u8>)>> {
    if !Path::new(filename).exists() {
        return Ok(Vec::new());
    }
    
    let file = File::open(filename)?;
    let mut reader = BufReader::with_capacity(65536, file);
    
    // Read and verify header
    let mut magic = [0u8; 9];
    reader.read_exact(&mut magic)?;
    if &magic != SNAPSHOT_MAGIC {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Invalid snapshot magic",
        ));
    }
    
    let mut version = [0u8; 1];
    reader.read_exact(&mut version)?;
    if version[0] != SNAPSHOT_VERSION {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("Unsupported snapshot version: {}", version[0]),
        ));
    }
    
    // Read count
    let mut count_bytes = [0u8; 8];
    reader.read_exact(&mut count_bytes)?;
    // SECURITY: Safe cast with overflow check for 32-bit platforms
    let count = usize::try_from(u64::from_le_bytes(count_bytes)).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "Snapshot count exceeds platform limit")
    })?;
    
    // Read key-value pairs
    let mut data = Vec::with_capacity(count);
    for _ in 0..count {
        let mut key_hash_bytes = [0u8; 8];
        reader.read_exact(&mut key_hash_bytes)?;
        let key_hash = u64::from_le_bytes(key_hash_bytes);
        
        let mut len_bytes = [0u8; 4];
        reader.read_exact(&mut len_bytes)?;
        let len = u32::from_le_bytes(len_bytes) as usize;
        
        let mut value = vec![0u8; len];
        reader.read_exact(&mut value)?;
        
        data.push((key_hash, value));
    }
    
    log::info!("Snapshot: Loaded {} keys from disk", data.len());
    Ok(data)
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_snapshot_save_load() {
        let filename = "./data/test_snapshot.fdb";
        let temp = "./data/test_snapshot.fdb.tmp";
        let data = vec![
            (12345u64, b"value1".to_vec()),
            (67890u64, b"value2".to_vec()),
        ];
        
        save_snapshot(&data, temp, filename).unwrap();
        let loaded = load_snapshot(filename).unwrap();
        
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0], (12345, b"value1".to_vec()));
        assert_eq!(loaded[1], (67890, b"value2".to_vec()));
        
        // Cleanup
        std::fs::remove_file(filename).ok();
    }
}
