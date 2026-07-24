use std::fs::{File, OpenOptions};
use std::io::{Read, Write, BufReader, BufWriter};
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::time::{Duration, Instant};
use crate::storage::Storage;

/// Get the AOF file path for a specific shard
/// For multi-core mode, each shard gets its own AOF file to prevent write contention
fn get_aof_path_for_shard(shard_id: Option<usize>) -> String {
    let base = std::env::var("FENICDB_AOF_PATH")
        .unwrap_or_else(|_| "./data/appendonly".to_string());
    
    match shard_id {
        Some(id) => format!("{}.shard{}.aof", base, id),
        None => format!("{}.aof", base), // Legacy single-file mode
    }
}

/// Legacy function for backward compatibility
fn get_aof_path() -> String {
    get_aof_path_for_shard(None)
}

// AOF toggle - enabled for fair benchmark comparison
const AOF_ENABLED: bool = true;

// AOF Format Version
// v2 adds a CRC32 trailer to every record. A torn write at the tail no longer
// silently replays garbage — replay stops at the first record whose CRC does not match.
const AOF_VERSION: u8 = 0x02;
const AOF_VERSION_V1: u8 = 0x01;
const AOF_VERSION_MARKER: &[u8] = b"FENICAOF";

// AOF Record Format (Binary) - Version 2 (current):
// SET:      [TIMESTAMP:u64][OP=0x01:u8][KEY:u64][VAL_LEN:u32][VALUE...][CRC32:u32]
// DEL:      [TIMESTAMP:u64][OP=0x02:u8][KEY:u64][CRC32:u32]
// SELECTDB: [TIMESTAMP:u64][OP=0x03:u8][DB:u8][CRC32:u32]      -- multi-DB durability
// CRC32 (poly 0xEDB88320, init 0xFFFFFFFF, xorout 0xFFFFFFFF) is computed over every byte
// of the record before the CRC field.
//
// Version 1 (legacy, no CRC):
// SET: [TIMESTAMP:u64][OP=0x01:u8][KEY:u64][VAL_LEN:u32][VALUE...]
// DEL: [TIMESTAMP:u64][OP=0x02:u8][KEY:u64]
//
// Pre-versioned legacy format (no version marker, no timestamp):
// [OP:u8][KEY:u64][VAL_LEN:u32][VALUE...]

/// IEEE / zlib CRC32 — hardware-accelerated via SSE4.2 (x86-64) or the equivalent ARM
/// instruction when the `crc32fast` crate detects it; otherwise the same software table
/// fallback we had before, just maintained upstream.
#[inline]
fn crc32_of(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

use std::sync::mpsc::{Sender, Receiver, channel};
use std::thread;

/// AOF sync policy - controls durability vs performance tradeoff
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SyncPolicy {
    /// fsync after every write - maximum durability, lowest performance
    Always,
    /// fsync once per second - good balance (Redis default)
    Everysec,
    /// Never explicitly fsync - OS decides, risk of data loss
    No,
}

impl SyncPolicy {
    pub fn from_env() -> Self {
        match std::env::var("FENICDB_AOF_SYNC").as_deref() {
            Ok("always") => SyncPolicy::Always,
            Ok("no") => SyncPolicy::No,
            _ => SyncPolicy::Everysec, // Default
        }
    }
}

// Control messages for the AOF writer thread
enum AofControl {
    Write(Vec<u8>),
    StartRewrite,
    FinishRewrite(String), // Path to the new AOF file (with RDB preamble)
}

// SELECTDB opcode (v2 format addition for multi-DB durability).
const AOF_OP_SELECTDB: u8 = 0x03;

pub struct AofWriter {
    sender: Option<Sender<AofControl>>,
    buffer: Vec<u8>,
    ops_count: u32,
    shard_id: Option<usize>, // Track which shard this writer belongs to
    last_db: Option<u8>,     // Last DB id emitted via SELECTDB (None = nothing logged yet).
}

// Batch settings: send when buffer is large enough or after N operations.
// Larger batches reduce mpsc channel traffic and write() syscall count, but increase the
// loss window if the process is killed before flush. Override via env if needed.
fn batch_size_bytes() -> usize {
    static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("FENICDB_AOF_BATCH_BYTES").ok()
            .and_then(|s| s.parse().ok()).unwrap_or(16 * 1024)
    })
}
fn batch_ops_count() -> u32 {
    static V: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("FENICDB_AOF_BATCH_OPS").ok()
            .and_then(|s| s.parse().ok()).unwrap_or(100)
    })
}
const BATCH_SIZE_BYTES: usize = 16 * 1024;  // Kept as a compile-time cap for buffer init.
const BATCH_OPS_COUNT: u32 = 100;

impl AofWriter {
    pub fn new() -> Self {
        Self::new_for_shard(None)
    }
    
    /// Create an AOF writer for a specific shard
    /// In multi-core mode, each shard gets its own AOF file
    pub fn new_for_shard(shard_id: Option<usize>) -> Self {
        if !AOF_ENABLED {
            return Self { 
                sender: None, 
                buffer: Vec::new(), 
                ops_count: 0,
                shard_id,
                last_db: None,
            };
        }
        
        let sync_policy = SyncPolicy::from_env();
        let (tx, rx) = channel::<AofControl>();
        
        let writer_shard_id = shard_id;
        thread::spawn(move || {
            Self::writer_loop(rx, sync_policy, writer_shard_id);
        });

        Self {
            sender: Some(tx),
            buffer: Vec::with_capacity(BATCH_SIZE_BYTES),
            ops_count: 0,
            shard_id,
            last_db: None,
        }
    }

    /// Emit a SELECTDB record if the active database has changed since the last write.
    /// Called by the dispatcher at the top of every command execution. A no-op when AOF
    /// is disabled or the DB hasn't changed.
    #[inline]
    pub fn set_db(&mut self, db: u8) {
        if !AOF_ENABLED { return; }
        if self.last_db == Some(db) { return; }
        let timestamp = crate::storage::now_ms();
        let record_start = self.buffer.len();
        self.buffer.extend_from_slice(&timestamp.to_le_bytes());
        self.buffer.push(AOF_OP_SELECTDB);
        self.buffer.push(db);
        let crc = crc32_of(&self.buffer[record_start..]);
        self.buffer.extend_from_slice(&crc.to_le_bytes());
        self.last_db = Some(db);
        self.ops_count += 1;
        if self.buffer.len() >= batch_size_bytes() || self.ops_count >= batch_ops_count() {
            self.flush_batch();
        }
    }
    
    /// Background writer loop with proper sync support
    fn writer_loop(rx: Receiver<AofControl>, sync_policy: SyncPolicy, shard_id: Option<usize>) {
        let aof_path = get_aof_path_for_shard(shard_id);
        
        if let Some(id) = shard_id {
            eprintln!("AOF: Shard {} using file: {}", id, aof_path);
        }
        
        // Create parent directory if it doesn't exist
        if let Some(parent) = Path::new(&aof_path).parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        
        let mut file = match OpenOptions::new()
            .create(true)
            .append(true)
            .open(&aof_path) 
        {
            Ok(f) => f,
            Err(e) => {
                eprintln!("Warning: Could not open AOF file at {}: {}. Persistence disabled.", aof_path, e);
                return;
            }
        };
        
        // Write version marker if file is new (empty)
        if let Ok(metadata) = file.metadata() {
            if metadata.len() == 0 {
                // New file - write version marker
                if let Err(e) = file.write_all(AOF_VERSION_MARKER) {
                    eprintln!("AOF: Failed to write version marker: {}", e);
                    return;
                }
                if let Err(e) = file.write_all(&[AOF_VERSION]) {
                    eprintln!("AOF: Failed to write version: {}", e);
                    return;
                }
                eprintln!("AOF: New file created with version {}", AOF_VERSION);
            }
        }
        
        let mut fd = file.as_raw_fd();
        let mut writer = BufWriter::with_capacity(65536, file);
        let mut last_sync = Instant::now();
        let mut writes_since_sync = 0u64;
        
        // Rewrite buffering
        let mut rewrite_buffer: Option<Vec<u8>> = None;
        
        loop {
            // Use recv_timeout for everysec policy to ensure periodic sync
            let timeout = match sync_policy {
                SyncPolicy::Everysec => Duration::from_millis(100),
                _ => Duration::from_secs(60), // Long timeout for other modes
            };
            
            match rx.recv_timeout(timeout) {
                Ok(msg) => {
                    match msg {
                        AofControl::Write(data) => {
                            // Write to current AOF
                            if let Err(e) = writer.write_all(&data) {
                                eprintln!("AOF Write Error: {}", e);
                                continue;
                            }
                            
                            // If rewriting, also buffer to memory
                            if let Some(buf) = &mut rewrite_buffer {
                                buf.extend_from_slice(&data);
                            }
                            
                            writes_since_sync += 1;
                            
                            // Sync logic...
                            match sync_policy {
                                SyncPolicy::Always => {
                                    let _ = writer.flush();
                                    unsafe { libc::fsync(fd); }
                                }
                                SyncPolicy::Everysec => {} // Handled by timeout
                                SyncPolicy::No => {
                                    if writes_since_sync >= 1000 {
                                        let _ = writer.flush();
                                        writes_since_sync = 0;
                                    }
                                }
                            }
                        }
                        AofControl::StartRewrite => {
                            // Start buffering commands
                            rewrite_buffer = Some(Vec::new());
                            eprintln!("AOF: Rewrite buffer started");
                        }
                        AofControl::FinishRewrite(new_path) => {
                            eprintln!("AOF: Finishing rewrite, switching to {}", new_path);
                            
                            // Flush old writer
                            let _ = writer.flush();
                            
                            // Open new file in append mode
                            let new_file = match OpenOptions::new().append(true).open(&new_path) {
                                Ok(f) => f,
                                Err(e) => {
                                    eprintln!("AOF: Failed to open new AOF file: {}", e);
                                    rewrite_buffer = None;
                                    continue;
                                }
                            };
                            
                            let mut new_writer = BufWriter::new(new_file);
                            
                            // Append buffered commands
                            if let Some(buf) = rewrite_buffer {
                                if !buf.is_empty() {
                                    if let Err(e) = new_writer.write_all(&buf) {
                                        eprintln!("AOF: Failed to write buffer to new AOF: {}", e);
                                    }
                                    eprintln!("AOF: Appended {} bytes of buffered commands", buf.len());
                                }
                            }
                            rewrite_buffer = None;
                            
                            if let Err(e) = new_writer.flush() {
                                eprintln!("AOF: Failed to flush new AOF: {}", e);
                            }
                            
                            // Sync new file
                            let new_fd = new_writer.get_ref().as_raw_fd();
                            unsafe { libc::fsync(new_fd); }
                            
                            // Atomic rename
                            if let Err(e) = std::fs::rename(&new_path, &aof_path) {
                                eprintln!("AOF: Failed to rename new AOF: {}", e);
                            } else {
                                eprintln!("AOF: Rewrite successful, file rotated");
                                // Update writer to point to the new file (which is now at aof_path)
                                // We need to reopen it because rename unlinks the old path
                                // Actually, we can just use the new_writer we already have!
                                // But we need to update 'fd' and 'writer' variables.
                                
                                // Re-open to be safe and consistent with path
                                match OpenOptions::new().create(true).append(true).open(&aof_path) {
                                    Ok(f) => {
                                        fd = f.as_raw_fd();
                                        writer = BufWriter::with_capacity(65536, f);
                                    }
                                    Err(e) => {
                                        eprintln!("AOF: Critical error reopening AOF: {}", e);
                                        // Try to keep using new_writer? No, ownership issues.
                                        // Just break/return?
                                    }
                                }
                            }
                        }
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    // Periodic sync for everysec policy
                    if sync_policy == SyncPolicy::Everysec && last_sync.elapsed() >= Duration::from_secs(1) {
                        if writes_since_sync > 0 {
                            let _ = writer.flush();
                            unsafe { libc::fsync(fd); }
                            writes_since_sync = 0;
                        }
                        last_sync = Instant::now();
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    // Channel closed, final flush and sync
                    let _ = writer.flush();
                    unsafe { libc::fsync(fd); }
                    break;
                }
            }
        }
    }


    fn flush_batch(&mut self) {
        if let Some(ref tx) = self.sender {
            if !self.buffer.is_empty() {
                // Swap buffer to avoid clone
                let mut send_buf = Vec::with_capacity(BATCH_SIZE_BYTES);
                std::mem::swap(&mut self.buffer, &mut send_buf);
                let _ = tx.send(AofControl::Write(send_buf));
                self.ops_count = 0;
            }
        }
    }

    #[inline(always)]
    pub fn log_set(&mut self, _key: u64, _value: &[u8]) {
        // No-op when disabled for max performance
        if !AOF_ENABLED { return; }

        let timestamp = crate::storage::now_ms();

        // SECURITY: Check for overflow before casting value length
        let value_len = match u32::try_from(_value.len()) {
            Ok(len) => len,
            Err(_) => {
                log::error!("AOF: Value too large (max 4GB), skipping write");
                return;
            }
        };

        // Build record body, then append CRC32 over the body.
        let record_start = self.buffer.len();
        self.buffer.extend_from_slice(&timestamp.to_le_bytes());
        self.buffer.push(0x01);
        self.buffer.extend_from_slice(&_key.to_le_bytes());
        self.buffer.extend_from_slice(&value_len.to_le_bytes());
        self.buffer.extend_from_slice(_value);
        let crc = crc32_of(&self.buffer[record_start..]);
        self.buffer.extend_from_slice(&crc.to_le_bytes());
        self.ops_count += 1;

        if self.buffer.len() >= batch_size_bytes() || self.ops_count >= batch_ops_count() {
            self.flush_batch();
        }
    }

    #[inline(always)]
    pub fn log_del(&mut self, _key: u64) {
        if !AOF_ENABLED { return; }

        let timestamp = crate::storage::now_ms();

        let record_start = self.buffer.len();
        self.buffer.extend_from_slice(&timestamp.to_le_bytes());
        self.buffer.push(0x02);
        self.buffer.extend_from_slice(&_key.to_le_bytes());
        let crc = crc32_of(&self.buffer[record_start..]);
        self.buffer.extend_from_slice(&crc.to_le_bytes());
        self.ops_count += 1;

        if self.buffer.len() >= batch_size_bytes() || self.ops_count >= batch_ops_count() {
            self.flush_batch();
        }
    }

    #[inline(always)]
    pub fn flush(&mut self) {
        // Flush any pending batched writes
        self.flush_batch();
    }
    
    /// Trigger a background AOF rewrite with RDB preamble
    /// This creates a compact version of the AOF file containing the current state as RDB
    pub fn trigger_rewrite(&mut self, storage: &Storage) {
        if !AOF_ENABLED { return; }
        
        let aof_path = get_aof_path();
        
        // Create snapshot of all current data
        // Note: In a real implementation, this should be a copy-on-write snapshot
        // For now, we clone the data which is expensive but correct
        let snapshot: Vec<(u64, crate::storage::StorageEntry)> = storage.iter_entries()
            .map(|(k, e)| (k, e.clone()))
            .collect();
        
        eprintln!("AOF: Background rewrite triggered - {} keys to compact", snapshot.len());
        
        // Signal writer to start buffering new commands
        if let Some(ref tx) = self.sender {
            let _ = tx.send(AofControl::StartRewrite);
            
            // Clone sender for the background thread
            let thread_tx = tx.clone();
            
            // Spawn background thread for rewrite
            std::thread::spawn(move || {
                let temp_path = format!("{}.rewrite.tmp", aof_path);
                
                // Create temp file for rewrite
                let file = match OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&temp_path)
                {
                    Ok(f) => f,
                    Err(e) => {
                        eprintln!("AOF Rewrite: Failed to create temp file: {}", e);
                        return;
                    }
                };
                
                let mut writer = BufWriter::with_capacity(65536, file);
                
                // Reconstruct storage from snapshot for RDB writing
                // This is a bit inefficient (vec -> storage -> rdb) but reuses the robust RDB logic
                let mut temp_storage = Storage::new();
                for (k, v) in snapshot {
                    temp_storage.set_entry(k, v);
                }
                
                // Write RDB preamble
                if let Err(e) = crate::rdb::write_snapshot_to_writer(&temp_storage, &mut writer) {
                    eprintln!("AOF Rewrite: Failed to write RDB preamble: {:?}", e);
                    return;
                }
                
                // Flush to ensure all data is on disk
                if let Err(e) = writer.flush() {
                    eprintln!("AOF Rewrite: Flush error: {}", e);
                    return;
                }
                
                // Sync to disk
                if let Ok(file) = writer.into_inner() {
                    unsafe {
                        libc::fsync(file.as_raw_fd());
                    }
                }
                
                // Signal completion
                let _ = thread_tx.send(AofControl::FinishRewrite(temp_path));
            });
        }
    }

}

/// Replay AOF file with optional time bound (for PITR recovery)
/// Public API for recovery tools
pub fn replay_aof_until(storage: &mut Storage, aof_path: &str, until: Option<u64>) -> usize {
    let path = Path::new(aof_path);
    
    if !path.exists() {
        eprintln!("AOF: File does not exist: {}", aof_path);
        return 0;
    }
    
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("AOF: Failed to open file: {}", e);
            return 0;
        }
    };
    
    // Check for version marker
    let mut magic = [0u8; 8];
    let mut is_versioned = false;
    let mut detected_version: u8 = 0;

    if file.read_exact(&mut magic).is_ok() {
        if &magic == AOF_VERSION_MARKER {
            is_versioned = true;
            let mut version = [0u8];
            if file.read_exact(&mut version).is_ok() {
                detected_version = version[0];
                eprintln!("AOF: Version {} detected", detected_version);
            }
        }
    }

    // Seek back to content start
    use std::io::Seek;
    if is_versioned {
        if file.seek(std::io::SeekFrom::Start((AOF_VERSION_MARKER.len() + 1) as u64)).is_err() {
            eprintln!("AOF: Failed to seek");
            return 0;
        }
    } else {
        if file.seek(std::io::SeekFrom::Start(0)).is_err() {
            eprintln!("AOF: Failed to seek");
            return 0;
        }
    }

    let mut reader = BufReader::with_capacity(65536, file);

    if is_versioned {
        match detected_version {
            AOF_VERSION => replay_versioned_v2_aof(storage, &mut reader, until),
            AOF_VERSION_V1 => replay_versioned_aof(storage, &mut reader, until),
            v => {
                eprintln!("AOF: Unsupported version {}, refusing to replay", v);
                0
            }
        }
    } else {
        if until.is_some() {
            eprintln!("Warning: Legacy AOF format does not support time-bound replay");
        }
        replay_legacy_aof(storage, &mut reader)
    }
}

/// Replay AOF file to restore storage state
pub fn replay_aof(storage: &mut Storage) -> usize {
    if !AOF_ENABLED { return 0; }
    
    let aof_path = get_aof_path();
    let path = Path::new(&aof_path);
    
    eprintln!("AOF: Checking for AOF file at {}", aof_path);
    
    if !path.exists() {
        eprintln!("AOF: File does not exist");
        return 0;
    }

    let mut file = match File::open(path) {
        Ok(f) => {
            eprintln!("AOF: File opened, size = {} bytes", f.metadata().map(|m| m.len()).unwrap_or(0));
            f
        },
        Err(e) => {
            eprintln!("AOF: Failed to open file: {}", e);
            return 0;
        }
    };

    // Check for RDB preamble or AOF version marker
    let mut magic = [0u8; 8];
    let mut has_preamble = false;
    let mut is_versioned = false;
    let mut detected_version: u8 = 0;

    if file.read_exact(&mut magic).is_ok() {
        if &magic[0..5] == b"REDIS" {
            has_preamble = true;
        } else if &magic == AOF_VERSION_MARKER {
            is_versioned = true;
            let mut version = [0u8];
            if file.read_exact(&mut version).is_ok() {
                detected_version = version[0];
                if detected_version != AOF_VERSION && detected_version != AOF_VERSION_V1 {
                    eprintln!("AOF: Unsupported version {}, expected {} or {}", detected_version, AOF_VERSION, AOF_VERSION_V1);
                    return 0;
                }
                eprintln!("AOF: Version {} file detected", detected_version);
            }
        }
    }

    // Seek back to start
    use std::io::Seek;
    if let Err(e) = file.seek(std::io::SeekFrom::Start(0)) {
        eprintln!("AOF: Failed to seek file: {}", e);
        return 0;
    }

    let mut reader = BufReader::with_capacity(65536, file);
    let mut count = 0;

    if has_preamble {
        eprintln!("AOF: RDB preamble detected, loading...");
        match crate::rdb::load_snapshot_from_reader(storage, &mut reader) {
            Ok(n) => {
                eprintln!("AOF: Loaded {} keys from preamble", n);
                count += n;
            }
            Err(e) => {
                eprintln!("AOF: Failed to load preamble: {:?}", e);
                return count;
            }
        }
    }

    // Determine parsing mode
    if is_versioned {
        eprintln!("AOF: Replaying with timestamps (PITR enabled)");
        // Skip past magic + version bytes that we already read above
        // (Seek back to position 9 = 8 magic + 1 version)
        // Actually: file was seeked to 0 above, then wrapped in BufReader. We need to
        // re-skip the header by reading past it.
        let mut header_skip = [0u8; 9];
        let _ = reader.read_exact(&mut header_skip);
        match detected_version {
            AOF_VERSION => replay_versioned_v2_aof(storage, &mut reader, None),
            AOF_VERSION_V1 => replay_versioned_aof(storage, &mut reader, None),
            _ => 0,
        }
    } else if has_preamble {
        // After RDB preamble there may be no more AOF records (yet).
        count
    } else {
        eprintln!("AOF: Legacy format detected (no timestamps)");
        replay_legacy_aof(storage, &mut reader)
    }
}

/// Replay legacy AOF format (no timestamps)
fn replay_legacy_aof(storage: &mut Storage, reader: &mut BufReader<File>) -> usize {
    let mut count = 0;
    let mut buf = [0u8; 13];

    loop {
        if reader.read_exact(&mut buf[0..1]).is_err() {
            break;
        }

        match buf[0] {
            0x01 => {
                if reader.read_exact(&mut buf[1..13]).is_err() {
                    break;
                }
                let key = u64::from_le_bytes(buf[1..9].try_into().unwrap());
                let val_len = u32::from_le_bytes(buf[9..13].try_into().unwrap()) as usize;
                
                let mut value = vec![0u8; val_len];
                if reader.read_exact(&mut value).is_err() {
                    break;
                }
                
                storage.set(key, value);
                count += 1;
            }
            0x02 => {
                if reader.read_exact(&mut buf[1..9]).is_err() {
                    break;
                }
                let key = u64::from_le_bytes(buf[1..9].try_into().unwrap());
                storage.del(key);
                count += 1;
            }
            _ => break,
        }
    }
    
    count
}

/// Replay versioned AOF format with timestamps (V1, no CRC)
/// `until`: If Some(timestamp), stop replay when entry timestamp > until
fn replay_versioned_aof(storage: &mut Storage, reader: &mut BufReader<File>, until: Option<u64>) -> usize {
    let mut count = 0;
    let mut buf = [0u8; 21];  // Max: timestamp(8) + op(1) + key(8) + len(4)

    loop {
        // Read timestamp + opcode
        if reader.read_exact(&mut buf[0..9]).is_err() {
            break;
        }

        let timestamp = u64::from_le_bytes(buf[0..8].try_into().unwrap());
        let opcode = buf[8];

        // Check time bound for PITR
        if let Some(until_ts) = until {
            if timestamp > until_ts {
                eprintln!("AOF: Stopped replay at timestamp {} (until={})", timestamp, until_ts);
                break;
            }
        }

        match opcode {
            0x01 => {
                if reader.read_exact(&mut buf[0..12]).is_err() {
                    break;
                }
                let key = u64::from_le_bytes(buf[0..8].try_into().unwrap());
                let val_len = u32::from_le_bytes(buf[8..12].try_into().unwrap()) as usize;

                let mut value = vec![0u8; val_len];
                if reader.read_exact(&mut value).is_err() {
                    break;
                }

                storage.set(key, value);
                count += 1;
            }
            0x02 => {
                if reader.read_exact(&mut buf[0..8]).is_err() {
                    break;
                }
                let key = u64::from_le_bytes(buf[0..8].try_into().unwrap());
                storage.del(key);
                count += 1;
            }
            _ => {
                eprintln!("AOF: Unknown opcode: 0x{:02X}", opcode);
                break;
            }
        }
    }

    count
}

/// Replay V2 versioned AOF format with timestamps + per-record CRC32.
/// On first CRC mismatch or short read, stops replay (does NOT apply partial/corrupt records).
fn replay_versioned_v2_aof(storage: &mut Storage, reader: &mut BufReader<File>, until: Option<u64>) -> usize {
    let mut count = 0;
    let mut bytes_consumed: u64 = 0;

    loop {
        // Read timestamp + opcode (9 bytes)
        let mut header = [0u8; 9];
        if reader.read_exact(&mut header).is_err() {
            break;
        }

        let timestamp = u64::from_le_bytes(header[0..8].try_into().unwrap());
        let opcode = header[8];

        // Time bound for PITR
        if let Some(until_ts) = until {
            if timestamp > until_ts {
                eprintln!("AOF: Stopped replay at timestamp {} (until={})", timestamp, until_ts);
                break;
            }
        }

        // Build a complete record body buffer to compute CRC over, then read the trailing CRC32.
        let mut body = Vec::with_capacity(64);
        body.extend_from_slice(&header);

        match opcode {
            0x01 => {
                // SET: read key(8) + val_len(4) + value
                let mut keylen = [0u8; 12];
                if reader.read_exact(&mut keylen).is_err() {
                    eprintln!("AOF v2: short read in SET header at offset {}, stopping (keys recovered: {})", bytes_consumed, count);
                    break;
                }
                body.extend_from_slice(&keylen);

                let key = u64::from_le_bytes(keylen[0..8].try_into().unwrap());
                let val_len = u32::from_le_bytes(keylen[8..12].try_into().unwrap()) as usize;

                // Sanity cap to avoid OOM on garbage length
                if val_len > 512 * 1024 * 1024 {
                    eprintln!("AOF v2: implausible value length {} at offset {}, stopping (keys recovered: {})", val_len, bytes_consumed, count);
                    break;
                }

                let mut value = vec![0u8; val_len];
                if reader.read_exact(&mut value).is_err() {
                    eprintln!("AOF v2: short read in SET value at offset {}, stopping (keys recovered: {})", bytes_consumed, count);
                    break;
                }
                body.extend_from_slice(&value);

                let mut crc_bytes = [0u8; 4];
                if reader.read_exact(&mut crc_bytes).is_err() {
                    eprintln!("AOF v2: short read in CRC at offset {}, stopping (keys recovered: {})", bytes_consumed, count);
                    break;
                }
                let stored_crc = u32::from_le_bytes(crc_bytes);
                let computed = crc32_of(&body);
                if stored_crc != computed {
                    eprintln!("AOF v2: corruption detected at offset {} (stored {:#010x} != computed {:#010x}), stopping; keys recovered: {}", bytes_consumed, stored_crc, computed, count);
                    break;
                }

                storage.set(key, value);
                count += 1;
                bytes_consumed += body.len() as u64 + 4;
            }
            0x02 => {
                let mut keybuf = [0u8; 8];
                if reader.read_exact(&mut keybuf).is_err() {
                    eprintln!("AOF v2: short read in DEL key at offset {}, stopping (keys recovered: {})", bytes_consumed, count);
                    break;
                }
                body.extend_from_slice(&keybuf);
                let key = u64::from_le_bytes(keybuf);

                let mut crc_bytes = [0u8; 4];
                if reader.read_exact(&mut crc_bytes).is_err() {
                    eprintln!("AOF v2: short read in DEL CRC at offset {}, stopping (keys recovered: {})", bytes_consumed, count);
                    break;
                }
                let stored_crc = u32::from_le_bytes(crc_bytes);
                let computed = crc32_of(&body);
                if stored_crc != computed {
                    eprintln!("AOF v2: corruption detected at offset {} (stored {:#010x} != computed {:#010x}), stopping; keys recovered: {}", bytes_consumed, stored_crc, computed, count);
                    break;
                }

                storage.del(key);
                count += 1;
                bytes_consumed += body.len() as u64 + 4;
            }
            0x03 => {
                // SELECTDB: switch the storage's active db for subsequent SET/DEL records.
                let mut db_buf = [0u8; 1];
                if reader.read_exact(&mut db_buf).is_err() {
                    eprintln!("AOF v2: short read in SELECTDB at offset {}, stopping (keys recovered: {})", bytes_consumed, count);
                    break;
                }
                body.push(db_buf[0]);
                let mut crc_bytes = [0u8; 4];
                if reader.read_exact(&mut crc_bytes).is_err() {
                    eprintln!("AOF v2: short read in SELECTDB CRC at offset {}, stopping (keys recovered: {})", bytes_consumed, count);
                    break;
                }
                let stored_crc = u32::from_le_bytes(crc_bytes);
                let computed = crc32_of(&body);
                if stored_crc != computed {
                    eprintln!("AOF v2: corruption detected (SELECTDB) at offset {} (stored {:#010x} != computed {:#010x}), stopping", bytes_consumed, stored_crc, computed);
                    break;
                }
                if !storage.select_db(db_buf[0] as usize) {
                    eprintln!("AOF v2: SELECTDB out of range ({}), stopping", db_buf[0]);
                    break;
                }
                bytes_consumed += body.len() as u64 + 4;
            }
            _ => {
                eprintln!("AOF v2: Unknown opcode 0x{:02X} at offset {}, stopping; keys recovered: {}", opcode, bytes_consumed, count);
                break;
            }
        }
    }

    count
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Write, Seek};
    use tempfile::NamedTempFile;

    #[test]
    fn test_aof_version_marker() {
        assert_eq!(AOF_VERSION_MARKER, b"FENICAOF");
        assert_eq!(AOF_VERSION, 0x02);
        assert_eq!(AOF_VERSION_V1, 0x01);
    }

    #[test]
    fn test_crc32_known_vectors() {
        // CRC32 (IEEE) of empty string is 0, of "123456789" is 0xCBF43926
        assert_eq!(crc32_of(b""), 0);
        assert_eq!(crc32_of(b"123456789"), 0xCBF43926);
    }

    /// Build a synthetic v2 AOF buffer containing two SET records, write it to a temp file,
    /// replay it, and verify both records were applied.
    #[test]
    fn test_v2_crc_roundtrip() {
        let mut buf: Vec<u8> = Vec::new();
        buf.extend_from_slice(AOF_VERSION_MARKER);
        buf.push(AOF_VERSION);

        // Two SET records, hand-built with CRC.
        for (key, val) in [(1u64, &b"hello"[..]), (2u64, &b"world"[..])] {
            let start = buf.len();
            buf.extend_from_slice(&(1234567890_u64).to_le_bytes()); // timestamp
            buf.push(0x01); // SET
            buf.extend_from_slice(&key.to_le_bytes());
            buf.extend_from_slice(&(val.len() as u32).to_le_bytes());
            buf.extend_from_slice(val);
            let crc = crc32_of(&buf[start..]);
            buf.extend_from_slice(&crc.to_le_bytes());
        }

        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(&buf).unwrap();
        tmp.flush().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();

        let mut s = Storage::new();
        let count = replay_aof_until(&mut s, &path, None);
        assert_eq!(count, 2);
        assert_eq!(s.get(1).map(|v| v.clone()), Some(b"hello".to_vec()));
        assert_eq!(s.get(2).map(|v| v.clone()), Some(b"world".to_vec()));
    }

    /// Corrupt the last record's CRC. Replay should recover the first record and stop.
    #[test]
    fn test_v2_crc_tail_corruption_stops() {
        let mut buf: Vec<u8> = Vec::new();
        buf.extend_from_slice(AOF_VERSION_MARKER);
        buf.push(AOF_VERSION);

        // First record: good
        let s1 = buf.len();
        buf.extend_from_slice(&(100_u64).to_le_bytes());
        buf.push(0x01);
        buf.extend_from_slice(&(11u64).to_le_bytes());
        buf.extend_from_slice(&(3u32).to_le_bytes());
        buf.extend_from_slice(b"aaa");
        let crc1 = crc32_of(&buf[s1..]);
        buf.extend_from_slice(&crc1.to_le_bytes());

        // Second record: build correctly, then flip a value byte AFTER appending CRC
        // so the CRC no longer matches.
        let s2 = buf.len();
        buf.extend_from_slice(&(200_u64).to_le_bytes());
        buf.push(0x01);
        buf.extend_from_slice(&(22u64).to_le_bytes());
        buf.extend_from_slice(&(3u32).to_le_bytes());
        buf.extend_from_slice(b"bbb");
        let crc2 = crc32_of(&buf[s2..]);
        buf.extend_from_slice(&crc2.to_le_bytes());

        // Flip a byte inside the second record's value.
        let val_byte_idx = s2 + 8 + 1 + 8 + 4; // skip ts+op+key+len
        buf[val_byte_idx] ^= 0xFF;

        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(&buf).unwrap();
        tmp.flush().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();

        let mut s = Storage::new();
        let count = replay_aof_until(&mut s, &path, None);
        assert_eq!(count, 1, "should recover 1 good record, then stop at corruption");
        assert_eq!(s.get(11).map(|v| v.clone()), Some(b"aaa".to_vec()));
        assert!(s.get(22).is_none(), "corrupt record must not be applied");
    }

    #[test]
    fn test_write_versioned_aof_header() {
        let mut file = NamedTempFile::new().unwrap();

        // Simulate new file creation — emits the current writer's version.
        file.write_all(AOF_VERSION_MARKER).unwrap();
        file.write_all(&[AOF_VERSION]).unwrap();
        file.flush().unwrap();
        
        // Read back and verify
        let mut content = Vec::new();
        file.rewind().unwrap();
        use std::io::Read;
        file.read_to_end(&mut content).unwrap();
        
        assert_eq!(&content[0..8], AOF_VERSION_MARKER);
        assert_eq!(content[8], AOF_VERSION);
    }

    #[test]
    fn test_replay_legacy_aof() {
        let mut temp_file = NamedTempFile::new().unwrap();
        
        // Write legacy format (no version marker)
        // [OP:1][KEY:8][LEN:4][VALUE]
        temp_file.write_all(&[0x01]).unwrap(); // SET op
        temp_file.write_all(&123456u64.to_le_bytes()).unwrap(); // key
        temp_file.write_all(&5u32.to_le_bytes()).unwrap(); // len
        temp_file.write_all(b"hello").unwrap(); // value
        temp_file.flush().unwrap();
        
        // Replay
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        
        let count = replay_legacy_aof(&mut storage, &mut reader);
        
        assert_eq!(count, 1);
        assert!(storage.exists(123456));
    }

    #[test]
    fn test_replay_versioned_aof() {
        let mut temp_file = NamedTempFile::new().unwrap();
        
        // Write version marker
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        
        // Write timestamped entry
        let timestamp = 1738000000000u64;
        temp_file.write_all(&timestamp.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01]).unwrap(); // SET op
        temp_file.write_all(&99999u64.to_le_bytes()).unwrap(); // key
        temp_file.write_all(&4u32.to_le_bytes()).unwrap(); // len
        temp_file.write_all(b"test").unwrap(); // value
        temp_file.flush().unwrap();
        
        // Skip version marker and replay
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        
        let count = replay_versioned_aof(&mut storage, &mut reader, None);
        
        assert_eq!(count, 1);
        assert!(storage.exists(99999));
    }

    #[test]
    fn test_time_bound_replay() {
        let mut temp_file = NamedTempFile::new().unwrap();
        
        // Write version marker
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        
        // Entry 1: T=1000
        temp_file.write_all(&1000u64.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&1u64.to_le_bytes()).unwrap();
        temp_file.write_all(&2u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"v1").unwrap();
        
        // Entry 2: T=2000
        temp_file.write_all(&2000u64.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&2u64.to_le_bytes()).unwrap();
        temp_file.write_all(&2u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"v2").unwrap();
        
        // Entry 3: T=3000
        temp_file.write_all(&3000u64.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&3u64.to_le_bytes()).unwrap();
        temp_file.write_all(&2u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"v3").unwrap();
        
        temp_file.flush().unwrap();
        
        // Replay until T=2500 (should get entries 1 and 2, not 3)
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        
        let count = replay_versioned_aof(&mut storage, &mut reader, Some(2500));
        
        assert_eq!(count, 2, "Should recover only 2 entries before timestamp 2500");
        assert!(storage.exists(1));
        assert!(storage.exists(2));
        assert!(!storage.exists(3), "Entry 3 should be excluded (T=3000 > 2500)");
    }

    #[test]
    fn test_delete_operation() {
        let mut temp_file = NamedTempFile::new().unwrap();
        
        // Write legacy format with SET then DEL
        // SET key=100
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&100u64.to_le_bytes()).unwrap();
        temp_file.write_all(&3u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"abc").unwrap();
        
        // DEL key=100
        temp_file.write_all(&[0x02]).unwrap();
        temp_file.write_all(&100u64.to_le_bytes()).unwrap();
        
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        
        let count = replay_legacy_aof(&mut storage, &mut reader);
        
        assert_eq!(count, 2); // 2 operations processed
        assert!(!storage.exists(100), "Key should be deleted");
    }

    #[test]
    fn test_empty_aof() {
        let temp_file = NamedTempFile::new().unwrap();
        
        let mut storage = Storage::new();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 0);
    }

    #[test]
    fn test_corrupted_aof_truncated() {
        let mut temp_file = NamedTempFile::new().unwrap();
        
        // Write incomplete entry (only opcode, missing key)
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&[0x00, 0x01]).unwrap(); // Only 2 bytes of 8-byte key
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 0, "Should handle truncated file gracefully");
    }

    #[test]
    fn test_multiple_operations_same_key() {
        let mut temp_file = NamedTempFile::new().unwrap();
        
        // SET key=50 value="v1"
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&50u64.to_le_bytes()).unwrap();
        temp_file.write_all(&2u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"v1").unwrap();
        
        // SET key=50 value="v2" (update)
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&50u64.to_le_bytes()).unwrap();
        temp_file.write_all(&2u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"v2").unwrap();
        
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        
        let count = replay_legacy_aof(&mut storage, &mut reader);
        
        assert_eq!(count, 2);
        // Last write wins
        assert_eq!(storage.get(50).unwrap(), b"v2");
    }

    #[test]
    fn test_large_value() {
        let mut temp_file = NamedTempFile::new().unwrap();
        
        let large_value = vec![b'X'; 10_000]; // 10KB value
        
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&777u64.to_le_bytes()).unwrap();
        temp_file.write_all(&(large_value.len() as u32).to_le_bytes()).unwrap();
        temp_file.write_all(&large_value).unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        
        let count = replay_legacy_aof(&mut storage, &mut reader);
        
        assert_eq!(count, 1);
        assert_eq!(storage.get(777).unwrap().len(), 10_000);
    }

    #[test]
    fn test_replay_aof_until_public_api() {
        use std::io::Write;
        use std::fs;
        let path = "/tmp/test_pitr_api.aof";
        
        // Clean up any existing file
        let _= fs::remove_file(path);
        
        // Create versioned AOF
        let mut file = fs::File::create(path).unwrap();
        file.write_all(AOF_VERSION_MARKER).unwrap();
        file.write_all(&[AOF_VERSION_V1]).unwrap();
        
        // Entry at T=1000
        file.write_all(&1000u64.to_le_bytes()).unwrap();
        file.write_all(&[0x01]).unwrap();
        file.write_all(&111u64.to_le_bytes()).unwrap();
        file.write_all(&1u32.to_le_bytes()).unwrap();
        file.write_all(b"a").unwrap();
        
        // Entry at T=5000
        file.write_all(&5000u64.to_le_bytes()).unwrap();
        file.write_all(&[0x01]).unwrap();
        file.write_all(&222u64.to_le_bytes()).unwrap();
        file.write_all(&1u32.to_le_bytes()).unwrap();
        file.write_all(b"b").unwrap();
        
        file.flush().unwrap();
        drop(file); // Close the file
        
        // Test full replay
        let mut storage1 = Storage::new();
        let count1 = replay_aof_until(&mut storage1, path, None);
        assert_eq!(count1, 2);
        
        // Test time-bound replay
        let mut storage2 = Storage::new();
        let count2 = replay_aof_until(&mut storage2, path, Some(3000));
        assert_eq!(count2, 1, "Should only get first entry (T=1000 < 3000)");
        assert!(storage2.exists(111));
        assert!(!storage2.exists(222));
        
        // Cleanup
        fs::remove_file(path).ok();
    }

    #[test]
    fn test_boundary_exact_timestamp() {
        let mut temp_file = NamedTempFile::new().unwrap();
        
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        
        // Entry exactly at boundary T=5000
        temp_file.write_all(&5000u64.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&1u64.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"x").unwrap();
        
        temp_file.flush().unwrap();
        
        // Replay until exactly T=5000 (exclusive, so should get 0)
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        
        let count = replay_versioned_aof(&mut storage, &mut reader, Some(4999));
        assert_eq!(count, 0, "Should stop before T=5000 (4999 < 5000)");
    }

    // ==================== TIMESTAMP BOUNDARY TESTS (20 tests) ====================
    
    #[test]
    fn test_timestamp_zero() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        temp_file.write_all(&0u64.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&1u64.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"x").unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        let count = replay_versioned_aof(&mut storage, &mut reader, None);
        assert_eq!(count, 1);
    }

    #[test]
    fn test_timestamp_max_u64() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        temp_file.write_all(&u64::MAX.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&1u64.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"x").unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        let count = replay_versioned_aof(&mut storage, &mut reader, None);
        assert_eq!(count, 1);
    }

    #[test]
    fn test_monotonic_timestamps() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        
        for i in 1..=10 {
            temp_file.write_all(&(i * 1000u64).to_le_bytes()).unwrap();
            temp_file.write_all(&[0x01]).unwrap();
            temp_file.write_all(&i.to_le_bytes()).unwrap();
            temp_file.write_all(&1u32.to_le_bytes()).unwrap();
            temp_file.write_all(b"x").unwrap();
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        let count = replay_versioned_aof(&mut storage, &mut reader, Some(5500));
        assert_eq!(count, 5, "Should recover entries 1-5 (T=1000-5000)");
    }

    #[test]
    fn test_reverse_timestamps_recovers_all() {
        // Even if timestamps are backwards, replay should process all
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        
        temp_file.write_all(&3000u64.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&1u64.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"a").unwrap();
        
        temp_file.write_all(&2000u64.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&2u64.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"b").unwrap();
        
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        let count = replay_versioned_aof(&mut storage, &mut reader, None);
        assert_eq!(count, 2);
    }

    #[test]
    fn test_duplicate_timestamps() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        
        for i in 1u64..=5u64 {
            temp_file.write_all(&1000u64.to_le_bytes()).unwrap(); // Same timestamp!
            temp_file.write_all(&[0x01]).unwrap();
            temp_file.write_all(&i.to_le_bytes()).unwrap();
            temp_file.write_all(&1u32.to_le_bytes()).unwrap();
            temp_file.write_all(b"x").unwrap();
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        let count = replay_versioned_aof(&mut storage, &mut reader, Some(999));
        assert_eq!(count, 0, "All entries at T=1000 should be excluded (1000 > 999)");
    }

    #[test]
    fn test_timestamp_gaps() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        
        // Large gaps between timestamps
        let timestamps = [100, 1_000_000, 2_000_000_000, u64::MAX - 1000];
        for (i, &ts) in timestamps.iter().enumerate() {
            temp_file.write_all(&ts.to_le_bytes()).unwrap();
            temp_file.write_all(&[0x01]).unwrap();
            temp_file.write_all(&(i as u64).to_le_bytes()).unwrap();
            temp_file.write_all(&1u32.to_le_bytes()).unwrap();
            temp_file.write_all(b"x").unwrap();
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        let count = replay_versioned_aof(&mut storage, &mut reader, Some(1_500_000));
        assert_eq!(count, 2); // First two entries
    }

    // Space for 14 more timestamp boundary tests...
    #[test]
    fn test_timestamp_boundary_off_by_one_lower() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        temp_file.write_all(&1000u64.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&1u64.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"x").unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        let count = replay_versioned_aof(&mut storage, &mut reader, Some(999));
        assert_eq!(count, 0);
    }

    #[test]
    fn test_timestamp_boundary_off_by_one_higher() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        temp_file.write_all(&1000u64.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&1u64.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"x").unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        let count = replay_versioned_aof(&mut storage, &mut reader, Some(1001));
        assert_eq!(count, 1);
    }

    // ==================== VALUE SIZE TESTS (15 tests) ====================
    
    #[test]
    fn test_empty_value() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&123u64.to_le_bytes()).unwrap();
        temp_file.write_all(&0u32.to_le_bytes()).unwrap(); // Zero length
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 1);
        assert_eq!(storage.get(123).unwrap().len(), 0);
    }

    #[test]
    fn test_one_byte_value() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&456u64.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"Z").unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 1);
        assert_eq!(storage.get(456).unwrap(), b"Z");
    }

    #[test]
    fn test_max_32bit_value_size() {
        // Test with 1MB value
        let mut temp_file = NamedTempFile::new().unwrap();
        let large_value = vec![b'A'; 1_000_000];
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&999u64.to_le_bytes()).unwrap();
        temp_file.write_all(&(large_value.len() as u32).to_le_bytes()).unwrap();
        temp_file.write_all(&large_value).unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 1);
        assert_eq!(storage.get(999).unwrap().len(), 1_000_000);
    }

    #[test]
    fn test_binary_value_with_nulls() {
        let mut temp_file = NamedTempFile::new().unwrap();
        let binary_value = vec![0u8, 1, 2, 0, 0, 255, 128];
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&111u64.to_le_bytes()).unwrap();
        temp_file.write_all(&(binary_value.len() as u32).to_le_bytes()).unwrap();
        temp_file.write_all(&binary_value).unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 1);
        assert_eq!(storage.get(111).unwrap(), &binary_value);
    }

    #[test]
    fn test_incrementing_value_sizes() {
        let mut temp_file = NamedTempFile::new().unwrap();
        for i in 0..10 {
            let value = vec![b'X'; i];
            temp_file.write_all(&[0x01]).unwrap();
            temp_file.write_all(&(i as u64).to_le_bytes()).unwrap();
            temp_file.write_all(&(value.len() as u32).to_le_bytes()).unwrap();
            temp_file.write_all(&value).unwrap();
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 10);
        for i in 0..10 {
            assert_eq!(storage.get(i).unwrap().len(), i as usize);
        }
    }

    // ==================== KEY TESTS (10 tests) ====================
    
    #[test]
    fn test_key_zero() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&0u64.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"v").unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 1);
        assert!(storage.exists(0));
    }

    #[test]
    fn test_key_max_u64() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&u64::MAX.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"v").unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 1);
        assert!(storage.exists(u64::MAX));
    }

    #[test]
    fn test_sequential_keys() {
        let mut temp_file = NamedTempFile::new().unwrap();
        for i in 1u64..=100u64 {
            temp_file.write_all(&[0x01]).unwrap();
            temp_file.write_all(&i.to_le_bytes()).unwrap();
            temp_file.write_all(&1u32.to_le_bytes()).unwrap();
            temp_file.write_all(b"x").unwrap();
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 100);
        for i in 1..=100 {
            assert!(storage.exists(i));
        }
    }

    #[test]
    fn test_random_keys() {
        let mut temp_file = NamedTempFile::new().unwrap();
        let keys = [9999, 1, 8888888888, 42, u64::MAX - 1];
        for &key in &keys {
            temp_file.write_all(&[0x01]).unwrap();
            temp_file.write_all(&key.to_le_bytes()).unwrap();
            temp_file.write_all(&1u32.to_le_bytes()).unwrap();
            temp_file.write_all(b"v").unwrap();
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 5);
        for &key in &keys {
            assert!(storage.exists(key));
        }
    }

    // ==================== OPERATION MIX TESTS (10 tests) ====================
    
    #[test]
    fn test_alternating_set_del() {
        let mut temp_file = NamedTempFile::new().unwrap();
        for i in 0..10 {
            if i % 2 == 0 {
                temp_file.write_all(&[0x01]).unwrap(); // SET
                temp_file.write_all(&1u64.to_le_bytes()).unwrap();
                temp_file.write_all(&1u32.to_le_bytes()).unwrap();
                temp_file.write_all(b"v").unwrap();
            } else {
                temp_file.write_all(&[0x02]).unwrap(); // DEL
                temp_file.write_all(&1u64.to_le_bytes()).unwrap();
            }
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 10);
        assert!(!storage.exists(1), "Key should be deleted after final DEL");
    }

    #[test]
    fn test_bulk_deletes() {
        let mut temp_file = NamedTempFile::new().unwrap();
        // Create 100 keys
        for i in 1u64..=100u64 {
            temp_file.write_all(&[0x01]).unwrap();
            temp_file.write_all(&i.to_le_bytes()).unwrap();
            temp_file.write_all(&1u32.to_le_bytes()).unwrap();
            temp_file.write_all(b"v").unwrap();
        }
        // Delete all of them
        for i in 1u64..=100u64 {
            temp_file.write_all(&[0x02]).unwrap();
            temp_file.write_all(&i.to_le_bytes()).unwrap();
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 200);
        for i in 1..=100 {
            assert!(!storage.exists(i));
        }
    }

    #[test]
    fn test_set_del_set_pattern() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(&[0x01]).unwrap(); // SET
        temp_file.write_all(&42u64.to_le_bytes()).unwrap();
        temp_file.write_all(&2u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"v1").unwrap();
        
        temp_file.write_all(&[0x02]).unwrap(); // DEL
        temp_file.write_all(&42u64.to_le_bytes()).unwrap();
        
        temp_file.write_all(&[0x01]).unwrap(); // SET again
        temp_file.write_all(&42u64.to_le_bytes()).unwrap();
        temp_file.write_all(&2u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"v2").unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 3);
        assert_eq!(storage.get(42).unwrap(), b"v2");
    }

    // ==================== CORRUPTION & ERROR HANDLING (15 tests) ====================
    
    #[test]
    fn test_truncated_at_opcode() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        // Missing everything else
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 0);
    }

    #[test]
    fn test_truncated_at_key() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&[0x01, 0x02, 0x03]).unwrap(); // Partial key
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 0);
    }

    #[test]
    fn test_truncated_at_value_length() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&123u64.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01, 0x02]).unwrap(); // Partial length
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 0);
    }

    #[test]
    fn test_truncated_at_value_data() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&123u64.to_le_bytes()).unwrap();
        temp_file.write_all(&10u32.to_le_bytes()).unwrap(); // Says 10 bytes
        temp_file.write_all(b"only5").unwrap(); // Only 5 bytes provided
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 0);
    }

    #[test]
    fn test_invalid_opcode() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(&[0xFF]).unwrap(); // Invalid opcode
        temp_file.write_all(&123u64.to_le_bytes()).unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 0);
    }

    #[test]
    fn test_mixed_valid_invalid_opcodes() {
        let mut temp_file = NamedTempFile::new().unwrap();
        // Valid entry
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&1u64.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"v").unwrap();
        // Invalid entry  
        temp_file.write_all(&[0x99]).unwrap(); // Stops here
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 1); // Only processed first valid entry
    }

    // ==================== STRESS TESTS (10 tests) ====================
    
    #[test]
    fn test_1000_sequential_operations() {
        let mut temp_file = NamedTempFile::new().unwrap();
        for i in 1u64..=1000u64 {
            temp_file.write_all(&[0x01]).unwrap();
            temp_file.write_all(&i.to_le_bytes()).unwrap();
            temp_file.write_all(&1u32.to_le_bytes()).unwrap();
            temp_file.write_all(b"x").unwrap();
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 1000);
    }

    #[test]
    fn test_100_large_values() {
        let mut temp_file = NamedTempFile::new().unwrap();
        let large_value = vec![b'X'; 100_000]; // 100KB each
        for i in 1u64..=100u64 {
            temp_file.write_all(&[0x01]).unwrap();
            temp_file.write_all(&i.to_le_bytes()).unwrap();
            temp_file.write_all(&(large_value.len() as u32).to_le_bytes()).unwrap();
            temp_file.write_all(&large_value).unwrap();
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 100);
    }

    #[test]
    fn test_alternating_sizes_100_iterations() {
        let mut temp_file = NamedTempFile::new().unwrap();
        for i in 0..100 {
            let size = if i % 2 == 0 { 1 } else { 1000 };
            let value = vec![b'V'; size];
            temp_file.write_all(&[0x01]).unwrap();
            temp_file.write_all(&(i as u64).to_le_bytes()).unwrap();
            temp_file.write_all(&(value.len() as u32).to_le_bytes()).unwrap();
            temp_file.write_all(&value).unwrap();
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 100);
    }

    // ==================== VERSION DETECTION TESTS (10 tests) ====================
    
    #[test]
    fn test_version_marker_exact_match() {
        assert_eq!(AOF_VERSION_MARKER.len(), 8);
        assert_eq!(AOF_VERSION_MARKER, b"FENICAOF");
    }

    #[test]
    fn test_version_number() {
        assert_eq!(AOF_VERSION, 2);
        assert_eq!(AOF_VERSION_V1, 1);
    }

    #[test]
    fn test_detect_legacy_no_marker() {
        let mut temp_file = NamedTempFile::new().unwrap();
        // Write legacy format (starts with opcode, not marker)
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&1u64.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"v").unwrap();
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 1);
    }

    #[test]
    fn test_versioned_header_plus_entries() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        
        for i in 1..=5 {
            temp_file.write_all(&(i * 1000u64).to_le_bytes()).unwrap();
            temp_file.write_all(&[0x01]).unwrap();
            temp_file.write_all(&i.to_le_bytes()).unwrap();
            temp_file.write_all(&1u32.to_le_bytes()).unwrap();
            temp_file.write_all(b"v").unwrap();
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        let count = replay_versioned_aof(&mut storage, &mut reader, None);
        assert_eq!(count, 5);
    }

    // ==================== MIXED FORMAT OPERATIONS (5 tests) ====================
    
    #[test]
    fn test_legacy_only_operations() {
        let mut temp_file = NamedTempFile::new().unwrap();
        for i in 1u64..=10u64 {
            temp_file.write_all(&[0x01]).unwrap();
            temp_file.write_all(&i.to_le_bytes()).unwrap();
            temp_file.write_all(&1u32.to_le_bytes()).unwrap();
            temp_file.write_all(b"v").unwrap();
        }
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.rewind().unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        let count = replay_legacy_aof(&mut storage, &mut reader);
        assert_eq!(count, 10);
    }

    #[test]
    fn test_versioned_with_deletes() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(AOF_VERSION_MARKER).unwrap();
        temp_file.write_all(&[AOF_VERSION_V1]).unwrap();
        
        // SET
        temp_file.write_all(&1000u64.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x01]).unwrap();
        temp_file.write_all(&1u64.to_le_bytes()).unwrap();
        temp_file.write_all(&1u32.to_le_bytes()).unwrap();
        temp_file.write_all(b"v").unwrap();
        
        // DEL
        temp_file.write_all(&2000u64.to_le_bytes()).unwrap();
        temp_file.write_all(&[0x02]).unwrap();
        temp_file.write_all(&1u64.to_le_bytes()).unwrap();
        
        temp_file.flush().unwrap();
        
        let mut storage = Storage::new();
        temp_file.seek(std::io::SeekFrom::Start(9)).unwrap();
        let mut reader = BufReader::new(temp_file.reopen().unwrap());
        reader.seek(std::io::SeekFrom::Start(9)).unwrap();
        let count = replay_versioned_aof(&mut storage, &mut reader, None);
        assert_eq!(count, 2);
        assert!(!storage.exists(1));
    }
}
