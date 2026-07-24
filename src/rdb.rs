// Redis-compatible RDB (Redis Database) snapshot format
// Implements a simplified version of Redis RDB for point-in-time snapshots

use std::fs::{File, OpenOptions};
use std::io::{Write, Read, BufWriter, BufReader};
use std::path::Path;
use crate::storage::{Storage, StorageEntry, ValueType};

// RDB Format Constants
// Version 10 introduces a trailing CRC-64 (CRC-64-XZ, polynomial 0xC96C5795D7870F42, reflected)
// over every byte from the magic through the EOF marker. Version 9 wrote 8 zero bytes; on load,
// version 9 files are tolerated with a warning but their checksum is not validated.
const RDB_VERSION: u8 = 10;
const RDB_VERSION_LEGACY_NO_CRC: u8 = 9;
const RDB_MAGIC: &[u8] = b"REDIS";

// Type encoding
const RDB_TYPE_STRING: u8 = 0;
const RDB_TYPE_LIST: u8 = 1;
const RDB_TYPE_SET: u8 = 2;
const RDB_TYPE_ZSET: u8 = 3;
const RDB_TYPE_HASH: u8 = 4;
const RDB_OPCODE_EOF: u8 = 0xFF;
const RDB_OPCODE_SELECTDB: u8 = 0xFE;
const RDB_OPCODE_EXPIRETIME_MS: u8 = 0xFC;

// CRC-64-XZ table, built once at compile time.
const CRC64_TABLE: [u64; 256] = build_crc64_table();

const fn build_crc64_table() -> [u64; 256] {
    let mut table = [0u64; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u64;
        let mut j = 0;
        while j < 8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0xC96C5795D7870F42;
            } else {
                crc >>= 1;
            }
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

#[inline]
fn crc64_update(mut crc: u64, data: &[u8]) -> u64 {
    for &b in data {
        crc = CRC64_TABLE[((crc ^ b as u64) & 0xff) as usize] ^ (crc >> 8);
    }
    crc
}

// CRC-64-XZ uses init = 0xFFFFFFFFFFFFFFFF and xorout = 0xFFFFFFFFFFFFFFFF.
const CRC64_INIT: u64 = 0xFFFFFFFFFFFFFFFF;

/// Writer that accumulates a CRC-64-XZ over every byte written through it.
struct CrcWriter<'a, W: Write> {
    inner: &'a mut W,
    crc: u64,
}

impl<'a, W: Write> CrcWriter<'a, W> {
    fn new(inner: &'a mut W) -> Self {
        Self { inner, crc: CRC64_INIT }
    }
    fn checksum(&self) -> u64 {
        self.crc ^ CRC64_INIT
    }
    /// Write bytes that should NOT be included in the running checksum (the trailing checksum itself).
    fn write_raw(&mut self, data: &[u8]) -> std::io::Result<()> {
        self.inner.write_all(data)
    }
}

impl<'a, W: Write> Write for CrcWriter<'a, W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.crc = crc64_update(self.crc, &buf[..n]);
        Ok(n)
    }
    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        self.inner.write_all(buf)?;
        self.crc = crc64_update(self.crc, buf);
        Ok(())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// Reader that accumulates a CRC-64 over every byte read through it.
struct CrcReader<'a, R: Read> {
    inner: &'a mut R,
    crc: u64,
}

impl<'a, R: Read> CrcReader<'a, R> {
    fn new(inner: &'a mut R) -> Self {
        Self { inner, crc: CRC64_INIT }
    }
    fn checksum(&self) -> u64 {
        self.crc ^ CRC64_INIT
    }
    /// Read bytes that should NOT be included in the running checksum (the trailing checksum itself).
    fn read_raw_exact(&mut self, buf: &mut [u8]) -> std::io::Result<()> {
        self.inner.read_exact(buf)
    }
}

impl<'a, R: Read> Read for CrcReader<'a, R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.crc = crc64_update(self.crc, &buf[..n]);
        Ok(n)
    }
}

#[derive(Debug)]
pub enum RdbError {
    Io(std::io::Error),
    InvalidFormat(String),
}

impl From<std::io::Error> for RdbError {
    fn from(e: std::io::Error) -> Self {
        RdbError::Io(e)
    }
}

fn get_rdb_path() -> String {
    std::env::var("FENICDB_RDB_PATH").unwrap_or_else(|_| "./data/dump.rdb".to_string())
}

fn get_rdb_path_for_core(core_id: usize) -> String {
    let base = get_rdb_path();
    if core_id == 0 {
        base
    } else {
        format!("{}.core{}", base, core_id)
    }
}

/// Create an RDB snapshot synchronously (SAVE command)
/// Pass core_id to save per-core data
pub fn create_snapshot_for_core(storage: &Storage, core_id: usize) -> Result<(), RdbError> {
    let rdb_path = get_rdb_path_for_core(core_id);
    
 // Create parent directory if needed
    if let Some(parent) = Path::new(&rdb_path).parent() {
        std::fs::create_dir_all(parent)?;
    }
    
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&rdb_path)?;
    
    let mut writer = BufWriter::new(file);
    
    let count = write_snapshot_to_writer(storage, &mut writer)?;
    
    writer.flush()?;
    
    eprintln!("RDB: Snapshot created - {} keys saved to {}", count, rdb_path);
    
    Ok(())
}

/// Write RDB snapshot to any writer (used for SAVE and AOF RDB preamble).
/// Iterates EVERY non-empty database and emits a SELECTDB opcode before each one's entries.
pub fn write_snapshot_to_writer<W: Write>(storage: &Storage, writer: &mut W) -> Result<usize, RdbError> {
    let mut cw = CrcWriter::new(writer);

    // Write header: REDIS<version>
    cw.write_all(RDB_MAGIC)?;
    cw.write_all(&[RDB_VERSION])?;

    let mut count = 0;

    // Iterate every database; emit SELECTDB <db_id> before each non-empty DB's entries.
    for db_id in 0..crate::storage::NUM_DATABASES {
        if storage.db_is_empty(db_id) { continue; }
        // SELECTDB <db_id> — db_id fits in one byte (we cap at 16 < 256).
        cw.write_all(&[RDB_OPCODE_SELECTDB, db_id as u8])?;

        for (key, entry) in storage.iter_db_entries(db_id) {
        // Skip expired entries
        if entry.is_expired() {
            continue;
        }

        // Write TTL if present
        if let Some(expires_at) = entry.expires_at {
            cw.write_all(&[RDB_OPCODE_EXPIRETIME_MS])?;
            cw.write_all(&expires_at.to_le_bytes())?;
        }

        // Write based on value type
        match &entry.value {
            ValueType::String(value) => {
                cw.write_all(&[RDB_TYPE_STRING])?;
                write_length_prefixed(&mut cw, &key.to_le_bytes())?;
                write_length_prefixed(&mut cw, value)?;
                count += 1;
            }
            ValueType::List(list) => {
                cw.write_all(&[RDB_TYPE_LIST])?;
                write_length_prefixed(&mut cw, &key.to_le_bytes())?;

                let len = list.len() as u32;
                cw.write_all(&len.to_le_bytes())?;

                for item in list {
                    write_length_prefixed(&mut cw, item)?;
                }
                count += 1;
            }
            ValueType::Hash(hash) => {
                cw.write_all(&[RDB_TYPE_HASH])?;
                write_length_prefixed(&mut cw, &key.to_le_bytes())?;

                let len = hash.len() as u32;
                cw.write_all(&len.to_le_bytes())?;

                for (field, val) in hash {
                    write_length_prefixed(&mut cw, field)?;
                    write_length_prefixed(&mut cw, val)?;
                }
                count += 1;
            }
            ValueType::Set(set) => {
                cw.write_all(&[RDB_TYPE_SET])?;
                write_length_prefixed(&mut cw, &key.to_le_bytes())?;

                let len = set.len() as u32;
                cw.write_all(&len.to_le_bytes())?;

                for member in set {
                    write_length_prefixed(&mut cw, member)?;
                }
                count += 1;
            }
            ValueType::SortedSet(zset) => {
                cw.write_all(&[RDB_TYPE_ZSET])?;
                write_length_prefixed(&mut cw, &key.to_le_bytes())?;

                let len = zset.members.len() as u32;
                cw.write_all(&len.to_le_bytes())?;

                for (member, score) in &zset.members {
                    write_length_prefixed(&mut cw, member)?;
                    cw.write_all(&score.to_le_bytes())?;
                }
                count += 1;
            }
        }
        } // close per-db inner loop
    }

    // Write EOF marker (inside CRC)
    cw.write_all(&[RDB_OPCODE_EOF])?;

    // Snapshot CRC, then write it outside of CRC accumulation.
    let checksum = cw.checksum();
    cw.write_raw(&checksum.to_le_bytes())?;

    Ok(count)
}

/// Backward compatible version - saves core 0 data
pub fn create_snapshot(storage: &Storage) -> Result<(), RdbError> {
    create_snapshot_for_core(storage, 0)
}

/// Serialize storage to RDB format and return as bytes
/// Used by backup system to create compressed snapshots
pub fn serialize_to_rdb(storage: &Storage) -> Vec<u8> {
    let mut buffer = Vec::new();
    let _ = write_snapshot_to_writer(storage, &mut buffer);
    buffer
}

/// Load an RDB snapshot
pub fn load_snapshot(storage: &mut Storage) -> Result<usize, RdbError> {
    let rdb_path = get_rdb_path();
    load_snapshot_from_file(storage, &rdb_path)
}

/// Load RDB snapshot from specific file
pub fn load_snapshot_from_file(storage: &mut Storage, filename: &str) -> Result<usize, RdbError> {
    if !Path::new(filename).exists() {
        // Not an error, just no snapshot yet
        return Ok(0);
    }
    
    let file = File::open(filename)?;
    let mut reader = BufReader::new(file);
    
    let count = load_snapshot_from_reader(storage, &mut reader)?;
    
    // Use log crate
    log::info!("RDB: Loaded {} keys from {}", count, filename);
    
    Ok(count)
}

/// Load RDB snapshot from any reader
pub fn load_snapshot_from_reader<R: Read>(storage: &mut Storage, reader: &mut R) -> Result<usize, RdbError> {
    let mut cr = CrcReader::new(reader);

    // Read and verify header
    let mut magic = [0u8; 5];
    cr.read_exact(&mut magic)?;
    if &magic != RDB_MAGIC {
        return Err(RdbError::InvalidFormat("Invalid RDB magic".into()));
    }

    let mut version = [0u8];
    cr.read_exact(&mut version)?;

    let validate_crc = match version[0] {
        RDB_VERSION => true,
        RDB_VERSION_LEGACY_NO_CRC => {
            log::warn!("RDB: Legacy v{} snapshot — checksum not validated", version[0]);
            false
        }
        v => {
            return Err(RdbError::InvalidFormat(format!("Unsupported RDB version: {}", v)));
        }
    };

    log::info!("RDB: Loading snapshot (version {})", version[0]);

    let mut count = 0;
    let mut current_expires_at: Option<u64> = None;

    loop {
        let mut opcode = [0u8];
        if cr.read_exact(&mut opcode).is_err() {
            break;
        }

        match opcode[0] {
            RDB_OPCODE_EOF => {
                // EOF byte itself is part of the CRC. Snapshot CRC now.
                let computed = cr.checksum();
                let mut stored = [0u8; 8];
                if cr.read_raw_exact(&mut stored).is_err() {
                    if validate_crc {
                        return Err(RdbError::InvalidFormat("Missing trailing checksum".into()));
                    } else {
                        log::warn!("RDB: legacy snapshot missing trailing checksum");
                    }
                    break;
                }
                let stored_crc = u64::from_le_bytes(stored);
                if validate_crc && stored_crc != computed {
                    return Err(RdbError::InvalidFormat(format!(
                        "RDB checksum mismatch (stored {:#018x}, computed {:#018x})",
                        stored_crc, computed
                    )));
                }
                break;
            }
            RDB_OPCODE_SELECTDB => {
                let mut db_buf = [0u8];
                cr.read_exact(&mut db_buf)?;
                let db_id = db_buf[0] as usize;
                // Switch the loader-side current_db so subsequent set/rpush/etc. land
                // in the right database. select_db returns false if out of range.
                if !storage.select_db(db_id) {
                    return Err(RdbError::InvalidFormat(format!("RDB SELECTDB out of range: {}", db_id)));
                }
            }
            RDB_OPCODE_EXPIRETIME_MS => {
                let mut expires_bytes = [0u8; 8];
                cr.read_exact(&mut expires_bytes)?;
                current_expires_at = Some(u64::from_le_bytes(expires_bytes));
            }
            RDB_TYPE_STRING => {
                let key_bytes = read_length_prefixed(&mut cr)?;
                if key_bytes.len() != 8 {
                    return Err(RdbError::InvalidFormat("Invalid key length".into()));
                }
                let key = u64::from_le_bytes(key_bytes.try_into().unwrap());
                let value = read_length_prefixed(&mut cr)?;
                if let Some(expires_at) = current_expires_at {
                    storage.set_with_ttl(key, value, expires_at);
                    current_expires_at = None;
                } else {
                    storage.set(key, value);
                }
                count += 1;
            }
            RDB_TYPE_LIST => {
                let key_bytes = read_length_prefixed(&mut cr)?;
                if key_bytes.len() != 8 {
                    return Err(RdbError::InvalidFormat("Invalid key length".into()));
                }
                let key = u64::from_le_bytes(key_bytes.try_into().unwrap());
                let len = read_collection_count(&mut cr)?;
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    items.push(read_length_prefixed(&mut cr)?);
                }
                storage.rpush(key, items);
                count += 1;
            }
            RDB_TYPE_HASH => {
                let key_bytes = read_length_prefixed(&mut cr)?;
                if key_bytes.len() != 8 {
                    return Err(RdbError::InvalidFormat("Invalid key length".into()));
                }
                let key = u64::from_le_bytes(key_bytes.try_into().unwrap());
                let len = read_collection_count(&mut cr)?;
                let mut fields = Vec::with_capacity(len);
                for _ in 0..len {
                    let field = read_length_prefixed(&mut cr)?;
                    let value = read_length_prefixed(&mut cr)?;
                    fields.push((field, value));
                }
                storage.hset(key, fields);
                count += 1;
            }
            RDB_TYPE_SET => {
                let key_bytes = read_length_prefixed(&mut cr)?;
                if key_bytes.len() != 8 {
                    return Err(RdbError::InvalidFormat("Invalid key length".into()));
                }
                let key = u64::from_le_bytes(key_bytes.try_into().unwrap());
                let len = read_collection_count(&mut cr)?;
                let mut members = Vec::with_capacity(len);
                for _ in 0..len {
                    members.push(read_length_prefixed(&mut cr)?);
                }
                storage.sadd(key, members);
                count += 1;
            }
            RDB_TYPE_ZSET => {
                let key_bytes = read_length_prefixed(&mut cr)?;
                if key_bytes.len() != 8 {
                    return Err(RdbError::InvalidFormat("Invalid key length".into()));
                }
                let key = u64::from_le_bytes(key_bytes.try_into().unwrap());
                let len = read_collection_count(&mut cr)?;
                let mut members = Vec::with_capacity(len);
                for _ in 0..len {
                    let member = read_length_prefixed(&mut cr)?;
                    let mut score_bytes = [0u8; 8];
                    cr.read_exact(&mut score_bytes)?;
                    let score = f64::from_le_bytes(score_bytes);
                    members.push((score, member));
                }
                storage.zadd(key, members);
                count += 1;
            }
            _ => {
                return Err(RdbError::InvalidFormat(format!("Unknown opcode: 0x{:02X}", opcode[0])));
            }
        }
    }

    Ok(count)
}

/// Create snapshot in background (BGSAVE command). Multi-DB aware.
pub fn create_snapshot_background(storage: &Storage, filename: String) {
    // Snapshot every DB's contents. Outer Vec is per-db (db_id, Vec<(key, entry)>).
    let snapshot: Vec<(usize, Vec<(u64, StorageEntry)>)> = (0..crate::storage::NUM_DATABASES)
        .filter(|&db| !storage.db_is_empty(db))
        .map(|db| {
            let entries: Vec<(u64, StorageEntry)> = storage.iter_db_entries(db)
                .map(|(k, e)| (k, e.clone()))
                .collect();
            (db, entries)
        })
        .collect();
    
    // Use log crate instead of eprintln
    log::info!("RDB: Background save started - {} keys (target: {})", snapshot.len(), filename);
    
    std::thread::spawn(move || {
        let rdb_path = filename;
        let temp_path = format!("{}.tmp", rdb_path);
        
        // Create parent directory
        if let Some(parent) = Path::new(&temp_path).parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        
        let file = match OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&temp_path)
        {
            Ok(f) => f,
            Err(e) => {
                eprintln!("RDB: Failed to create temp file: {}", e);
                return;
            }
        };
        
        let mut writer = BufWriter::new(file);
        let mut cw = CrcWriter::new(&mut writer);

        // Write header
        if cw.write_all(RDB_MAGIC).is_err() {
            eprintln!("RDB: Write error");
            return;
        }
        cw.write_all(&[RDB_VERSION]).ok();

        let mut saved = 0;

        for (db_id, entries) in &snapshot {
            // Emit SELECTDB <db_id> before each non-empty DB's entries.
            cw.write_all(&[RDB_OPCODE_SELECTDB, *db_id as u8]).ok();
        for (key, entry) in entries {
            if entry.is_expired() {
                continue;
            }
            let key = *key;
            let entry = entry;

            if let Some(expires_at) = entry.expires_at {
                cw.write_all(&[RDB_OPCODE_EXPIRETIME_MS]).ok();
                cw.write_all(&expires_at.to_le_bytes()).ok();
            }

            match &entry.value {
                ValueType::String(value) => {
                    cw.write_all(&[RDB_TYPE_STRING]).ok();
                    write_length_prefixed(&mut cw, &key.to_le_bytes()).ok();
                    write_length_prefixed(&mut cw, value).ok();
                    saved += 1;
                }
                ValueType::List(list) => {
                    cw.write_all(&[RDB_TYPE_LIST]).ok();
                    write_length_prefixed(&mut cw, &key.to_le_bytes()).ok();
                    cw.write_all(&(list.len() as u32).to_le_bytes()).ok();
                    for item in list {
                        write_length_prefixed(&mut cw, item).ok();
                    }
                    saved += 1;
                }
                ValueType::Hash(hash) => {
                    cw.write_all(&[RDB_TYPE_HASH]).ok();
                    write_length_prefixed(&mut cw, &key.to_le_bytes()).ok();
                    cw.write_all(&(hash.len() as u32).to_le_bytes()).ok();
                    for (field, val) in hash {
                        write_length_prefixed(&mut cw, field).ok();
                        write_length_prefixed(&mut cw, val).ok();
                    }
                    saved += 1;
                }
                ValueType::Set(set) => {
                    cw.write_all(&[RDB_TYPE_SET]).ok();
                    write_length_prefixed(&mut cw, &key.to_le_bytes()).ok();
                    cw.write_all(&(set.len() as u32).to_le_bytes()).ok();
                    for member in set {
                        write_length_prefixed(&mut cw, member).ok();
                    }
                    saved += 1;
                }
                ValueType::SortedSet(zset) => {
                    cw.write_all(&[RDB_TYPE_ZSET]).ok();
                    write_length_prefixed(&mut cw, &key.to_le_bytes()).ok();
                    cw.write_all(&(zset.members.len() as u32).to_le_bytes()).ok();
                    for (member, score) in &zset.members {
                        write_length_prefixed(&mut cw, member).ok();
                        cw.write_all(&score.to_le_bytes()).ok();
                    }
                    saved += 1;
                }
            }
        }
        }  // close per-db outer loop

        // EOF marker + real CRC trailer
        cw.write_all(&[RDB_OPCODE_EOF]).ok();
        let checksum = cw.checksum();
        cw.write_raw(&checksum.to_le_bytes()).ok();
        writer.flush().ok();
        
        // Atomic rename
        if let Err(e) = std::fs::rename(&temp_path, &rdb_path) {
            eprintln!("RDB: Failed to rename: {}", e);
            std::fs::remove_file(&temp_path).ok();
            return;
        }
        
        eprintln!("RDB: Background save completed - {} keys saved", saved);
    });
}

// Helper: Write length-prefixed byte array
fn write_length_prefixed<W: Write>(writer: &mut W, data: &[u8]) -> std::io::Result<()> {
    let len = data.len() as u32;
    writer.write_all(&len.to_le_bytes())?;
    writer.write_all(data)?;
    Ok(())
}

// Helper: Read length-prefixed byte array with enhanced overflow protection
fn read_length_prefixed<R: Read>(reader: &mut R) -> Result<Vec<u8>, RdbError> {
    let mut len_bytes = [0u8; 4];
    reader.read_exact(&mut len_bytes)?;
    let len = u32::from_le_bytes(len_bytes) as usize;
    
    // Multi-tier overflow protection
    const MAX_VALUE_SIZE: usize = 512 * 1024 * 1024; // 512MB per value
    const MAX_COLLECTION_SIZE: usize = 100_000; // 100K items per collection
    
    if len > MAX_VALUE_SIZE {
        return Err(RdbError::InvalidFormat(
            format!("Value too large: {} bytes (max {})", len, MAX_VALUE_SIZE)
        ));
    }
    
    // Additional protection: detect unreasonable sizes
    if len > 0 && len < 1_000_000_000 {
        // Reasonable size, allocate
        let mut data = vec![0u8; len];
        reader.read_exact(&mut data)?;
        Ok(data)
    } else if len == 0 {
        // Empty value is valid
        Ok(vec![])
    } else {
        // Suspiciously large
        Err(RdbError::InvalidFormat("Unreasonable value size detected".into()))
    }
}

// Additional helper: Read collection count with overflow protection
fn read_collection_count<R: Read>(reader: &mut R) -> Result<usize, RdbError> {
    let mut len_bytes = [0u8; 4];
    reader.read_exact(&mut len_bytes)?;
    let len = u32::from_le_bytes(len_bytes) as usize;
    
    const MAX_COLLECTION_SIZE: usize = 10_000_000; // 10M items max per collection

    if len > MAX_COLLECTION_SIZE {
        return Err(RdbError::InvalidFormat(
            format!("Collection too large: {} items (max {})", len, MAX_COLLECTION_SIZE)
        ));
    }

    Ok(len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn crc64_known_vectors() {
        // CRC-64-XZ of "123456789" is 0x995dc9bbdf1939fa with init=!0 and xorout=!0.
        let crc = crc64_update(CRC64_INIT, b"123456789") ^ CRC64_INIT;
        assert_eq!(crc, 0x995dc9bbdf1939fa);
        let empty = crc64_update(CRC64_INIT, b"") ^ CRC64_INIT;
        assert_eq!(empty, 0);
    }

    #[test]
    fn rdb_roundtrip_preserves_entries() {
        let mut s = Storage::new();
        s.set(1, b"alpha".to_vec());
        s.set(2, b"beta".to_vec());
        s.rpush(3, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);

        let mut buf: Vec<u8> = Vec::new();
        let count = write_snapshot_to_writer(&s, &mut buf).expect("write");
        assert_eq!(count, 3);

        let mut s2 = Storage::new();
        let mut cur = Cursor::new(&buf);
        let loaded = load_snapshot_from_reader(&mut s2, &mut cur).expect("load");
        assert_eq!(loaded, 3);
        assert_eq!(s2.get(1).map(|v| v.clone()), Some(b"alpha".to_vec()));
        assert_eq!(s2.get(2).map(|v| v.clone()), Some(b"beta".to_vec()));
        assert_eq!(s2.lrange(3, 0, -1), vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
    }

    #[test]
    fn rdb_corrupted_payload_byte_fails_checksum() {
        let mut s = Storage::new();
        s.set(42, b"hello".to_vec());

        let mut buf: Vec<u8> = Vec::new();
        write_snapshot_to_writer(&s, &mut buf).expect("write");

        // Flip a byte inside the payload (past the header, before the trailing 8-byte checksum).
        let flip_at = buf.len() / 2;
        buf[flip_at] ^= 0xFF;

        let mut s2 = Storage::new();
        let mut cur = Cursor::new(&buf);
        let result = load_snapshot_from_reader(&mut s2, &mut cur);
        assert!(result.is_err(), "corrupted RDB should fail to load");
        match result {
            Err(RdbError::InvalidFormat(msg)) => {
                assert!(
                    msg.contains("checksum") || msg.contains("Invalid") || msg.contains("Unknown"),
                    "expected a format/checksum error, got: {}",
                    msg
                );
            }
            Err(other) => panic!("expected InvalidFormat, got {:?}", other),
            Ok(_) => panic!("corrupted RDB loaded silently — bug"),
        }
    }

    #[test]
    fn rdb_legacy_v9_zero_checksum_is_tolerated() {
        // Build a synthetic v9 file by hand: REDIS + 0x09 + SELECTDB 0 + STRING entry + EOF + 8 zero bytes.
        let mut buf: Vec<u8> = Vec::new();
        buf.extend_from_slice(RDB_MAGIC);
        buf.push(RDB_VERSION_LEGACY_NO_CRC);
        buf.extend_from_slice(&[RDB_OPCODE_SELECTDB, 0]);
        buf.push(RDB_TYPE_STRING);
        // key (length-prefixed 8 bytes)
        let key: u64 = 7;
        buf.extend_from_slice(&(8u32).to_le_bytes());
        buf.extend_from_slice(&key.to_le_bytes());
        // value
        let val = b"legacy";
        buf.extend_from_slice(&(val.len() as u32).to_le_bytes());
        buf.extend_from_slice(val);
        // EOF + zero checksum (legacy format)
        buf.push(RDB_OPCODE_EOF);
        buf.extend_from_slice(&[0u8; 8]);

        let mut s = Storage::new();
        let mut cur = Cursor::new(&buf);
        let loaded = load_snapshot_from_reader(&mut s, &mut cur)
            .expect("legacy v9 with zero checksum should load with a warning");
        assert_eq!(loaded, 1);
        assert_eq!(s.get(7).map(|v| v.clone()), Some(val.to_vec()));
    }
}
