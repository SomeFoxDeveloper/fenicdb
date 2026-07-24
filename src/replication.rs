//! Replication module for FenicDB
//! Supports master-slave replication with async sync

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::collections::VecDeque;

/// Replication role
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ReplicationRole {
    /// This node is the master (accepts writes)
    Master,
    /// This node is a slave (read-only, replicates from master)
    Slave,
    /// Standalone (no replication)
    Standalone,
}

/// Get replication role from environment
pub fn get_role() -> ReplicationRole {
    if std::env::var("FENICDB_REPLICAOF").is_ok() {
        ReplicationRole::Slave
    } else {
        ReplicationRole::Standalone  // Default is standalone, not master
    }
}

/// Get master address for slave nodes
pub fn get_master_addr() -> Option<SocketAddr> {
    std::env::var("FENICDB_REPLICAOF").ok().and_then(|s| {
        // Format: "host:port" or "host port"
        let s = s.replace(' ', ":");
        s.parse().ok()
    })
}

/// Replication offset tracking
static REPLICATION_OFFSET: AtomicU64 = AtomicU64::new(0);

/// Get current replication offset
pub fn get_offset() -> u64 {
    REPLICATION_OFFSET.load(Ordering::SeqCst)
}

/// Increment replication offset
pub fn increment_offset(bytes: u64) {
    REPLICATION_OFFSET.fetch_add(bytes, Ordering::SeqCst);
}

/// Replication backlog for partial resync
pub struct ReplicationBacklog {
    /// Circular buffer of recent commands
    buffer: VecDeque<Vec<u8>>,
    /// Max size in bytes
    max_size: usize,
    /// Current size in bytes
    current_size: usize,
    /// Starting offset of the backlog
    start_offset: u64,
}

impl ReplicationBacklog {
    pub fn new() -> Self {
        let max_size = std::env::var("FENICDB_REPL_BACKLOG_SIZE")
            .ok()
            .and_then(|s| parse_size(&s))
            .unwrap_or(1024 * 1024);  // Default 1MB
        
        Self {
            buffer: VecDeque::new(),
            max_size,
            current_size: 0,
            start_offset: 0,
        }
    }
    
    /// Public accessor for the oldest offset still in the backlog.
    pub fn start_offset_pub(&self) -> u64 { self.start_offset }

    /// Add a command to the backlog
    pub fn push(&mut self, data: Vec<u8>) {
        let len = data.len();
        self.buffer.push_back(data);
        self.current_size += len;
        
        // Trim if over max size
        while self.current_size > self.max_size && !self.buffer.is_empty() {
            if let Some(old) = self.buffer.pop_front() {
                self.current_size -= old.len();
                self.start_offset += old.len() as u64;
            }
        }
    }
    
    /// Get commands since a given offset
    pub fn get_since(&self, offset: u64) -> Option<Vec<Vec<u8>>> {
        if offset < self.start_offset {
            return None;  // Need full resync
        }
        
        let skip_bytes = (offset - self.start_offset) as usize;
        let mut skipped = 0;
        let mut result = Vec::new();
        
        for cmd in &self.buffer {
            if skipped >= skip_bytes {
                result.push(cmd.clone());
            }
            skipped += cmd.len();
        }
        
        Some(result)
    }
}

impl Default for ReplicationBacklog {
    fn default() -> Self {
        Self::new()
    }
}

/// Slave connection info (for master tracking)
#[derive(Debug, Clone)]
pub struct SlaveInfo {
    pub addr: SocketAddr,
    pub offset: u64,
    pub last_ack: std::time::Instant,
}

/// Replication state for master node
pub struct MasterReplicationState {
    /// Connected slaves
    pub slaves: Vec<SlaveInfo>,
    /// Replication backlog
    pub backlog: ReplicationBacklog,
    /// Replication ID (random ID for this master)
    pub repl_id: String,
}

impl MasterReplicationState {
    pub fn new() -> Self {
        use std::time::{SystemTime, UNIX_EPOCH};
        let ts = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let repl_id = format!("{:040x}", ts);
        
        Self {
            slaves: Vec::new(),
            backlog: ReplicationBacklog::new(),
            repl_id,
        }
    }
    
    /// Add a slave
    pub fn add_slave(&mut self, addr: SocketAddr) {
        self.slaves.push(SlaveInfo {
            addr,
            offset: 0,
            last_ack: std::time::Instant::now(),
        });
    }
    
    /// Update slave offset
    pub fn update_slave_offset(&mut self, addr: &SocketAddr, offset: u64) {
        if let Some(slave) = self.slaves.iter_mut().find(|s| &s.addr == addr) {
            slave.offset = offset;
            slave.last_ack = std::time::Instant::now();
        }
    }
    
    /// Broadcast command to all slaves
    pub fn broadcast(&mut self, cmd: &[u8]) {
        // Add to backlog
        self.backlog.push(cmd.to_vec());
        increment_offset(cmd.len() as u64);
        
        // In real implementation, would send to all connected slaves
        // This is handled by the async networking layer
    }
    
    /// Get replication info for INFO command
    pub fn get_info(&self) -> String {
        format!(
            "# Replication\r\nrole:master\r\nconnected_slaves:{}\r\nmaster_replid:{}\r\nmaster_repl_offset:{}\r\n",
            self.slaves.len(),
            self.repl_id,
            get_offset()
        )
    }
}

impl Default for MasterReplicationState {
    fn default() -> Self {
        Self::new()
    }
}

/// Replication state for slave node
pub struct SlaveReplicationState {
    /// Master address
    pub master_addr: Option<SocketAddr>,
    /// Master replication ID
    pub master_repl_id: String,
    /// Current offset
    pub offset: u64,
    /// Connection state
    pub connected: bool,
}

impl SlaveReplicationState {
    pub fn new() -> Self {
        Self {
            master_addr: get_master_addr(),
            master_repl_id: String::new(),
            offset: 0,
            connected: false,
        }
    }
    
    /// Get replication info for INFO command
    pub fn get_info(&self) -> String {
        format!(
            "# Replication\r\nrole:slave\r\nmaster_host:{}\r\nmaster_link_status:{}\r\nslave_repl_offset:{}\r\n",
            self.master_addr.map(|a| a.to_string()).unwrap_or_else(|| "none".to_string()),
            if self.connected { "up" } else { "down" },
            self.offset
        )
    }
}

impl Default for SlaveReplicationState {
    fn default() -> Self {
        Self::new()
    }
}

/// Global master replication state. Singletons are simpler than threading through every layer.
pub fn master_state() -> &'static parking_lot::RwLock<MasterReplicationState> {
    use std::sync::OnceLock;
    static STATE: OnceLock<parking_lot::RwLock<MasterReplicationState>> = OnceLock::new();
    STATE.get_or_init(|| parking_lot::RwLock::new(MasterReplicationState::new()))
}

/// Append a write command's RAW RESP bytes to the replication backlog AND fan out to any
/// currently-registered replica feed channels. Called from main.rs after every successful
/// write command.
pub fn backlog_append(raw_resp_bytes: &[u8]) {
    if raw_resp_bytes.is_empty() { return; }
    {
        let mut s = master_state().write();
        s.broadcast(raw_resp_bytes);
    }
    // Fan out to registered replica feeds. ONE allocation via Bytes::copy_from_slice,
    // then cheap clone (Arc refcount bump) per replica.
    let mut dead: Vec<u64> = Vec::new();
    {
        let feeds = replica_feeds().read();
        if !feeds.is_empty() {
            let shared = bytes::Bytes::copy_from_slice(raw_resp_bytes);
            for (id, tx) in feeds.iter() {
                if tx.send(shared.clone()).is_err() {
                    dead.push(*id);
                }
            }
        }
    }
    if !dead.is_empty() {
        let mut feeds = replica_feeds().write();
        for id in dead {
            feeds.remove(&id);
        }
    }
}

/// Per-replica feed senders. We send `bytes::Bytes` (Arc-backed ref-counted slice) rather
/// than Vec<u8> so fan-out to N replicas costs one allocation total, not N.
fn replica_feeds() -> &'static parking_lot::RwLock<std::collections::HashMap<u64, tokio::sync::mpsc::UnboundedSender<bytes::Bytes>>> {
    use std::sync::OnceLock;
    static FEEDS: OnceLock<parking_lot::RwLock<std::collections::HashMap<u64, tokio::sync::mpsc::UnboundedSender<bytes::Bytes>>>> = OnceLock::new();
    FEEDS.get_or_init(|| parking_lot::RwLock::new(std::collections::HashMap::new()))
}

/// Called by the PSYNC handler after sending FULLRESYNC + the RDB snapshot. The returned
/// receiver yields every subsequent successful-write's raw RESP bytes; the caller writes
/// them straight to the replica's socket until the connection drops.
pub fn register_replica_feed(replica_id: u64) -> tokio::sync::mpsc::UnboundedReceiver<bytes::Bytes> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    replica_feeds().write().insert(replica_id, tx);
    rx
}

/// Drop a replica's feed channel (called on disconnect). Idempotent.
pub fn drop_replica_feed(replica_id: u64) {
    replica_feeds().write().remove(&replica_id);
}

/// Number of currently-connected replicas (used by INFO replication).
pub fn connected_replicas() -> usize {
    replica_feeds().read().len()
}

/// Build a `+FULLRESYNC <repl_id> <offset>\r\n` response for PSYNC. Real streaming of the
/// RDB and follow-up backlog requires the connection to flip into "replica feed" mode —
/// not implemented in this build, but the protocol response is correct.
pub fn psync_full_resync_reply() -> String {
    let s = master_state().read();
    format!("FULLRESYNC {} {}", s.repl_id, get_offset())
}

/// Parse size string (e.g., "1mb", "1024")
fn parse_size(s: &str) -> Option<usize> {
    let s = s.trim().to_lowercase();
    if s.ends_with("mb") {
        s[..s.len()-2].trim().parse::<usize>().ok().map(|n| n * 1024 * 1024)
    } else if s.ends_with("kb") {
        s[..s.len()-2].trim().parse::<usize>().ok().map(|n| n * 1024)
    } else {
        s.parse().ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_backlog() {
        let mut backlog = ReplicationBacklog {
            buffer: VecDeque::new(),
            max_size: 100,
            current_size: 0,
            start_offset: 0,
        };
        
        backlog.push(b"SET foo bar\r\n".to_vec());
        backlog.push(b"SET baz qux\r\n".to_vec());
        
        assert!(backlog.current_size > 0);
        
        let cmds = backlog.get_since(0).unwrap();
        assert_eq!(cmds.len(), 2);
    }
}
