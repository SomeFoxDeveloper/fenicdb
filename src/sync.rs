//! Data synchronization module for FenicDB
//! Handles actual data replication between master and replicas

use std::sync::mpsc::{channel, Sender, Receiver};
use std::sync::{Arc, Mutex, RwLock};
use std::collections::HashMap;
use std::net::SocketAddr;

/// Global replication state - shared across all cores
pub struct ReplicationSync {
    /// Write commands to broadcast (master mode)
    write_buffer: Mutex<Vec<Vec<u8>>>,
    /// Replica data storage (slave mode) - receives from master
    replica_data: RwLock<HashMap<u64, Vec<u8>>>,
    /// Is this node a replica?
    is_replica: bool,
    /// Master address (if replica)
    master_addr: Option<SocketAddr>,
    /// Sync state
    sync_state: RwLock<SyncState>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SyncState {
    /// Not syncing
    Disconnected,
    /// Connecting to master
    Connecting,
    /// Doing full resync
    FullSync,
    /// Streaming updates
    Streaming,
}

impl ReplicationSync {
    pub fn new() -> Self {
        let master_addr = std::env::var("FENICDB_REPLICAOF")
            .ok()
            .and_then(|s| s.replace(' ', ":").parse().ok());
        
        Self {
            write_buffer: Mutex::new(Vec::new()),
            replica_data: RwLock::new(HashMap::new()),
            is_replica: master_addr.is_some(),
            master_addr,
            sync_state: RwLock::new(SyncState::Disconnected),
        }
    }
    
    /// Check if this is a replica node
    pub fn is_replica(&self) -> bool {
        self.is_replica
    }
    
    /// Record a write command for replication (master mode)
    pub fn record_write(&self, key_hash: u64, value: Vec<u8>, command: Vec<u8>) {
        if self.is_replica {
            return;  // Replicas don't broadcast
        }
        
        // Store in write buffer for broadcasting
        if let Ok(mut buffer) = self.write_buffer.lock() {
            buffer.push(command);
            
            // Limit buffer size
            if buffer.len() > 10000 {
                buffer.drain(0..5000);
            }
        }
    }
    
    /// Get pending writes to broadcast
    pub fn get_pending_writes(&self) -> Vec<Vec<u8>> {
        if let Ok(mut buffer) = self.write_buffer.lock() {
            std::mem::take(&mut *buffer)
        } else {
            Vec::new()
        }
    }
    
    /// Apply a replicated write (slave mode)
    pub fn apply_replicated_write(&self, key_hash: u64, value: Vec<u8>) {
        if let Ok(mut data) = self.replica_data.write() {
            data.insert(key_hash, value);
        }
    }
    
    /// Get replicated data (slave mode)
    pub fn get_replicated(&self, key_hash: u64) -> Option<Vec<u8>> {
        if let Ok(data) = self.replica_data.read() {
            data.get(&key_hash).cloned()
        } else {
            None
        }
    }
    
    /// Get sync state
    pub fn get_sync_state(&self) -> SyncState {
        *self.sync_state.read().unwrap_or_else(|_| {
            panic!("sync state lock poisoned")
        })
    }
    
    /// Set sync state
    pub fn set_sync_state(&self, state: SyncState) {
        if let Ok(mut s) = self.sync_state.write() {
            *s = state;
        }
    }
    
    /// Serialize current data for full sync
    pub fn serialize_all_data(&self) -> Vec<u8> {
        // Format: [count:u32][key_hash:u64][len:u32][value]...
        let mut result = Vec::new();
        
        if let Ok(data) = self.replica_data.read() {
            let count = data.len() as u32;
            result.extend_from_slice(&count.to_le_bytes());
            
            for (key_hash, value) in data.iter() {
                result.extend_from_slice(&key_hash.to_le_bytes());
                result.extend_from_slice(&(value.len() as u32).to_le_bytes());
                result.extend_from_slice(value);
            }
        }
        
        result
    }
    
    /// Deserialize and apply full sync data
    pub fn apply_full_sync(&self, data: &[u8]) -> Result<usize, &'static str> {
        if data.len() < 4 {
            return Err("data too short");
        }
        
        let count = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
        let mut offset = 4;
        let mut applied = 0;
        
        if let Ok(mut storage) = self.replica_data.write() {
            for _ in 0..count {
                if offset + 12 > data.len() {
                    break;
                }
                
                let key_hash = u64::from_le_bytes([
                    data[offset], data[offset+1], data[offset+2], data[offset+3],
                    data[offset+4], data[offset+5], data[offset+6], data[offset+7],
                ]);
                offset += 8;
                
                let value_len = u32::from_le_bytes([
                    data[offset], data[offset+1], data[offset+2], data[offset+3],
                ]) as usize;
                offset += 4;
                
                if offset + value_len > data.len() {
                    break;
                }
                
                let value = data[offset..offset+value_len].to_vec();
                offset += value_len;
                
                storage.insert(key_hash, value);
                applied += 1;
            }
        }
        
        Ok(applied)
    }
}

impl Default for ReplicationSync {
    fn default() -> Self {
        Self::new()
    }
}

/// Global sync instance
static SYNC: std::sync::OnceLock<ReplicationSync> = std::sync::OnceLock::new();

/// Get global sync instance
pub fn get_sync() -> &'static ReplicationSync {
    SYNC.get_or_init(ReplicationSync::new)
}

/// Record a write for replication
#[inline]
pub fn record_write(key_hash: u64, value: Vec<u8>, command: Vec<u8>) {
    get_sync().record_write(key_hash, value, command);
}

/// Check if this is a replica
#[inline]
pub fn is_replica() -> bool {
    get_sync().is_replica()
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_sync_state() {
        let sync = ReplicationSync::new();
        assert_eq!(sync.get_sync_state(), SyncState::Disconnected);
        sync.set_sync_state(SyncState::Streaming);
        assert_eq!(sync.get_sync_state(), SyncState::Streaming);
    }
    
    #[test]
    fn test_serialize_deserialize() {
        let sync = ReplicationSync::new();
        
        // Add some data
        sync.apply_replicated_write(123, b"value1".to_vec());
        sync.apply_replicated_write(456, b"value2".to_vec());
        
        // Serialize
        let serialized = sync.serialize_all_data();
        
        // Create new sync and deserialize
        let sync2 = ReplicationSync::new();
        let applied = sync2.apply_full_sync(&serialized).unwrap();
        
        assert_eq!(applied, 2);
        assert_eq!(sync2.get_replicated(123), Some(b"value1".to_vec()));
        assert_eq!(sync2.get_replicated(456), Some(b"value2".to_vec()));
    }
}
