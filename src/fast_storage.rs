//! Fast Concurrent Storage using DashMap
//! 
//! This provides lock-free concurrent access for multi-core performance.
//! Uses DashMap which internally shards data to minimize contention.

use dashmap::DashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Fast concurrent key-value storage
/// Uses DashMap for lock-free concurrent access
pub struct FastStorage {
    data: DashMap<u64, Vec<u8>>,
    ttls: DashMap<u64, u64>, // key_hash -> expire_time_ms
}

impl FastStorage {
    pub fn new() -> Self {
        Self {
            data: DashMap::with_capacity(100_000),
            ttls: DashMap::new(),
        }
    }
    
    /// SET operation - lock-free
    #[inline]
    pub fn set(&self, key_hash: u64, value: Vec<u8>) {
        self.data.insert(key_hash, value);
    }
    
    /// SET with TTL - lock-free
    #[inline]
    pub fn set_with_ttl(&self, key_hash: u64, value: Vec<u8>, expire_at: u64) {
        self.data.insert(key_hash, value);
        self.ttls.insert(key_hash, expire_at);
    }
    
    /// GET operation - lock-free
    #[inline]
    pub fn get(&self, key_hash: u64) -> Option<Vec<u8>> {
        // Check TTL first
        if let Some(expire) = self.ttls.get(&key_hash) {
            if now_ms() > *expire {
                self.data.remove(&key_hash);
                self.ttls.remove(&key_hash);
                return None;
            }
        }
        self.data.get(&key_hash).map(|v| v.clone())
    }
    
    /// DEL operation - lock-free
    #[inline]
    pub fn del(&self, key_hash: u64) -> bool {
        self.ttls.remove(&key_hash);
        self.data.remove(&key_hash).is_some()
    }
    
    /// EXISTS check - lock-free
    #[inline]
    pub fn exists(&self, key_hash: u64) -> bool {
        // Check TTL
        if let Some(expire) = self.ttls.get(&key_hash) {
            if now_ms() > *expire {
                self.data.remove(&key_hash);
                self.ttls.remove(&key_hash);
                return false;
            }
        }
        self.data.contains_key(&key_hash)
    }
    
    /// Get total key count
    pub fn len(&self) -> usize {
        self.data.len()
    }
    
    /// Clear all data
    pub fn clear(&self) {
        self.data.clear();
        self.ttls.clear();
    }
}

/// Global fast storage instance
lazy_static::lazy_static! {
    pub static ref FAST_STORAGE: Arc<FastStorage> = Arc::new(FastStorage::new());
}

/// Check if fast storage mode is enabled
pub fn is_fast_mode() -> bool {
    std::env::var("FENICDB_FAST_MODE")
        .map(|v| v == "true" || v == "1")
        .unwrap_or(false)
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
