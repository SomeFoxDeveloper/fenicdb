//! Shared Storage for Multi-Core Architecture
//!
//! This module provides thread-safe shared storage that can be accessed from
//! any CPU core, enabling proper multi-core key-value operations.

use std::sync::Arc;
use parking_lot::RwLock;
use crate::storage::Storage;
use crate::aof::AofWriter;
use crate::shard_router::ShardRouter;

/// Number of storage shards (buckets for parallel access)
/// More shards = less lock contention, but more memory overhead
const NUM_SHARDS: usize = 16;

/// A single storage shard with its own lock and AOF writer
pub struct StorageShard {
    storage: RwLock<Storage>,
    aof: RwLock<AofWriter>,
}

impl StorageShard {
    pub fn new(shard_id: usize) -> Self {
        let storage = Storage::new();
        let aof = AofWriter::new_for_shard(Some(shard_id));
        Self {
            storage: RwLock::new(storage),
            aof: RwLock::new(aof),
        }
    }
    
    /// Get read access to storage
    #[inline]
    pub fn read(&self) -> parking_lot::RwLockReadGuard<'_, Storage> {
        self.storage.read()
    }
    
    /// Get write access to storage
    #[inline]
    pub fn write(&self) -> parking_lot::RwLockWriteGuard<'_, Storage> {
        self.storage.write()
    }
    
    /// Get mutable access to AOF writer
    #[inline]
    pub fn aof(&self) -> parking_lot::RwLockWriteGuard<'_, AofWriter> {
        self.aof.write()
    }
}

/// Shared storage pool accessible from all cores
/// Uses fine-grained sharding for minimal lock contention
pub struct SharedStoragePool {
    shards: Vec<StorageShard>,
    router: ShardRouter,
}

impl SharedStoragePool {
    /// Create a new storage pool with the specified number of shards
    pub fn new(num_shards: usize) -> Self {
        let shards = (0..num_shards)
            .map(|id| StorageShard::new(id))
            .collect();
        
        Self {
            shards,
            router: ShardRouter::new(num_shards),
        }
    }
    
    /// Default constructor with optimal shard count
    pub fn default_pool() -> Self {
        Self::new(NUM_SHARDS)
    }
    
    /// Route a key to its shard
    #[inline]
    pub fn route(&self, key: &[u8]) -> usize {
        self.router.route_key(key)
    }
    
    /// Get the shard for a given key
    #[inline]
    pub fn get_shard(&self, key: &[u8]) -> &StorageShard {
        let shard_id = self.route(key);
        &self.shards[shard_id]
    }
    
    /// Get shard by ID directly
    #[inline]
    pub fn get_shard_by_id(&self, shard_id: usize) -> &StorageShard {
        &self.shards[shard_id]
    }
    
    /// Get total number of shards
    pub fn num_shards(&self) -> usize {
        self.shards.len()
    }
    
    // ========== High-Level Operations ==========
    
    /// SET a key-value pair (routes to correct shard automatically)
    pub fn set(&self, key: &[u8], key_hash: u64, value: Vec<u8>) {
        let shard = self.get_shard(key);
        shard.write().set(key_hash, value.clone());
        shard.aof().log_set(key_hash, &value);
    }
    
    /// GET a value by key (routes to correct shard automatically)
    pub fn get(&self, key: &[u8], key_hash: u64) -> Option<Vec<u8>> {
        let shard = self.get_shard(key);
        shard.read().get(key_hash).map(|v| v.clone())
    }
    
    /// DEL a key (routes to correct shard automatically)
    pub fn del(&self, key: &[u8], key_hash: u64) -> bool {
        let shard = self.get_shard(key);
        let result = shard.write().del(key_hash);
        if result {
            shard.aof().log_del(key_hash);
        }
        result
    }
    
    /// EXISTS check (routes to correct shard automatically)
    pub fn exists(&self, key: &[u8], key_hash: u64) -> bool {
        let shard = self.get_shard(key);
        shard.read().exists(key_hash)
    }
    
    /// Get total key count across all shards
    pub fn dbsize(&self) -> usize {
        self.shards.iter()
            .map(|s| s.read().len())
            .sum()
    }
    
    /// Flush all shards
    pub fn flushall(&self) {
        for shard in &self.shards {
            shard.write().clear();
        }
    }
}

/// Thread-safe wrapper for shared storage pool
pub type SharedStorage = Arc<SharedStoragePool>;

/// Create a new shared storage instance
pub fn create_shared_storage() -> SharedStorage {
    Arc::new(SharedStoragePool::default_pool())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resp::hash_key;

    #[test]
    fn test_shared_storage_basic() {
        let pool = SharedStoragePool::new(4);
        
        let key = b"testkey";
        let key_hash = hash_key(key);
        let value = b"testvalue".to_vec();
        
        // SET
        pool.set(key, key_hash, value.clone());
        
        // GET
        let result = pool.get(key, key_hash);
        assert_eq!(result, Some(value));
        
        // EXISTS
        assert!(pool.exists(key, key_hash));
        
        // DEL
        assert!(pool.del(key, key_hash));
        assert!(!pool.exists(key, key_hash));
    }

    #[test]
    fn test_consistent_routing() {
        let pool = SharedStoragePool::new(4);
        
        let key = b"mykey";
        
        // Same key should always route to same shard
        let shard1 = pool.route(key);
        let shard2 = pool.route(key);
        let shard3 = pool.route(key);
        
        assert_eq!(shard1, shard2);
        assert_eq!(shard2, shard3);
    }

    #[test]
    fn test_cross_shard_access() {
        let pool = Arc::new(SharedStoragePool::new(4));
        
        // Simulate writes from "Core 1"
        let key1 = b"key_from_core1";
        let hash1 = hash_key(key1);
        pool.set(key1, hash1, b"value1".to_vec());
        
        // Simulate reads from "Core 2" - should work!
        let pool2 = pool.clone();
        let result = pool2.get(key1, hash1);
        assert_eq!(result, Some(b"value1".to_vec()));
    }

    #[test]
    fn test_dbsize() {
        let pool = SharedStoragePool::new(4);
        
        // Add keys that will hash to different shards
        for i in 0..10 {
            let key = format!("key{}", i);
            let hash = hash_key(key.as_bytes());
            pool.set(key.as_bytes(), hash, b"val".to_vec());
        }
        
        assert_eq!(pool.dbsize(), 10);
    }
}
