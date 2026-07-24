use std::sync::Arc;

/// Shard router for consistent key-based routing across multiple cores.
/// Uses CRC16 hashing (DragonflyDB-style) to map keys to shards.
pub struct ShardRouter {
    num_shards: usize,
}

impl ShardRouter {
    /// Create a new shard router with the specified number of shards
    pub fn new(num_shards: usize) -> Self {
        assert!(num_shards > 0, "Must have at least 1 shard");
        Self { num_shards }
    }
    
    /// Route a key to its owning shard using CRC16 hash
    /// This ensures the same key always maps to the same shard
    #[inline]
    pub fn route_key(&self, key: &[u8]) -> usize {
        // Use CRC16 for consistent hashing (same as Redis Cluster)
        let hash = crc16(key);
        (hash as usize) % self.num_shards
    }
    
    /// Get the total number of shards
    pub fn num_shards(&self) -> usize {
        self.num_shards
    }
}

/// CRC16 implementation (XMODEM variant, same as Redis)
/// This is a simple, fast hash function for key routing
fn crc16(data: &[u8]) -> u16 {
    const CRC16_XMODEM_TABLE: [u16; 256] = generate_crc16_table();
    
    let mut crc: u16 = 0;
    for &byte in data {
        let tbl_idx = ((crc >> 8) ^ (byte as u16)) & 0xff;
        crc = (CRC16_XMODEM_TABLE[tbl_idx as usize] ^ (crc << 8)) & 0xffff;
    }
    crc
}

/// Generate CRC16-XMODEM lookup table at compile time
const fn generate_crc16_table() -> [u16; 256] {
    let mut table = [0u16; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = (i as u16) << 8;
        let mut j = 0;
        while j < 8 {
            if (crc & 0x8000) != 0 {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc = crc << 1;
            }
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn test_crc16_basic() {
        // CRC16 should produce consistent results
        let data = b"hello";
        let hash1 = crc16(data);
        let hash2 = crc16(data);
        assert_eq!(hash1, hash2);
    }

    #[test]
    fn test_crc16_different_inputs() {
        // Different inputs should (usually) produce different hashes
        let hash1 = crc16(b"hello");
        let hash2 = crc16(b"world");
        assert_ne!(hash1, hash2);
    }

    #[test]
    fn test_consistent_routing() {
        let router = ShardRouter::new(4);
        let key = b"mykey";
        
        // Same key should always route to the same shard
        let shard1 = router.route_key(key);
        let shard2 = router.route_key(key);
        let shard3 = router.route_key(key);
        
        assert_eq!(shard1, shard2);
        assert_eq!(shard2, shard3);
        
        // Shard should be in valid range
        assert!(shard1 < 4);
    }

    #[test]
    fn test_key_distribution() {
        let router = ShardRouter::new(4);
        let mut shard_counts = vec![0; 4];
        
        // Generate 10,000 keys and count distribution
        for i in 0..10000 {
            let key = format!("key{}", i);
            let shard = router.route_key(key.as_bytes());
            shard_counts[shard] += 1;
        }
        
        // Each shard should get roughly 25% of keys (2500 ± 500)
        // Allowing 20% variance for statistical distribution
        for (idx, count) in shard_counts.iter().enumerate() {
            assert!(
                *count > 2000 && *count < 3000,
                "Shard {} got {} keys, expected ~2500 (range 2000-3000)",
                idx,
                count
            );
        }
        
        println!("Key distribution across 4 shards: {:?}", shard_counts);
    }

    #[test]
    fn test_different_shard_counts() {
        // Test with 1 shard
        let router1 = ShardRouter::new(1);
        assert_eq!(router1.route_key(b"anything"), 0);
        
        // Test with 8 shards
        let router8 = ShardRouter::new(8);
        let shard = router8.route_key(b"test");
        assert!(shard < 8);
        
        // Same key should route consistently regardless of shard count
        let shard_again = router8.route_key(b"test");
        assert_eq!(shard, shard_again);
    }

    #[test]
    fn test_edge_cases() {
        let router = ShardRouter::new(4);
        
        // Empty key
        let shard = router.route_key(b"");
        assert!(shard < 4);
        
        // Very long key
        let long_key = vec![b'x'; 10000];
        let shard = router.route_key(&long_key);
        assert!(shard < 4);
        
        // Binary data
        let binary = &[0u8, 255u8, 127u8, 1u8];
        let shard = router.route_key(binary);
        assert!(shard < 4);
    }

    #[test]
    fn test_redis_compatibility() {
        // Test that our CRC16 matches Redis implementation for known values
        // Redis Cluster uses CRC16 for key hashing
        
        let key1 = b"user:1000";
        let hash1 = crc16(key1);
        
        let key2 = b"user:2000";
        let hash2 = crc16(key2);
        
        // Different keys should produce different hashes
        assert_ne!(hash1, hash2);
        
        // Verify our implementation matches known CRC16-XMODEM values
        // "123456789" should hash to 0x31C3 in CRC16-XMODEM
        let test_data = b"123456789";
        let test_hash = crc16(test_data);
        assert_eq!(test_hash, 0x31C3, "CRC16 implementation doesn't match standard");
    }

    #[test]
    fn test_statistical_distribution() {
        // More rigorous statistical test
        let router = ShardRouter::new(4);
        let num_keys = 100000;
        let mut distribution: HashMap<usize, usize> = HashMap::new();
        
        for i in 0..num_keys {
            let key = format!("benchmark_key_{}", i);
            let shard = router.route_key(key.as_bytes());
            *distribution.entry(shard).or_insert(0) += 1;
        }
        
        let expected_per_shard = num_keys / 4;
        let tolerance = (expected_per_shard as f64 * 0.10) as usize; // 10% tolerance
        
        for shard in 0..4 {
            let count = distribution.get(&shard).unwrap_or(&0);
            let diff = (*count as isize - expected_per_shard as isize).abs() as usize;
            
            assert!(
                diff < tolerance,
                "Shard {} distribution {} is outside tolerance (expected {} ± {})",
                shard,
                count,
                expected_per_shard,
                tolerance
            );
        }
        
        println!("Distribution of 100k keys: {:?}", distribution);
    }
}
