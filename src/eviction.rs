//! Memory eviction policies for FenicDB.
//!
//! Supports four policies:
//! - **LRU** — Least Recently Used (default). O(1) record, O(count) evict.
//! - **LFU** — Least Frequently Used. Per-key access counter, pruned to `max_tracked`.
//! - **Random** — Uniform sample from tracked keys.
//! - **TTL**  — Evict keys nearest to expiration first. Requires the storage layer to
//!   call `record_ttl` when a TTL is set/changed and `clear_ttl` when removed.

use std::collections::{BTreeMap, VecDeque};
use ahash::AHashMap;

/// Get max memory limit in bytes (0 = unlimited)
pub fn get_max_memory() -> usize {
    std::env::var("FENICDB_MAXMEMORY")
        .ok()
        .and_then(|s| parse_memory_size(&s))
        .unwrap_or(0)  // Default: unlimited
}

/// Get eviction policy
pub fn get_eviction_policy() -> EvictionPolicy {
    match std::env::var("FENICDB_EVICTION_POLICY").as_deref() {
        Ok("lru") | Ok("LRU") => EvictionPolicy::LRU,
        Ok("lfu") | Ok("LFU") => EvictionPolicy::LFU,
        Ok("random") | Ok("RANDOM") => EvictionPolicy::Random,
        Ok("ttl") | Ok("TTL") => EvictionPolicy::TTL,
        Ok("noeviction") | Ok("NOEVICTION") => EvictionPolicy::NoEviction,
        _ => EvictionPolicy::LRU,  // Default
    }
}

/// Parse memory size from string (e.g., "1gb", "512mb", "1024kb")
fn parse_memory_size(s: &str) -> Option<usize> {
    let s = s.trim().to_lowercase();

    if s.ends_with("gb") {
        s[..s.len()-2].trim().parse::<usize>().ok().map(|n| n * 1024 * 1024 * 1024)
    } else if s.ends_with("mb") {
        s[..s.len()-2].trim().parse::<usize>().ok().map(|n| n * 1024 * 1024)
    } else if s.ends_with("kb") {
        s[..s.len()-2].trim().parse::<usize>().ok().map(|n| n * 1024)
    } else if s.ends_with("b") {
        s[..s.len()-1].trim().parse::<usize>().ok()
    } else {
        s.parse::<usize>().ok()
    }
}

/// Eviction policies
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum EvictionPolicy {
    /// Least Recently Used - evict keys that haven't been accessed recently
    LRU,
    /// Least Frequently Used - evict keys accessed least often
    LFU,
    /// Random - evict random keys
    Random,
    /// TTL - evict keys with nearest expiration first
    TTL,
    /// No eviction - return error when memory full
    NoEviction,
}

/// LRU tracker for a single shard.
/// Despite the legacy name, also serves as the LFU / TTL / Random tracker depending on policy.
pub struct LruTracker {
    /// Recently accessed keys (most recent at back). Used for LRU and Random.
    recent_keys: VecDeque<u64>,
    /// Max keys to track in the LRU queue / LFU counter map.
    max_tracked: usize,
    /// Current estimated memory usage
    memory_usage: usize,
    /// Max memory allowed (0 = unlimited)
    max_memory: usize,
    /// Eviction policy
    policy: EvictionPolicy,

    /// LFU access counters: key_hash -> count. Saturating u32.
    lfu_counters: AHashMap<u64, u32>,

    /// TTL index: expires_at_ms -> list of keys expiring at that exact ms.
    /// BTreeMap so iteration goes earliest-first.
    ttl_index: BTreeMap<u64, Vec<u64>>,
    /// Reverse index: key -> expires_at_ms. Used for O(log n) removal/update.
    ttl_of_key: AHashMap<u64, u64>,
}

impl LruTracker {
    pub fn new() -> Self {
        let max_memory = get_max_memory();
        let policy = if max_memory > 0 { get_eviction_policy() } else { EvictionPolicy::NoEviction };

        Self {
            recent_keys: VecDeque::with_capacity(1024),
            max_tracked: 10000,  // Track last 10k accesses
            memory_usage: 0,
            max_memory,
            policy,
            lfu_counters: AHashMap::with_capacity(1024),
            ttl_index: BTreeMap::new(),
            ttl_of_key: AHashMap::new(),
        }
    }

    /// Check if eviction is enabled
    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.max_memory > 0
    }

    /// Currently-configured policy
    #[inline]
    pub fn policy(&self) -> EvictionPolicy {
        self.policy
    }

    /// Record a key access (LRU recency + LFU counter bump).
    #[inline]
    pub fn record_access(&mut self, key: u64) {
        if !self.is_enabled() { return; }

        // LRU: push to back, trim front when overgrown.
        self.recent_keys.push_back(key);
        if self.recent_keys.len() > self.max_tracked {
            self.recent_keys.pop_front();
        }

        // LFU: bump counter (saturating).
        self.lfu_counters
            .entry(key)
            .and_modify(|c| *c = c.saturating_add(1))
            .or_insert(1);

        // Bound counter table size — drop highest-count entries since they're least
        // likely to be evicted anyway. Re-accessed keys will re-acquire tracking.
        if self.lfu_counters.len() > self.max_tracked {
            self.lfu_prune();
        }
    }

    fn lfu_prune(&mut self) {
        // Keep 90% of capacity to amortize repeated prunes.
        let keep = self.max_tracked * 9 / 10;
        let drop_count = self.lfu_counters.len().saturating_sub(keep);
        if drop_count == 0 { return; }

        // Snapshot (key, count), sort by count descending, drop the top `drop_count`.
        let mut sorted: Vec<(u64, u32)> =
            self.lfu_counters.iter().map(|(&k, &c)| (k, c)).collect();
        sorted.sort_unstable_by_key(|&(_, c)| std::cmp::Reverse(c));
        for (k, _) in sorted.into_iter().take(drop_count) {
            self.lfu_counters.remove(&k);
        }
    }

    /// Record (or update) a TTL for a key.
    /// Storage layer should call this on SET EX/PX/SETEX/EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT.
    pub fn record_ttl(&mut self, key: u64, expires_at_ms: u64) {
        // Remove any prior TTL entry for this key.
        if let Some(old_exp) = self.ttl_of_key.insert(key, expires_at_ms) {
            if old_exp != expires_at_ms {
                self.ttl_remove_from_index(key, old_exp);
            } else {
                return;  // unchanged
            }
        }
        self.ttl_index.entry(expires_at_ms).or_default().push(key);
    }

    /// Remove TTL tracking for a key (PERSIST, DEL, eviction).
    pub fn clear_ttl(&mut self, key: u64) {
        if let Some(exp) = self.ttl_of_key.remove(&key) {
            self.ttl_remove_from_index(key, exp);
        }
    }

    fn ttl_remove_from_index(&mut self, key: u64, exp: u64) {
        if let Some(vec) = self.ttl_index.get_mut(&exp) {
            if let Some(pos) = vec.iter().position(|&k| k == key) {
                vec.swap_remove(pos);
            }
            if vec.is_empty() {
                self.ttl_index.remove(&exp);
            }
        }
    }

    /// Drop all tracking for a key (called when key is deleted from storage).
    pub fn forget(&mut self, key: u64) {
        self.lfu_counters.remove(&key);
        self.clear_ttl(key);
    }

    /// Record memory usage change
    #[inline]
    pub fn add_memory(&mut self, bytes: usize) {
        self.memory_usage = self.memory_usage.saturating_add(bytes);
    }

    #[inline]
    pub fn remove_memory(&mut self, bytes: usize) {
        self.memory_usage = self.memory_usage.saturating_sub(bytes);
    }

    /// Check if memory limit is exceeded
    #[inline]
    pub fn is_over_limit(&self) -> bool {
        self.max_memory > 0 && self.memory_usage > self.max_memory
    }

    /// Get current memory usage
    #[inline]
    pub fn memory_usage(&self) -> usize {
        self.memory_usage
    }

    /// Number of keys currently tracked for LFU. Useful for INFO/metrics.
    #[inline]
    pub fn lfu_tracked_keys(&self) -> usize {
        self.lfu_counters.len()
    }

    /// Number of keys with TTL tracked. Useful for INFO/metrics.
    #[inline]
    pub fn ttl_tracked_keys(&self) -> usize {
        self.ttl_of_key.len()
    }

    /// Get keys to evict (returns up to `count` key hashes that should be deleted).
    pub fn get_eviction_candidates(&mut self, count: usize) -> Vec<u64> {
        if !self.is_enabled() || count == 0 { return vec![]; }

        match self.policy {
            EvictionPolicy::LRU => {
                let mut candidates = Vec::with_capacity(count);
                while candidates.len() < count && !self.recent_keys.is_empty() {
                    if let Some(key) = self.recent_keys.pop_front() {
                        // Skip if the key shows up again later in the queue — it's
                        // been re-accessed recently, evicting now would be wrong.
                        if !self.recent_keys.contains(&key) {
                            candidates.push(key);
                        }
                    }
                }
                candidates
            }
            EvictionPolicy::LFU => {
                // Lowest-count keys first. O(n log n) over tracked keys, bounded by max_tracked.
                let mut sorted: Vec<(u64, u32)> =
                    self.lfu_counters.iter().map(|(&k, &c)| (k, c)).collect();
                sorted.sort_unstable_by_key(|&(_, c)| c);
                sorted.into_iter().take(count).map(|(k, _)| k).collect()
            }
            EvictionPolicy::TTL => {
                // Earliest-expiring keys first via BTreeMap ascending iteration.
                let mut candidates = Vec::with_capacity(count);
                'outer: for (_exp, keys) in self.ttl_index.iter() {
                    for &k in keys {
                        candidates.push(k);
                        if candidates.len() >= count {
                            break 'outer;
                        }
                    }
                }
                candidates
            }
            EvictionPolicy::Random => {
                let mut candidates = Vec::with_capacity(count);
                let len = self.recent_keys.len();
                if len > 0 {
                    let step = (len / count.max(1)).max(1);
                    for i in 0..count.min(len) {
                        if let Some(&key) = self.recent_keys.get(i * step) {
                            candidates.push(key);
                        }
                    }
                }
                candidates
            }
            EvictionPolicy::NoEviction => vec![],
        }
    }

    /// Get stats for INFO command
    pub fn get_stats(&self) -> String {
        format!(
            "# Memory\r\n\
             used_memory:{}\r\n\
             maxmemory:{}\r\n\
             maxmemory_policy:{:?}\r\n\
             evict_tracked_lru:{}\r\n\
             evict_tracked_lfu:{}\r\n\
             evict_tracked_ttl:{}\r\n",
            self.memory_usage,
            self.max_memory,
            self.policy,
            self.recent_keys.len(),
            self.lfu_counters.len(),
            self.ttl_of_key.len(),
        )
    }
}

impl Default for LruTracker {
    fn default() -> Self {
        Self::new()
    }
}

/// Global eviction tracker. Writes record into it; OOM-triggered eviction reads from it.
pub fn global_tracker() -> &'static parking_lot::Mutex<LruTracker> {
    use std::sync::OnceLock;
    static T: OnceLock<parking_lot::Mutex<LruTracker>> = OnceLock::new();
    T.get_or_init(|| parking_lot::Mutex::new(LruTracker::new()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a tracker with a small `max_tracked` for testing without going through env vars.
    fn test_tracker(policy: EvictionPolicy, max_tracked: usize) -> LruTracker {
        LruTracker {
            recent_keys: VecDeque::new(),
            max_tracked,
            memory_usage: 0,
            max_memory: 1024,
            policy,
            lfu_counters: AHashMap::new(),
            ttl_index: BTreeMap::new(),
            ttl_of_key: AHashMap::new(),
        }
    }

    #[test]
    fn test_parse_memory_size() {
        assert_eq!(parse_memory_size("1gb"), Some(1024 * 1024 * 1024));
        assert_eq!(parse_memory_size("512mb"), Some(512 * 1024 * 1024));
        assert_eq!(parse_memory_size("1024kb"), Some(1024 * 1024));
        assert_eq!(parse_memory_size("1024"), Some(1024));
    }

    #[test]
    fn test_lru_tracking() {
        let mut t = test_tracker(EvictionPolicy::LRU, 10);
        for i in 0..5 { t.record_access(i); }
        let candidates = t.get_eviction_candidates(2);
        assert!(!candidates.is_empty());
    }

    #[test]
    fn test_lfu_evicts_least_accessed() {
        let mut t = test_tracker(EvictionPolicy::LFU, 100);
        // key 1 accessed 10 times, key 2 once, key 3 five times
        for _ in 0..10 { t.record_access(1); }
        t.record_access(2);
        for _ in 0..5 { t.record_access(3); }

        let cands = t.get_eviction_candidates(1);
        assert_eq!(cands, vec![2], "LFU should evict the least-accessed key");

        let cands2 = t.get_eviction_candidates(3);
        assert_eq!(cands2[0], 2, "first eviction is least-accessed (2)");
        // 3 has 5 accesses, 1 has 10; 3 should come before 1
        assert_eq!(cands2[1], 3);
        assert_eq!(cands2[2], 1);
    }

    #[test]
    fn test_ttl_evicts_earliest_expiring() {
        let mut t = test_tracker(EvictionPolicy::TTL, 100);
        t.record_ttl(10, 5000);
        t.record_ttl(20, 1000);
        t.record_ttl(30, 3000);

        let cands = t.get_eviction_candidates(2);
        assert_eq!(cands, vec![20, 30], "TTL should evict nearest-expiring first");
    }

    #[test]
    fn test_ttl_update_replaces_old_entry() {
        let mut t = test_tracker(EvictionPolicy::TTL, 100);
        t.record_ttl(42, 1000);
        t.record_ttl(42, 5000);  // update to a later expiry
        t.record_ttl(7, 2000);

        let cands = t.get_eviction_candidates(2);
        assert_eq!(cands, vec![7, 42], "key 42's old TTL of 1000 should no longer be considered");
    }

    #[test]
    fn test_clear_ttl_removes_from_index() {
        let mut t = test_tracker(EvictionPolicy::TTL, 100);
        t.record_ttl(1, 1000);
        t.record_ttl(2, 2000);
        t.clear_ttl(1);

        assert_eq!(t.ttl_tracked_keys(), 1);
        let cands = t.get_eviction_candidates(5);
        assert_eq!(cands, vec![2]);
    }

    #[test]
    fn test_forget_drops_all_tracking() {
        let mut t = test_tracker(EvictionPolicy::LFU, 100);
        for _ in 0..3 { t.record_access(99); }
        t.record_ttl(99, 1000);

        t.forget(99);
        assert_eq!(t.lfu_tracked_keys(), 0);
        assert_eq!(t.ttl_tracked_keys(), 0);
    }

    #[test]
    fn test_lfu_prune_when_oversized() {
        let mut t = test_tracker(EvictionPolicy::LFU, 10);
        // Insert 100 unique keys, each accessed once.
        for i in 0..100 { t.record_access(i); }
        // After pruning, count should be at or below max_tracked.
        assert!(t.lfu_tracked_keys() <= 10,
            "LFU table should be pruned; got {}", t.lfu_tracked_keys());
    }

    #[test]
    fn test_noeviction_returns_empty() {
        let mut t = test_tracker(EvictionPolicy::NoEviction, 100);
        t.record_access(1);
        assert!(t.get_eviction_candidates(5).is_empty());
    }
}
