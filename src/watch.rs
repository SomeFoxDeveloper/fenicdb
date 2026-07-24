//! WATCH / UNWATCH support for MULTI/EXEC optimistic concurrency control.
//!
//! Wire-up notes for main.rs:
//!   - On every write command (SET, DEL, INCR, LPUSH, HSET, SADD, ZADD, EXPIRE, ...),
//!     call `WatchManager::global().incr_version(hash_key)` AFTER the mutation lands.
//!   - On WATCH key [key ...]: for each key arg, call `client_watch(client_id, hash_key)`. Return OK.
//!   - On UNWATCH: call `client_unwatch(client_id)`. Return OK.
//!   - On EXEC: BEFORE executing queued commands, call `client_check_and_clear(client_id)`.
//!     If false, abort the transaction and return a nil array (Redis behavior for a failed
//!     CAS: `*-1\r\n` — an empty/null array).
//!   - On DISCARD: `client_unwatch(client_id)`.
//!   - On client disconnect: `client_unwatch(client_id)` to free per-client state.
//!
//! `KeyId` is the same `u64` hashed-key id Storage uses, so callers pass `hash_key(&raw_key)`.

use dashmap::DashMap;
use std::sync::OnceLock;

pub type ClientId = u64;
pub type KeyId = u64;

#[derive(Default)]
pub struct WatchManager {
    /// Current version per key. Absent = 0. Bumped on every write.
    versions: DashMap<KeyId, u64>,
    /// Per-client list of (key, snapshot_version) recorded at WATCH time.
    watches: DashMap<ClientId, Vec<(KeyId, u64)>>,
}

impl WatchManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn global() -> &'static WatchManager {
        static SINGLETON: OnceLock<WatchManager> = OnceLock::new();
        SINGLETON.get_or_init(WatchManager::new)
    }

    /// Bump the version counter for `key`. Called after any write.
    pub fn incr_version(&self, key: KeyId) {
        self.versions.entry(key).and_modify(|v| *v = v.wrapping_add(1)).or_insert(1);
    }

    /// Current version for `key`. Zero if no write has ever touched it.
    pub fn current_version(&self, key: KeyId) -> u64 {
        self.versions.get(&key).map(|v| *v).unwrap_or(0)
    }

    /// Record that `client` is watching `key` at its current version.
    pub fn client_watch(&self, client: ClientId, key: KeyId) {
        let v = self.current_version(key);
        self.watches.entry(client).or_insert_with(Vec::new).push((key, v));
    }

    /// Drop all watches for `client`. Idempotent.
    pub fn client_unwatch(&self, client: ClientId) {
        self.watches.remove(&client);
    }

    /// Number of keys this client is watching. For tests / CLIENT INFO.
    pub fn client_watch_count(&self, client: ClientId) -> usize {
        self.watches.get(&client).map(|v| v.len()).unwrap_or(0)
    }

    /// Called during EXEC. Returns true if every watched key is still at its snapshot version.
    /// Always clears the client's watch list afterward (matches Redis behavior — EXEC and
    /// failed EXEC both unwatch).
    pub fn client_check_and_clear(&self, client: ClientId) -> bool {
        let watched = match self.watches.remove(&client) {
            Some((_, v)) => v,
            None => return true, // no watches → always passes
        };
        for (key, snapshot) in &watched {
            if self.current_version(*key) != *snapshot {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watch_clean_returns_true() {
        let m = WatchManager::new();
        m.client_watch(1, 100);
        assert!(m.client_check_and_clear(1));
        // Second call on an already-cleared client also returns true.
        assert!(m.client_check_and_clear(1));
    }

    #[test]
    fn watch_then_write_returns_false() {
        let m = WatchManager::new();
        m.client_watch(1, 100);
        m.incr_version(100);
        assert!(!m.client_check_and_clear(1));
    }

    #[test]
    fn watch_unrelated_write_returns_true() {
        let m = WatchManager::new();
        m.client_watch(1, 100);
        m.incr_version(200); // different key
        assert!(m.client_check_and_clear(1));
    }

    #[test]
    fn two_clients_are_independent() {
        let m = WatchManager::new();
        m.client_watch(1, 100);
        m.client_watch(2, 100);
        m.incr_version(100);
        // Both should fail their CAS, and each is cleared independently.
        assert!(!m.client_check_and_clear(1));
        assert!(!m.client_check_and_clear(2));
        // Re-watching after clear should work fresh.
        m.client_watch(1, 100);
        assert!(m.client_check_and_clear(1));
    }

    #[test]
    fn unwatch_clears_state() {
        let m = WatchManager::new();
        m.client_watch(1, 100);
        m.client_watch(1, 200);
        assert_eq!(m.client_watch_count(1), 2);
        m.client_unwatch(1);
        assert_eq!(m.client_watch_count(1), 0);
        // After unwatch, EXEC's check passes (no watches).
        assert!(m.client_check_and_clear(1));
    }

    #[test]
    fn incr_version_starts_at_one() {
        let m = WatchManager::new();
        assert_eq!(m.current_version(42), 0);
        m.incr_version(42);
        assert_eq!(m.current_version(42), 1);
        m.incr_version(42);
        assert_eq!(m.current_version(42), 2);
    }

    #[test]
    fn global_singleton_is_stable() {
        let a = WatchManager::global();
        let b = WatchManager::global();
        assert!(std::ptr::eq(a, b));
    }

    #[test]
    fn many_keys_per_client() {
        let m = WatchManager::new();
        for k in 0..50u64 {
            m.client_watch(7, k);
        }
        assert_eq!(m.client_watch_count(7), 50);
        // Flip one of the watched keys.
        m.incr_version(25);
        assert!(!m.client_check_and_clear(7));
    }
}
