//! Per-key waiter registry backing the blocking commands BLPOP / BRPOP / BZPOPMIN / BZPOPMAX.
//!
//! Each key has an `Arc<tokio::sync::Notify>`. Writers (LPUSH / RPUSH / ZADD / XADD) call
//! `signal(key)` after a successful push. Blocking readers await `wait(key)` with a timeout.
//!
//! The `notify_one()` semantics fits "wake exactly one waiter per push", matching Redis
//! behavior where each successful push wakes exactly one BLPOP waiter on that key.

use dashmap::DashMap;
use std::sync::Arc;
use std::sync::OnceLock;
use tokio::sync::Notify;

pub type KeyId = u64;

/// Global registry of per-key Notify instances.
fn registry() -> &'static DashMap<KeyId, Arc<Notify>> {
    static REG: OnceLock<DashMap<KeyId, Arc<Notify>>> = OnceLock::new();
    REG.get_or_init(DashMap::new)
}

/// Get or create the notifier for `key`. Multiple BLPOP waiters and the writers share this.
pub fn notifier_for(key: KeyId) -> Arc<Notify> {
    registry().entry(key).or_insert_with(|| Arc::new(Notify::new())).clone()
}

/// Wake exactly one waiter on this key (if any). Called from writers after data lands.
pub fn signal(key: KeyId) {
    if let Some(n) = registry().get(&key) {
        n.notify_one();
    }
}

/// Drop the entry if no one is using it. Called periodically; safe to skip.
pub fn cleanup(key: KeyId) {
    if let Some((_, n)) = registry().remove(&key) {
        // If another waiter is currently awaiting `notified()`, re-insert.
        if Arc::strong_count(&n) > 1 {
            registry().insert(key, n);
        }
    }
}
