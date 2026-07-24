//! Slow-query log: ring buffer of commands that exceeded the latency threshold.
//!
//! Records: (id, unix_seconds, duration_us, argv, client_name, client_addr).
//! Threshold via `FENICDB_SLOWLOG_THRESHOLD_US` (default 10000 = 10ms).
//! Capacity via `FENICDB_SLOWLOG_MAX_LEN` (default 128). When full, oldest entries are dropped.

use parking_lot::RwLock;
use std::collections::VecDeque;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone)]
pub struct SlowEntry {
    pub id: u64,
    pub unix_seconds: i64,
    pub duration_us: u64,
    pub argv: Vec<Vec<u8>>,
    pub client_addr: String,
    pub client_name: String,
}

pub struct SlowLog {
    entries: RwLock<VecDeque<SlowEntry>>,
    next_id: AtomicU64,
}

impl SlowLog {
    fn new() -> Self {
        Self {
            entries: RwLock::new(VecDeque::with_capacity(default_max_len())),
            next_id: AtomicU64::new(1),
        }
    }

    pub fn global() -> &'static SlowLog {
        static SL: OnceLock<SlowLog> = OnceLock::new();
        SL.get_or_init(SlowLog::new)
    }

    pub fn threshold_us() -> u64 {
        static T: OnceLock<u64> = OnceLock::new();
        *T.get_or_init(|| {
            std::env::var("FENICDB_SLOWLOG_THRESHOLD_US").ok()
                .and_then(|s| s.parse().ok()).unwrap_or(10_000)
        })
    }

    /// Push a record. Drops the oldest if at capacity. Caller should pre-check threshold.
    pub fn push(&self, duration_us: u64, argv: Vec<Vec<u8>>, client_addr: String, client_name: String) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let unix_seconds = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0);
        let max_len = default_max_len();
        let entry = SlowEntry { id, unix_seconds, duration_us, argv, client_addr, client_name };
        let mut w = self.entries.write();
        if w.len() >= max_len { w.pop_back(); }
        w.push_front(entry);
    }

    /// Get up to `count` most-recent entries (None = all).
    pub fn get(&self, count: Option<usize>) -> Vec<SlowEntry> {
        let r = self.entries.read();
        let n = count.unwrap_or(r.len()).min(r.len());
        r.iter().take(n).cloned().collect()
    }

    pub fn len(&self) -> usize { self.entries.read().len() }

    pub fn reset(&self) { self.entries.write().clear(); }
}

fn default_max_len() -> usize {
    std::env::var("FENICDB_SLOWLOG_MAX_LEN").ok()
        .and_then(|s| s.parse().ok()).unwrap_or(128)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_get_reset() {
        let sl = SlowLog::new();
        sl.push(20_000, vec![b"GET".to_vec(), b"k".to_vec()], "127.0.0.1:0".into(), String::new());
        sl.push(50_000, vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()], "127.0.0.1:0".into(), String::new());
        let entries = sl.get(None);
        assert_eq!(entries.len(), 2);
        // Most recent first.
        assert_eq!(entries[0].duration_us, 50_000);
        assert_eq!(entries[1].duration_us, 20_000);
        assert_eq!(sl.len(), 2);
        sl.reset();
        assert_eq!(sl.len(), 0);
    }

    #[test]
    fn ring_buffer_evicts_oldest() {
        let sl = SlowLog::new();
        for i in 0..200u64 {
            sl.push(i * 1000, vec![b"X".to_vec()], "x".into(), String::new());
        }
        // Default max_len is 128 — should never exceed.
        assert!(sl.len() <= 128);
        // Most recent push (199_000us) should be the first entry.
        assert_eq!(sl.get(Some(1))[0].duration_us, 199_000);
    }
}
