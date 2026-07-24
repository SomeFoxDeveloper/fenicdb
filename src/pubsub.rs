//! Redis-compatible Pub/Sub registry, fan-in design.
//!
//! Each connection registers ONCE via `register_subscriber(id)` and gets a single
//! `UnboundedReceiver<PubSubMessage>`. All subscriptions for that connection (channels
//! and patterns) deliver into the same receiver, so the connection's async loop can
//! `select!` on it without juggling many receivers.

use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

pub type Message = Vec<u8>;
pub type SubscriberId = u64;

/// Single message variant delivered to a subscriber.
#[derive(Debug, Clone)]
pub enum PubSubMessage {
    /// Channel subscription delivery: (channel, payload).
    Channel(Vec<u8>, Message),
    /// Pattern subscription delivery: (pattern, channel, payload).
    Pattern(Vec<u8>, Vec<u8>, Message),
}

#[derive(Default)]
pub struct PubSubManager {
    /// Per-subscriber sender (the corresponding receiver lives in the connection task).
    senders: RwLock<HashMap<SubscriberId, UnboundedSender<PubSubMessage>>>,
    /// channel -> set of subscriber ids.
    channels: RwLock<HashMap<Vec<u8>, HashSet<SubscriberId>>>,
    /// pattern -> set of subscriber ids.
    patterns: RwLock<HashMap<Vec<u8>, HashSet<SubscriberId>>>,
}

impl PubSubManager {
    pub fn new() -> Self { Self::default() }

    pub fn global() -> &'static PubSubManager {
        static SINGLETON: OnceLock<PubSubManager> = OnceLock::new();
        SINGLETON.get_or_init(PubSubManager::new)
    }

    /// Register a new subscriber connection. Returns the receiver that will collect ALL
    /// messages for this subscriber's channels and patterns. Call this ONCE per connection,
    /// or if the connection has never subscribed to anything yet.
    pub fn register_subscriber(&self, sub: SubscriberId) -> UnboundedReceiver<PubSubMessage> {
        let (tx, rx) = unbounded_channel();
        self.senders.write().insert(sub, tx);
        rx
    }

    /// Whether `sub` has called register_subscriber().
    pub fn has_subscriber(&self, sub: SubscriberId) -> bool {
        self.senders.read().contains_key(&sub)
    }

    /// Subscribe to a channel. Returns the new subscription count for this subscriber across
    /// all channels + patterns (Redis behavior — the per-connection count).
    pub fn subscribe(&self, sub: SubscriberId, channel: Vec<u8>) -> usize {
        self.channels.write().entry(channel).or_insert_with(HashSet::new).insert(sub);
        self.total_subs_for(sub)
    }

    /// Unsubscribe from a channel. Returns the new subscription count.
    /// If `channel` is None, unsubscribe from all channels (UNSUBSCRIBE with no args).
    pub fn unsubscribe(&self, sub: SubscriberId, channel: Option<&[u8]>) -> usize {
        let mut map = self.channels.write();
        match channel {
            Some(c) => {
                if let Some(subs) = map.get_mut(c) {
                    subs.remove(&sub);
                    if subs.is_empty() { map.remove(c); }
                }
            }
            None => {
                let keys: Vec<Vec<u8>> = map.keys().cloned().collect();
                for k in keys {
                    if let Some(subs) = map.get_mut(&k) {
                        subs.remove(&sub);
                        if subs.is_empty() { map.remove(&k); }
                    }
                }
            }
        }
        drop(map);
        self.total_subs_for(sub)
    }

    pub fn psubscribe(&self, sub: SubscriberId, pattern: Vec<u8>) -> usize {
        self.patterns.write().entry(pattern).or_insert_with(HashSet::new).insert(sub);
        self.total_subs_for(sub)
    }

    pub fn punsubscribe(&self, sub: SubscriberId, pattern: Option<&[u8]>) -> usize {
        let mut map = self.patterns.write();
        match pattern {
            Some(p) => {
                if let Some(subs) = map.get_mut(p) {
                    subs.remove(&sub);
                    if subs.is_empty() { map.remove(p); }
                }
            }
            None => {
                let keys: Vec<Vec<u8>> = map.keys().cloned().collect();
                for k in keys {
                    if let Some(subs) = map.get_mut(&k) {
                        subs.remove(&sub);
                        if subs.is_empty() { map.remove(&k); }
                    }
                }
            }
        }
        drop(map);
        self.total_subs_for(sub)
    }

    /// Total channels + patterns this subscriber is currently subscribed to.
    pub fn total_subs_for(&self, sub: SubscriberId) -> usize {
        let c = self.channels.read().values().filter(|s| s.contains(&sub)).count();
        let p = self.patterns.read().values().filter(|s| s.contains(&sub)).count();
        c + p
    }

    /// Drop ALL subscriptions and the registered sender for `sub`. Called on disconnect.
    pub fn unsubscribe_all(&self, sub: SubscriberId) -> usize {
        let c = self.unsubscribe(sub, None);
        let p = self.punsubscribe(sub, None);
        self.senders.write().remove(&sub);
        c + p
    }

    /// Publish `message` to `channel`. Returns the total number of receivers reached
    /// (exact-channel subscribers + matching pattern subscribers).
    pub fn publish(&self, channel: &[u8], message: &[u8]) -> usize {
        let mut delivered = 0usize;
        let mut targets: Vec<(SubscriberId, PubSubMessage)> = Vec::new();

        // Exact-channel subscribers
        if let Some(subs) = self.channels.read().get(channel) {
            for sid in subs {
                targets.push((*sid, PubSubMessage::Channel(channel.to_vec(), message.to_vec())));
            }
        }

        // Pattern subscribers
        let patterns = self.patterns.read();
        for (pat, subs) in patterns.iter() {
            if !glob_match(pat, channel) { continue; }
            for sid in subs {
                targets.push((*sid, PubSubMessage::Pattern(pat.clone(), channel.to_vec(), message.to_vec())));
            }
        }
        drop(patterns);

        // Send via stored senders. Dead senders get pruned.
        let mut dead: Vec<SubscriberId> = Vec::new();
        {
            let senders = self.senders.read();
            for (sid, msg) in targets {
                if let Some(tx) = senders.get(&sid) {
                    if tx.send(msg).is_ok() {
                        delivered += 1;
                    } else {
                        dead.push(sid);
                    }
                }
            }
        }
        if !dead.is_empty() {
            let mut senders = self.senders.write();
            for sid in dead {
                senders.remove(&sid);
            }
        }

        delivered
    }

    pub fn pubsub_channels(&self, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
        let map = self.channels.read();
        match pattern {
            Some(p) => map.keys().filter(|k| glob_match(p, k)).cloned().collect(),
            None => map.keys().cloned().collect(),
        }
    }

    pub fn pubsub_numsub(&self, channels: &[Vec<u8>]) -> Vec<(Vec<u8>, usize)> {
        let map = self.channels.read();
        channels.iter()
            .map(|c| (c.clone(), map.get(c).map(|s| s.len()).unwrap_or(0)))
            .collect()
    }

    pub fn pubsub_numpat(&self) -> usize {
        self.patterns.read().len()
    }
}

/// Glob match supporting `*`, `?`, `[abc]`, `[a-z]`, `[^...]`, and `\x` escapes.
pub fn glob_match(pattern: &[u8], target: &[u8]) -> bool {
    glob_match_inner(pattern, 0, target, 0)
}

fn glob_match_inner(p: &[u8], mut pi: usize, t: &[u8], mut ti: usize) -> bool {
    while pi < p.len() {
        match p[pi] {
            b'*' => {
                while pi < p.len() && p[pi] == b'*' { pi += 1; }
                if pi == p.len() { return true; }
                while ti <= t.len() {
                    if glob_match_inner(p, pi, t, ti) { return true; }
                    if ti == t.len() { return false; }
                    ti += 1;
                }
                return false;
            }
            b'?' => {
                if ti >= t.len() { return false; }
                pi += 1; ti += 1;
            }
            b'[' => {
                if ti >= t.len() { return false; }
                pi += 1;
                let mut negate = false;
                if pi < p.len() && p[pi] == b'^' { negate = true; pi += 1; }
                let mut matched = false;
                while pi < p.len() && p[pi] != b']' {
                    let lo = if p[pi] == b'\\' && pi + 1 < p.len() { pi += 1; p[pi] } else { p[pi] };
                    pi += 1;
                    if pi + 1 < p.len() && p[pi] == b'-' && p[pi + 1] != b']' {
                        let hi = if p[pi + 1] == b'\\' && pi + 2 < p.len() { pi += 2; p[pi] } else { pi += 1; p[pi] };
                        pi += 1;
                        if t[ti] >= lo && t[ti] <= hi { matched = true; }
                    } else if t[ti] == lo { matched = true; }
                }
                if pi < p.len() && p[pi] == b']' { pi += 1; }
                if matched == negate { return false; }
                ti += 1;
            }
            b'\\' if pi + 1 < p.len() => {
                if ti >= t.len() || t[ti] != p[pi + 1] { return false; }
                pi += 2; ti += 1;
            }
            c => {
                if ti >= t.len() || t[ti] != c { return false; }
                pi += 1; ti += 1;
            }
        }
    }
    ti == t.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn subscribe_publish_receive() {
        let m = PubSubManager::new();
        let mut rx = m.register_subscriber(1);
        m.subscribe(1, b"news".to_vec());
        assert_eq!(m.publish(b"news", b"hello"), 1);
        match rx.recv().await.unwrap() {
            PubSubMessage::Channel(c, msg) => {
                assert_eq!(c, b"news");
                assert_eq!(msg, b"hello");
            }
            other => panic!("expected Channel, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn unsubscribe_stops_delivery() {
        let m = PubSubManager::new();
        let mut rx = m.register_subscriber(1);
        m.subscribe(1, b"news".to_vec());
        m.unsubscribe(1, Some(b"news"));
        assert_eq!(m.publish(b"news", b"hi"), 0);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn pattern_subscription_delivers_with_pattern_field() {
        let m = PubSubManager::new();
        let mut rx = m.register_subscriber(1);
        m.psubscribe(1, b"news.*".to_vec());
        assert_eq!(m.publish(b"news.tech", b"x"), 1);
        match rx.recv().await.unwrap() {
            PubSubMessage::Pattern(p, c, msg) => {
                assert_eq!(p, b"news.*");
                assert_eq!(c, b"news.tech");
                assert_eq!(msg, b"x");
            }
            other => panic!("expected Pattern, got {:?}", other),
        }
        assert_eq!(m.publish(b"sports.tech", b"y"), 0);
    }

    #[test]
    fn glob_match_basics() {
        assert!(glob_match(b"*", b""));
        assert!(glob_match(b"*", b"anything"));
        assert!(glob_match(b"news.*", b"news.tech"));
        assert!(!glob_match(b"news.*", b"newsletter"));
        assert!(glob_match(b"?ello", b"hello"));
        assert!(!glob_match(b"?ello", b"yyello"));
        assert!(glob_match(b"[abc]at", b"bat"));
        assert!(!glob_match(b"[abc]at", b"rat"));
        assert!(glob_match(b"[a-z]+", b"z+"));
        assert!(glob_match(b"[^0-9]", b"a"));
        assert!(!glob_match(b"[^0-9]", b"5"));
        assert!(glob_match(b"a*b*c", b"axxxbxxxc"));
    }

    #[tokio::test]
    async fn unsubscribe_all_clears() {
        let m = PubSubManager::new();
        let _rx = m.register_subscriber(1);
        m.subscribe(1, b"a".to_vec());
        m.psubscribe(1, b"b*".to_vec());
        m.unsubscribe_all(1);
        assert_eq!(m.publish(b"a", b"x"), 0);
        assert_eq!(m.publish(b"bx", b"y"), 0);
    }

    #[tokio::test]
    async fn numsub_and_numpat() {
        let m = PubSubManager::new();
        let _r1 = m.register_subscriber(1);
        let _r2 = m.register_subscriber(2);
        let _r3 = m.register_subscriber(3);
        let _r4 = m.register_subscriber(4);
        let _r5 = m.register_subscriber(5);
        m.subscribe(1, b"a".to_vec());
        m.subscribe(2, b"a".to_vec());
        m.subscribe(3, b"b".to_vec());
        m.psubscribe(4, b"x*".to_vec());
        m.psubscribe(5, b"y*".to_vec());

        let nums = m.pubsub_numsub(&[b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        assert_eq!(nums[0].1, 2);
        assert_eq!(nums[1].1, 1);
        assert_eq!(nums[2].1, 0);

        assert_eq!(m.pubsub_numpat(), 2);

        let chans = m.pubsub_channels(None);
        assert_eq!(chans.len(), 2);
    }
}
