//! Minimal Redis Streams support: XADD / XLEN / XRANGE / XREVRANGE / XREAD.
//! Consumer groups (XGROUP / XREADGROUP / XACK / XPENDING) are not implemented.
//!
//! Storage strategy: each stream is held inside a single `Storage` entry under a new
//! `StreamData` type added to the ValueType enum (see storage.rs).

use std::cmp::Ordering;

/// A stream entry id is (milliseconds, sequence). Strictly increasing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

impl StreamId {
    pub fn min() -> Self { Self { ms: 0, seq: 0 } }
    pub fn max() -> Self { Self { ms: u64::MAX, seq: u64::MAX } }

    /// Format as `ms-seq`.
    pub fn to_bytes(&self) -> Vec<u8> {
        format!("{}-{}", self.ms, self.seq).into_bytes()
    }

    /// Parse a stream ID. Accepts `*` (caller-handled), `-` (min), `+` (max), `ms`, `ms-seq`.
    /// Returns None on `*`.
    pub fn parse(s: &[u8]) -> Result<Option<Self>, &'static str> {
        if s == b"*" { return Ok(None); }
        if s == b"-" { return Ok(Some(Self::min())); }
        if s == b"+" { return Ok(Some(Self::max())); }
        let txt = std::str::from_utf8(s).map_err(|_| "invalid stream id")?;
        if let Some((ms_s, seq_s)) = txt.split_once('-') {
            let ms: u64 = ms_s.parse().map_err(|_| "invalid ms")?;
            let seq: u64 = seq_s.parse().map_err(|_| "invalid seq")?;
            Ok(Some(Self { ms, seq }))
        } else {
            let ms: u64 = txt.parse().map_err(|_| "invalid ms")?;
            Ok(Some(Self { ms, seq: 0 }))
        }
    }
}

/// Consumer-group state: per-consumer pending entries lists (PEL) and last-delivered id.
#[derive(Debug, Clone, Default)]
pub struct ConsumerGroup {
    /// Last id delivered to ANY consumer in this group (advances on XREADGROUP).
    pub last_delivered_id: StreamId,
    /// Pending Entries List: consumer -> list of (id, delivery_count, delivered_ms).
    pub consumers: std::collections::HashMap<Vec<u8>, Vec<PendingEntry>>,
}

#[derive(Debug, Clone, Copy)]
pub struct PendingEntry {
    pub id: StreamId,
    pub delivery_count: u32,
    pub delivered_ms: u64,
}

#[derive(Debug, Clone)]
pub struct StreamData {
    /// Entries in insertion (monotonic ID) order.
    pub entries: Vec<(StreamId, Vec<(Vec<u8>, Vec<u8>)>)>,
    /// Last assigned id, used to derive next when client sends `*`.
    pub last_id: StreamId,
    /// Named consumer groups attached to this stream.
    pub groups: std::collections::HashMap<Vec<u8>, ConsumerGroup>,
}

impl Default for StreamData {
    fn default() -> Self {
        Self { entries: Vec::new(), last_id: StreamId::min(), groups: std::collections::HashMap::new() }
    }
}

impl StreamData {
    /// XGROUP CREATE: register a new consumer group on this stream.
    /// `start_id` is the last-delivered-id (entries strictly after this id are deliverable).
    /// Use `$` to mean "current last id".
    pub fn group_create(&mut self, name: Vec<u8>, start_id: Option<StreamId>) -> Result<(), &'static str> {
        if self.groups.contains_key(&name) {
            return Err("BUSYGROUP Consumer Group name already exists");
        }
        let last = start_id.unwrap_or(self.last_id);
        self.groups.insert(name, ConsumerGroup {
            last_delivered_id: last,
            consumers: std::collections::HashMap::new(),
        });
        Ok(())
    }

    /// XGROUP DESTROY.
    pub fn group_destroy(&mut self, name: &[u8]) -> bool {
        self.groups.remove(name).is_some()
    }

    /// XREADGROUP read: deliver up to `count` entries strictly after the group's last-delivered-id
    /// to the given consumer. Tracks each delivered id in the consumer's PEL.
    /// Returns the delivered (id, fields) pairs.
    pub fn group_read(&mut self, group_name: &[u8], consumer: Vec<u8>, count: Option<usize>, now_ms: u64) -> Result<Vec<(StreamId, Vec<(Vec<u8>, Vec<u8>)>)>, &'static str> {
        let g = self.groups.get_mut(group_name).ok_or("NOGROUP No such consumer group")?;
        let limit = count.unwrap_or(usize::MAX);
        let mut delivered: Vec<(StreamId, Vec<(Vec<u8>, Vec<u8>)>)> = Vec::new();
        let mut new_last = g.last_delivered_id;
        for (id, fields) in self.entries.iter() {
            if delivered.len() >= limit { break; }
            if *id <= g.last_delivered_id { continue; }
            delivered.push((*id, fields.clone()));
            new_last = *id;
        }
        if delivered.is_empty() { return Ok(vec![]); }
        // Mutably borrow group again to record PEL entries (split borrow is fine in a fresh block).
        let g = self.groups.get_mut(group_name).unwrap();
        g.last_delivered_id = new_last;
        let pel = g.consumers.entry(consumer).or_insert_with(Vec::new);
        for (id, _) in &delivered {
            pel.push(PendingEntry { id: *id, delivery_count: 1, delivered_ms: now_ms });
        }
        Ok(delivered)
    }

    /// XACK: mark ids as processed. Returns count of ids successfully removed from the PEL.
    pub fn group_ack(&mut self, group_name: &[u8], ids: &[StreamId]) -> Result<i64, &'static str> {
        let g = self.groups.get_mut(group_name).ok_or("NOGROUP No such consumer group")?;
        let mut count = 0i64;
        for pel in g.consumers.values_mut() {
            let before = pel.len();
            pel.retain(|e| !ids.contains(&e.id));
            count += (before - pel.len()) as i64;
        }
        Ok(count)
    }

    /// XPENDING summary: returns (total_pending, min_id, max_id, per_consumer_counts).
    pub fn group_pending_summary(&self, group_name: &[u8]) -> Result<(i64, Option<StreamId>, Option<StreamId>, Vec<(Vec<u8>, i64)>), &'static str> {
        let g = self.groups.get(group_name).ok_or("NOGROUP No such consumer group")?;
        let mut total = 0i64;
        let mut min = None;
        let mut max = None;
        let mut per: Vec<(Vec<u8>, i64)> = Vec::new();
        for (consumer, pel) in &g.consumers {
            if pel.is_empty() { continue; }
            per.push((consumer.clone(), pel.len() as i64));
            total += pel.len() as i64;
            for e in pel {
                min = Some(min.map(|m: StreamId| m.min(e.id)).unwrap_or(e.id));
                max = Some(max.map(|m: StreamId| m.max(e.id)).unwrap_or(e.id));
            }
        }
        Ok((total, min, max, per))
    }
}

impl StreamData {
    pub fn new() -> Self { Self::default() }
    pub fn len(&self) -> usize { self.entries.len() }

    /// Append an entry. If `id` is None (client sent `*`), generate the next id.
    /// If `id` is Some, it must be strictly greater than `last_id`.
    pub fn add(&mut self, id: Option<StreamId>, fields: Vec<(Vec<u8>, Vec<u8>)>, now_ms: u64) -> Result<StreamId, &'static str> {
        let new_id = match id {
            Some(req) => {
                // First entry can have any id; subsequent must be strictly greater.
                if !self.entries.is_empty() && req <= self.last_id {
                    return Err("ERR The ID specified in XADD is equal or smaller than the target stream top item");
                }
                req
            }
            None => {
                if now_ms > self.last_id.ms {
                    StreamId { ms: now_ms, seq: 0 }
                } else {
                    StreamId { ms: self.last_id.ms, seq: self.last_id.seq + 1 }
                }
            }
        };
        self.last_id = new_id;
        self.entries.push((new_id, fields));
        Ok(new_id)
    }

    pub fn range(&self, start: StreamId, end: StreamId, count: Option<usize>) -> Vec<&(StreamId, Vec<(Vec<u8>, Vec<u8>)>)> {
        let limit = count.unwrap_or(usize::MAX);
        self.entries.iter()
            .filter(|(id, _)| *id >= start && *id <= end)
            .take(limit)
            .collect()
    }

    pub fn revrange(&self, end: StreamId, start: StreamId, count: Option<usize>) -> Vec<&(StreamId, Vec<(Vec<u8>, Vec<u8>)>)> {
        let limit = count.unwrap_or(usize::MAX);
        self.entries.iter().rev()
            .filter(|(id, _)| *id >= start && *id <= end)
            .take(limit)
            .collect()
    }

    /// Entries with id strictly greater than `after`.
    pub fn after(&self, after: StreamId, count: Option<usize>) -> Vec<&(StreamId, Vec<(Vec<u8>, Vec<u8>)>)> {
        let limit = count.unwrap_or(usize::MAX);
        // Binary search would be ideal; linear is fine for typical sizes.
        self.entries.iter()
            .filter(|(id, _)| id.cmp(&after) == Ordering::Greater)
            .take(limit)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ids() {
        assert_eq!(StreamId::parse(b"*").unwrap(), None);
        assert_eq!(StreamId::parse(b"-").unwrap(), Some(StreamId::min()));
        assert_eq!(StreamId::parse(b"+").unwrap(), Some(StreamId::max()));
        assert_eq!(StreamId::parse(b"1234").unwrap(), Some(StreamId { ms: 1234, seq: 0 }));
        assert_eq!(StreamId::parse(b"1234-5").unwrap(), Some(StreamId { ms: 1234, seq: 5 }));
    }

    #[test]
    fn xadd_auto_id_monotonic() {
        let mut s = StreamData::new();
        let a = s.add(None, vec![(b"k".to_vec(), b"v1".to_vec())], 1000).unwrap();
        let b = s.add(None, vec![(b"k".to_vec(), b"v2".to_vec())], 1000).unwrap();
        let c = s.add(None, vec![(b"k".to_vec(), b"v3".to_vec())], 1001).unwrap();
        assert!(a < b);
        assert!(b < c);
        assert_eq!(b.ms, 1000);
        assert_eq!(b.seq, 1);
        assert_eq!(c.ms, 1001);
        assert_eq!(c.seq, 0);
    }

    #[test]
    fn xadd_explicit_id_rejects_regression() {
        let mut s = StreamData::new();
        s.add(Some(StreamId { ms: 10, seq: 0 }), vec![], 1000).unwrap();
        assert!(s.add(Some(StreamId { ms: 5, seq: 0 }), vec![], 1000).is_err());
        assert!(s.add(Some(StreamId { ms: 10, seq: 0 }), vec![], 1000).is_err());
    }

    #[test]
    fn xrange_and_xrevrange() {
        let mut s = StreamData::new();
        for i in 0..5u64 {
            s.add(Some(StreamId { ms: i * 100, seq: 0 }), vec![], 0).unwrap();
        }
        let r = s.range(StreamId::min(), StreamId::max(), None);
        assert_eq!(r.len(), 5);
        let r2 = s.range(StreamId { ms: 100, seq: 0 }, StreamId { ms: 300, seq: 0 }, None);
        assert_eq!(r2.len(), 3);
        let rr = s.revrange(StreamId::max(), StreamId::min(), Some(2));
        assert_eq!(rr.len(), 2);
        assert_eq!(rr[0].0.ms, 400);
    }

    #[test]
    fn after_skips_consumed_ids() {
        let mut s = StreamData::new();
        for i in 0..5u64 {
            s.add(Some(StreamId { ms: i, seq: 0 }), vec![], 0).unwrap();
        }
        let r = s.after(StreamId { ms: 1, seq: 0 }, None);
        assert_eq!(r.len(), 3);
        assert_eq!(r[0].0.ms, 2);
    }
}
