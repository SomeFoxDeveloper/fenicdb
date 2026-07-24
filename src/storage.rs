use ahash::AHashMap;
use std::collections::{VecDeque, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

// Pre-allocation capacity - can be reduced with FENICDB_LOWMEM=1
fn initial_capacity() -> usize {
    if std::env::var("FENICDB_LOWMEM").is_ok() {
        1024  // Low memory mode: 1K entries (saves ~50MB)
    } else {
        1024 * 64  // Default: 64K entries pre-allocated
    }
}

/// Get current timestamp in milliseconds
#[inline(always)]
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Value types supported by FenicDB
#[derive(Debug, Clone)]
pub enum ValueType {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
    Hash(AHashMap<Vec<u8>, Vec<u8>>),
    /// Set: unordered collection of unique members
    Set(HashSet<Vec<u8>>),
    /// Sorted set: member -> score (ordered by score for leaderboards)
    SortedSet(SortedSetData),
}

/// Sorted set data structure: efficient O(log n) operations
#[derive(Debug, Clone, Default)]
pub struct SortedSetData {
    /// Member -> Score mapping
    pub members: AHashMap<Vec<u8>, f64>,
    /// Score -> Members (for range queries, uses BTreeMap for ordering)
    pub scores: std::collections::BTreeMap<OrderedFloat, Vec<Vec<u8>>>,
}

/// Wrapper for f64 that implements Ord (for BTreeMap)
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OrderedFloat(pub f64);

impl Eq for OrderedFloat {}
impl PartialOrd for OrderedFloat {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for OrderedFloat {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.partial_cmp(&other.0).unwrap_or(std::cmp::Ordering::Equal)
    }
}

/// Lex bound for ZRANGEBYLEX / ZLEXCOUNT. Parses Redis-style "-", "+", "[member", "(member".
#[derive(Debug, Clone, PartialEq)]
pub enum LexBound {
    NegInf,
    PosInf,
    Inclusive(Vec<u8>),
    Exclusive(Vec<u8>),
}

impl LexBound {
    pub fn parse(s: &[u8]) -> Result<Self, &'static str> {
        if s == b"-" { return Ok(LexBound::NegInf); }
        if s == b"+" { return Ok(LexBound::PosInf); }
        if s.is_empty() { return Err("empty lex bound"); }
        match s[0] {
            b'[' => Ok(LexBound::Inclusive(s[1..].to_vec())),
            b'(' => Ok(LexBound::Exclusive(s[1..].to_vec())),
            _ => Err("lex bound must start with [ ( - or +"),
        }
    }

    /// True if `member` satisfies this lower bound.
    pub fn allows_lower(&self, member: &[u8]) -> bool {
        match self {
            LexBound::NegInf => true,
            LexBound::PosInf => false,
            LexBound::Inclusive(b) => member >= b.as_slice(),
            LexBound::Exclusive(b) => member > b.as_slice(),
        }
    }

    /// True if `member` satisfies this upper bound.
    pub fn allows_upper(&self, member: &[u8]) -> bool {
        match self {
            LexBound::PosInf => true,
            LexBound::NegInf => false,
            LexBound::Inclusive(b) => member <= b.as_slice(),
            LexBound::Exclusive(b) => member < b.as_slice(),
        }
    }
}

/// Aggregation function for ZUNIONSTORE / ZINTERSTORE.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ZAggregate { Sum, Min, Max }

/// ZADD flags.
#[derive(Debug, Clone, Copy, Default)]
pub struct ZAddFlags {
    pub xx: bool,
    pub nx: bool,
    pub gt: bool,
    pub lt: bool,
    pub ch: bool,
    pub incr: bool,
}

/// Bound for ZRANGEBYSCORE / ZCOUNT. Parse from a Redis-style string like
/// `"-inf"`, `"+inf"`, `"5"`, or `"(5"` (exclusive).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ScoreBound {
    NegInf,
    PosInf,
    Inclusive(f64),
    Exclusive(f64),
}

impl ScoreBound {
    pub fn parse(s: &[u8]) -> Result<Self, &'static str> {
        if s == b"-inf" || s == b"-INF" { return Ok(ScoreBound::NegInf); }
        if s == b"+inf" || s == b"+INF" || s == b"inf" { return Ok(ScoreBound::PosInf); }
        let (excl, rest) = if !s.is_empty() && s[0] == b'(' { (true, &s[1..]) } else { (false, s) };
        let txt = std::str::from_utf8(rest).map_err(|_| "min or max is not a float")?;
        let v: f64 = txt.parse().map_err(|_| "min or max is not a float")?;
        Ok(if excl { ScoreBound::Exclusive(v) } else { ScoreBound::Inclusive(v) })
    }

    /// True if `score` satisfies this bound interpreted as a LOWER bound.
    #[inline]
    pub fn allows(&self, score: f64) -> bool {
        match self {
            ScoreBound::NegInf => true,
            ScoreBound::PosInf => false,
            ScoreBound::Inclusive(v) => score >= *v,
            ScoreBound::Exclusive(v) => score > *v,
        }
    }

    /// True if `score` satisfies this bound interpreted as an UPPER bound.
    #[inline]
    pub fn allows_upper(&self, score: f64) -> bool {
        match self {
            ScoreBound::PosInf => true,
            ScoreBound::NegInf => false,
            ScoreBound::Inclusive(v) => score <= *v,
            ScoreBound::Exclusive(v) => score < *v,
        }
    }
}

impl ValueType {
    #[inline(always)]
    pub fn type_name(&self) -> &'static str {
        match self {
            ValueType::String(_) => "string",
            ValueType::List(_) => "list",
            ValueType::Hash(_) => "hash",
            ValueType::Set(_) => "set",
            ValueType::SortedSet(_) => "zset",
        }
    }
}

/// Storage entry with optional expiration
#[derive(Debug, Clone)]
pub struct StorageEntry {
    pub value: ValueType,
    pub expires_at: Option<u64>,  // Expiry timestamp in ms, None = no expiry
}

impl StorageEntry {
    #[inline(always)]
    pub fn string(value: Vec<u8>) -> Self {
        Self { value: ValueType::String(value), expires_at: None }
    }
    
    #[inline(always)]
    pub fn string_with_ttl(value: Vec<u8>, expires_at: u64) -> Self {
        Self { value: ValueType::String(value), expires_at: Some(expires_at) }
    }
    
    #[inline(always)]
    pub fn list() -> Self {
        Self { value: ValueType::List(VecDeque::new()), expires_at: None }
    }
    
    #[inline(always)]
    pub fn hash() -> Self {
        Self { value: ValueType::Hash(AHashMap::new()), expires_at: None }
    }
    
    #[inline(always)]
    pub fn is_expired(&self) -> bool {
        match self.expires_at {
            Some(exp) => now_ms() >= exp,
            None => false,
        }
    }
    
    #[inline(always)]
    pub fn ttl_ms(&self) -> i64 {
        match self.expires_at {
            Some(exp) => {
                let now = now_ms();
                if now >= exp { -2 } else { (exp - now) as i64 }
            }
            None => -1,
        }
    }
}

/// Number of databases (Redis convention is 16, configurable via FENICDB_DATABASES).
pub const NUM_DATABASES: usize = 16;

pub struct Storage {
    /// One map per database. Index = current_db.
    dbs: Vec<AHashMap<u64, StorageEntry>>,
    /// Currently-selected database for this Storage handle. Mutated by `select_db`.
    pub current_db: usize,
}

impl Storage {
    #[inline(always)]
    pub fn new() -> Self {
        let mut dbs = Vec::with_capacity(NUM_DATABASES);
        for i in 0..NUM_DATABASES {
            // Only DB 0 gets the larger initial capacity — others start small.
            dbs.push(if i == 0 {
                AHashMap::with_capacity(initial_capacity())
            } else {
                AHashMap::new()
            });
        }
        Self { dbs, current_db: 0 }
    }

    /// SELECT db — switch the active database for this connection's view.
    /// Returns false if `db` is out of range.
    #[inline]
    pub fn select_db(&mut self, db: usize) -> bool {
        if db >= NUM_DATABASES { return false; }
        self.current_db = db;
        true
    }

    /// SWAPDB — exchange two databases' contents.
    pub fn swap_db(&mut self, a: usize, b: usize) -> bool {
        if a >= NUM_DATABASES || b >= NUM_DATABASES { return false; }
        self.dbs.swap(a, b);
        true
    }

    /// Total keys across all DBs (for DBSIZE-all introspection).
    pub fn total_keys_all_dbs(&self) -> usize {
        self.dbs.iter().map(|m| m.len()).sum()
    }

    /// Iterate non-expired entries from a specific DB (for multi-DB RDB save).
    pub fn iter_db_entries(&self, db: usize) -> impl Iterator<Item = (u64, &StorageEntry)> {
        self.dbs.get(db).into_iter().flat_map(|m| {
            m.iter().filter(|(_, e)| !e.is_expired()).map(|(k, e)| (*k, e))
        })
    }

    /// True if DB `db` has zero non-expired entries.
    pub fn db_is_empty(&self, db: usize) -> bool {
        self.dbs.get(db).map(|m| m.values().all(|e| e.is_expired())).unwrap_or(true)
    }

    // For backward compatibility with code that referenced `self.dbs[self.current_db]`, we expose accessors
    // to the current DB. Internal mutators use the macro patterns `self.dbs[self.current_db]`.

    // ========== String Operations ==========
    
    #[inline(always)]
    pub fn set(&mut self, key: u64, value: Vec<u8>) {
        self.dbs[self.current_db].insert(key, StorageEntry::string(value));
    }
    
    #[inline(always)]
    pub fn set_with_ttl(&mut self, key: u64, value: Vec<u8>, expires_at: u64) {
        self.dbs[self.current_db].insert(key, StorageEntry::string_with_ttl(value, expires_at));
    }

    /// Set a full entry directly (used for AOF rewrite/restore)
    #[inline(always)]
    pub fn set_entry(&mut self, key: u64, entry: StorageEntry) {
        self.dbs[self.current_db].insert(key, entry);
    }

    #[inline(always)]
    pub fn get(&self, key: u64) -> Option<&Vec<u8>> {
        self.dbs[self.current_db].get(&key).and_then(|entry| {
            if entry.is_expired() {
                None
            } else {
                match &entry.value {
                    ValueType::String(v) => Some(v),
                    _ => None,
                }
            }
        })
    }
    
    /// Get mutable reference - used internally
    pub fn get_entry_mut(&mut self, key: u64) -> Option<&mut StorageEntry> {
        // Check expiration and remove if expired
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() {
                self.dbs[self.current_db].remove(&key);
                return None;
            }
        }
        self.dbs[self.current_db].get_mut(&key)
    }
    
    /// Get entry for read
    pub fn get_entry(&self, key: u64) -> Option<&StorageEntry> {
        self.dbs[self.current_db].get(&key).filter(|e| !e.is_expired())
    }

    #[inline(always)]
    pub fn del(&mut self, key: u64) -> bool {
        self.dbs[self.current_db].remove(&key).is_some()
    }
    
    #[inline(always)]
    pub fn exists(&self, key: u64) -> bool {
        self.dbs[self.current_db].get(&key).map(|e| !e.is_expired()).unwrap_or(false)
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.dbs[self.current_db].len()
    }

    #[inline(always)]
    pub fn clear(&mut self) {
        self.dbs[self.current_db].clear();
    }
    
    /// Calculate approximate memory usage of all stored data
    pub fn memory_size(&self) -> usize {
        let mut total = 0usize;
        for entry in self.dbs[self.current_db].values() {
            total += match &entry.value {
                ValueType::String(v) => v.len() + 8, // data + key hash
                ValueType::List(l) => l.iter().map(|v| v.len()).sum::<usize>() + 8,
                ValueType::Hash(h) => h.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>() + 8,
                ValueType::Set(s) => s.iter().map(|m| m.len()).sum::<usize>() + 8,
                ValueType::SortedSet(s) => s.members.iter().map(|(k, _)| k.len() + 8).sum::<usize>() + 8,
            };
        }
        total
    }
    
    // ========== TTL Operations ==========
    
    /// Set expiration on a key (seconds from now)
    pub fn expire(&mut self, key: u64, seconds: u64) -> bool {
        if let Some(entry) = self.dbs[self.current_db].get_mut(&key) {
            if entry.is_expired() {
                self.dbs[self.current_db].remove(&key);
                return false;
            }
            entry.expires_at = Some(now_ms() + seconds * 1000);
            true
        } else {
            false
        }
    }
    
    /// Set expiration on a key (milliseconds from now)
    pub fn pexpire(&mut self, key: u64, milliseconds: u64) -> bool {
        if let Some(entry) = self.dbs[self.current_db].get_mut(&key) {
            if entry.is_expired() {
                self.dbs[self.current_db].remove(&key);
                return false;
            }
            entry.expires_at = Some(now_ms() + milliseconds);
            true
        } else {
            false
        }
    }
    
    /// Get TTL in seconds (-1 = no ttl, -2 = key doesn't exist)
    pub fn ttl(&self, key: u64) -> i64 {
        match self.dbs[self.current_db].get(&key) {
            Some(entry) => {
                let ttl_ms = entry.ttl_ms();
                if ttl_ms == -1 { -1 }
                else if ttl_ms == -2 { -2 }
                else { (ttl_ms / 1000).max(0) }
            }
            None => -2,
        }
    }
    
    /// Get TTL in milliseconds (-1 = no ttl, -2 = key doesn't exist)
    pub fn pttl(&self, key: u64) -> i64 {
        match self.dbs[self.current_db].get(&key) {
            Some(entry) => entry.ttl_ms(),
            None => -2,
        }
    }
    
    /// Remove expiration from key
    pub fn persist(&mut self, key: u64) -> bool {
        if let Some(entry) = self.dbs[self.current_db].get_mut(&key) {
            if entry.is_expired() {
                self.dbs[self.current_db].remove(&key);
                return false;
            }
            if entry.expires_at.is_some() {
                entry.expires_at = None;
                return true;
            }
        }
        false
    }
    
    // ========== List Operations ==========
    
    /// Push values to the left (head) of a list
    pub fn lpush(&mut self, key: u64, values: Vec<Vec<u8>>) -> i64 {
        let entry = self.dbs[self.current_db].entry(key).or_insert_with(StorageEntry::list);
        
        if entry.is_expired() {
            *entry = StorageEntry::list();
        }
        
        match &mut entry.value {
            ValueType::List(list) => {
                // Push to front in order (each pushes to front, so order is automatically reversed)
                for v in values {
                    list.push_front(v);
                }
                list.len() as i64
            }
            _ => -1, // Wrong type
        }
    }
    
    /// Push values to the right (tail) of a list
    pub fn rpush(&mut self, key: u64, values: Vec<Vec<u8>>) -> i64 {
        let entry = self.dbs[self.current_db].entry(key).or_insert_with(StorageEntry::list);
        
        if entry.is_expired() {
            *entry = StorageEntry::list();
        }
        
        match &mut entry.value {
            ValueType::List(list) => {
                for v in values {
                    list.push_back(v);
                }
                list.len() as i64
            }
            _ => -1,
        }
    }

    
    /// Pop from left (head)
    pub fn lpop(&mut self, key: u64, count: usize) -> Vec<Vec<u8>> {
        let mut result = Vec::with_capacity(count);
        
        if let Some(entry) = self.dbs[self.current_db].get_mut(&key) {
            if entry.is_expired() {
                self.dbs[self.current_db].remove(&key);
                return result;
            }
            
            if let ValueType::List(list) = &mut entry.value {
                for _ in 0..count {
                    if let Some(v) = list.pop_front() {
                        result.push(v);
                    } else {
                        break;
                    }
                }
                // Remove key if list is empty
                if list.is_empty() {
                    self.dbs[self.current_db].remove(&key);
                }
            }
        }
        result
    }
    
    /// Pop from right (tail)
    pub fn rpop(&mut self, key: u64, count: usize) -> Vec<Vec<u8>> {
        let mut result = Vec::with_capacity(count);
        
        if let Some(entry) = self.dbs[self.current_db].get_mut(&key) {
            if entry.is_expired() {
                self.dbs[self.current_db].remove(&key);
                return result;
            }
            
            if let ValueType::List(list) = &mut entry.value {
                for _ in 0..count {
                    if let Some(v) = list.pop_back() {
                        result.push(v);
                    } else {
                        break;
                    }
                }
                if list.is_empty() {
                    self.dbs[self.current_db].remove(&key);
                }
            }
        }
        result
    }
    
    /// Get range of elements from list
    pub fn lrange(&self, key: u64, start: i64, stop: i64) -> Vec<Vec<u8>> {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() {
                return vec![];
            }
            
            if let ValueType::List(list) = &entry.value {
                let len = list.len() as i64;
                if len == 0 { return vec![]; }
                
                // Handle negative indices
                let start_idx = if start < 0 { (len + start).max(0) } else { start.min(len) } as usize;
                let stop_idx = if stop < 0 { (len + stop + 1).max(0) } else { (stop + 1).min(len) } as usize;
                
                if start_idx >= stop_idx { return vec![]; }
                
                list.iter()
                    .skip(start_idx)
                    .take(stop_idx - start_idx)
                    .cloned()
                    .collect()
            } else {
                vec![]
            }
        } else {
            vec![]
        }
    }
    
    /// Get list length
    pub fn llen(&self, key: u64) -> i64 {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return 0; }
            
            match &entry.value {
                ValueType::List(list) => list.len() as i64,
                _ => -1, // Wrong type
            }
        } else {
            0
        }
    }
    
    /// Get element by index
    pub fn lindex(&self, key: u64, index: i64) -> Option<Vec<u8>> {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return None; }
            
            if let ValueType::List(list) = &entry.value {
                let len = list.len() as i64;
                let idx = if index < 0 { len + index } else { index };
                
                if idx >= 0 && idx < len {
                    return list.get(idx as usize).cloned();
                }
            }
        }
        None
    }
    
    // ========== Hash Operations ==========
    
    /// Set hash fields
    pub fn hset(&mut self, key: u64, fields: Vec<(Vec<u8>, Vec<u8>)>) -> i64 {
        let entry = self.dbs[self.current_db].entry(key).or_insert_with(StorageEntry::hash);
        
        if entry.is_expired() {
            *entry = StorageEntry::hash();
        }
        
        match &mut entry.value {
            ValueType::Hash(hash) => {
                let mut new_fields = 0i64;
                for (field, value) in fields {
                    if !hash.contains_key(&field) {
                        new_fields += 1;
                    }
                    hash.insert(field, value);
                }
                new_fields
            }
            _ => -1,
        }
    }
    
    /// Get hash field
    pub fn hget(&self, key: u64, field: &[u8]) -> Option<Vec<u8>> {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return None; }
            
            if let ValueType::Hash(hash) = &entry.value {
                return hash.get(field).cloned();
            }
        }
        None
    }
    
    /// Delete hash fields
    pub fn hdel(&mut self, key: u64, fields: &[Vec<u8>]) -> i64 {
        if let Some(entry) = self.dbs[self.current_db].get_mut(&key) {
            if entry.is_expired() {
                self.dbs[self.current_db].remove(&key);
                return 0;
            }
            
            if let ValueType::Hash(hash) = &mut entry.value {
                let deleted = fields.iter().filter(|f| hash.remove(*f).is_some()).count() as i64;
                if hash.is_empty() {
                    self.dbs[self.current_db].remove(&key);
                }
                return deleted;
            }
        }
        0
    }
    
    /// Get all hash fields and values
    pub fn hgetall(&self, key: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return vec![]; }
            
            if let ValueType::Hash(hash) = &entry.value {
                return hash.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            }
        }
        vec![]
    }
    
    /// Get hash keys
    pub fn hkeys(&self, key: u64) -> Vec<Vec<u8>> {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return vec![]; }
            
            if let ValueType::Hash(hash) = &entry.value {
                return hash.keys().cloned().collect();
            }
        }
        vec![]
    }
    
    /// Get hash values
    pub fn hvals(&self, key: u64) -> Vec<Vec<u8>> {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return vec![]; }
            
            if let ValueType::Hash(hash) = &entry.value {
                return hash.values().cloned().collect();
            }
        }
        vec![]
    }
    
    /// Get hash length
    pub fn hlen(&self, key: u64) -> i64 {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return 0; }
            
            match &entry.value {
                ValueType::Hash(hash) => hash.len() as i64,
                _ => -1,
            }
        } else {
            0
        }
    }
    
    /// Check if hash field exists
    pub fn hexists(&self, key: u64, field: &[u8]) -> bool {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return false; }
            
            if let ValueType::Hash(hash) = &entry.value {
                return hash.contains_key(field);
            }
        }
        false
    }
    
    // ========== Type checking ==========
    
    /// Get the type of a key
    pub fn get_type(&self, key: u64) -> Option<&'static str> {
        self.dbs[self.current_db].get(&key).and_then(|e| {
            if e.is_expired() { None } else { Some(e.value.type_name()) }
        })
    }

    /// Real Redis `OBJECT ENCODING` answer.
    /// - String: `int` (if parses as i64) / `embstr` (≤44 bytes) / `raw`
    /// - List:   `listpack` (≤128 items) / `quicklist`
    /// - Hash:   `listpack` (≤128 fields AND all field+value ≤64 bytes) / `hashtable`
    /// - Set:    `intset` (all i64-parseable AND ≤512) / `listpack` (≤128) / `hashtable`
    /// - ZSet:   `listpack` (≤128 AND all members ≤64 bytes) / `skiplist`
    pub fn object_encoding(&self, key: u64) -> Option<&'static str> {
        let e = self.dbs[self.current_db].get(&key)?;
        if e.is_expired() { return None; }
        match &e.value {
            ValueType::String(v) => {
                if std::str::from_utf8(v).ok().and_then(|s| s.parse::<i64>().ok()).is_some() {
                    Some("int")
                } else if v.len() <= 44 {
                    Some("embstr")
                } else {
                    Some("raw")
                }
            }
            ValueType::List(l) => {
                if l.len() <= 128 && l.iter().all(|item| item.len() <= 64) {
                    Some("listpack")
                } else {
                    Some("quicklist")
                }
            }
            ValueType::Hash(h) => {
                if h.len() <= 128 && h.iter().all(|(k, v)| k.len() <= 64 && v.len() <= 64) {
                    Some("listpack")
                } else {
                    Some("hashtable")
                }
            }
            ValueType::Set(s) => {
                let all_int = s.iter().all(|m| std::str::from_utf8(m).ok().and_then(|t| t.parse::<i64>().ok()).is_some());
                if all_int && s.len() <= 512 {
                    Some("intset")
                } else if s.len() <= 128 && s.iter().all(|m| m.len() <= 64) {
                    Some("listpack")
                } else {
                    Some("hashtable")
                }
            }
            ValueType::SortedSet(z) => {
                if z.members.len() <= 128 && z.members.keys().all(|m| m.len() <= 64) {
                    Some("listpack")
                } else {
                    Some("skiplist")
                }
            }
        }
    }
    
    // ========== Iteration for AOF rewrite ==========
    
    /// Iterate over all non-expired entries (for AOF rewrite)
    pub fn iter_entries(&self) -> impl Iterator<Item = (u64, &StorageEntry)> {
        self.dbs[self.current_db].iter()
            .filter(|(_, e)| !e.is_expired())
            .map(|(k, v)| (*k, v))
    }
    
    /// Clean up expired keys (passive expiration during idle time)
    pub fn cleanup_expired(&mut self, max_keys: usize) -> usize {
        let now = now_ms();
        let expired: Vec<u64> = self.dbs[self.current_db].iter()
            .filter(|(_, e)| e.expires_at.map(|exp| now >= exp).unwrap_or(false))
            .take(max_keys)
            .map(|(k, _)| *k)
            .collect();
        
        let count = expired.len();
        for key in expired {
            self.dbs[self.current_db].remove(&key);
        }
        count
    }
    
    // ========== Sorted Set Operations ==========
    
    /// Add members with scores to a sorted set (ZADD)
    pub fn zadd(&mut self, key: u64, members: Vec<(f64, Vec<u8>)>) -> i64 {
        let entry = self.dbs[self.current_db].entry(key).or_insert_with(|| StorageEntry {
            value: ValueType::SortedSet(SortedSetData::default()),
            expires_at: None,
        });
        
        if entry.is_expired() {
            *entry = StorageEntry {
                value: ValueType::SortedSet(SortedSetData::default()),
                expires_at: None,
            };
        }
        
        match &mut entry.value {
            ValueType::SortedSet(zset) => {
                let mut added = 0i64;
                for (score, member) in members {
                    // Check if member already exists
                    if let Some(&old_score) = zset.members.get(&member) {
                        // Remove from old score bucket
                        if let Some(bucket) = zset.scores.get_mut(&OrderedFloat(old_score)) {
                            bucket.retain(|m| m != &member);
                            if bucket.is_empty() {
                                zset.scores.remove(&OrderedFloat(old_score));
                            }
                        }
                    } else {
                        added += 1;
                    }
                    
                    // Insert with new score
                    zset.members.insert(member.clone(), score);
                    zset.scores.entry(OrderedFloat(score))
                        .or_insert_with(Vec::new)
                        .push(member);
                }
                added
            }
            _ => -1, // Wrong type
        }
    }
    
    /// Get range of members by rank (ZRANGE)
    pub fn zrange(&self, key: u64, start: i64, stop: i64, with_scores: bool) -> Vec<(Vec<u8>, Option<f64>)> {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return vec![]; }
            
            if let ValueType::SortedSet(zset) = &entry.value {
                let len = zset.members.len() as i64;
                if len == 0 { return vec![]; }
                
                // Handle negative indices
                let start_idx = if start < 0 { (len + start).max(0) } else { start.min(len) } as usize;
                let stop_idx = if stop < 0 { (len + stop + 1).max(0) } else { (stop + 1).min(len) } as usize;
                
                if start_idx >= stop_idx { return vec![]; }
                
                // Collect all members sorted by score
                let mut all_members: Vec<_> = zset.scores.iter()
                    .flat_map(|(score, members)| members.iter().map(move |m| (m.clone(), score.0)))
                    .collect();
                
                all_members.into_iter()
                    .skip(start_idx)
                    .take(stop_idx - start_idx)
                    .map(|(m, s)| (m, if with_scores { Some(s) } else { None }))
                    .collect()
            } else {
                vec![]
            }
        } else {
            vec![]
        }
    }
    
    /// Get range of members by rank in reverse order (ZREVRANGE)
    pub fn zrevrange(&self, key: u64, start: i64, stop: i64, with_scores: bool) -> Vec<(Vec<u8>, Option<f64>)> {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return vec![]; }
            
            if let ValueType::SortedSet(zset) = &entry.value {
                let len = zset.members.len() as i64;
                if len == 0 { return vec![]; }
                
                let start_idx = if start < 0 { (len + start).max(0) } else { start.min(len) } as usize;
                let stop_idx = if stop < 0 { (len + stop + 1).max(0) } else { (stop + 1).min(len) } as usize;
                
                if start_idx >= stop_idx { return vec![]; }
                
                // Collect in reverse order
                let mut all_members: Vec<_> = zset.scores.iter().rev()
                    .flat_map(|(score, members)| members.iter().map(move |m| (m.clone(), score.0)))
                    .collect();
                
                all_members.into_iter()
                    .skip(start_idx)
                    .take(stop_idx - start_idx)
                    .map(|(m, s)| (m, if with_scores { Some(s) } else { None }))
                    .collect()
            } else {
                vec![]
            }
        } else {
            vec![]
        }
    }
    
    /// Get the score of a member (ZSCORE)
    pub fn zscore(&self, key: u64, member: &[u8]) -> Option<f64> {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return None; }
            
            if let ValueType::SortedSet(zset) = &entry.value {
                return zset.members.get(member).copied();
            }
        }
        None
    }
    
    /// Get the rank of a member (ZRANK, 0-indexed)
    pub fn zrank(&self, key: u64, member: &[u8]) -> Option<i64> {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return None; }
            
            if let ValueType::SortedSet(zset) = &entry.value {
                let score = zset.members.get(member)?;
                let mut rank = 0i64;
                
                for (s, members) in &zset.scores {
                    if s.0 < *score {
                        rank += members.len() as i64;
                    } else if s.0 == *score {
                        for m in members {
                            if m == member {
                                return Some(rank);
                            }
                            rank += 1;
                        }
                    }
                }
            }
        }
        None
    }
    
    /// Get cardinality of sorted set (ZCARD)
    pub fn zcard(&self, key: u64) -> i64 {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return 0; }
            
            if let ValueType::SortedSet(zset) = &entry.value {
                return zset.members.len() as i64;
            }
        }
        0
    }
    
    /// Remove members from sorted set (ZREM)
    pub fn zrem(&mut self, key: u64, members: &[Vec<u8>]) -> i64 {
        if let Some(entry) = self.dbs[self.current_db].get_mut(&key) {
            if entry.is_expired() {
                self.dbs[self.current_db].remove(&key);
                return 0;
            }

            if let ValueType::SortedSet(zset) = &mut entry.value {
                let mut removed = 0i64;
                for member in members {
                    if let Some(score) = zset.members.remove(member) {
                        removed += 1;
                        if let Some(bucket) = zset.scores.get_mut(&OrderedFloat(score)) {
                            bucket.retain(|m| m != member);
                            if bucket.is_empty() {
                                zset.scores.remove(&OrderedFloat(score));
                            }
                        }
                    }
                }

                // Remove key if empty
                if zset.members.is_empty() {
                    self.dbs[self.current_db].remove(&key);
                }

                return removed;
            }
        }
        0
    }

    /// Increment the score of `member` by `increment`. Adds the member if missing.
    /// Returns the new score, or None if the existing key holds a non-zset type.
    pub fn zincrby(&mut self, key: u64, increment: f64, member: Vec<u8>) -> Option<f64> {
        let entry = self.dbs[self.current_db].entry(key).or_insert_with(|| StorageEntry {
            value: ValueType::SortedSet(SortedSetData::default()),
            expires_at: None,
        });
        if entry.is_expired() {
            *entry = StorageEntry {
                value: ValueType::SortedSet(SortedSetData::default()),
                expires_at: None,
            };
        }
        match &mut entry.value {
            ValueType::SortedSet(zset) => {
                let old = zset.members.get(&member).copied();
                let new_score = old.unwrap_or(0.0) + increment;
                if let Some(prev) = old {
                    if let Some(bucket) = zset.scores.get_mut(&OrderedFloat(prev)) {
                        bucket.retain(|m| m != &member);
                        if bucket.is_empty() {
                            zset.scores.remove(&OrderedFloat(prev));
                        }
                    }
                }
                zset.members.insert(member.clone(), new_score);
                zset.scores.entry(OrderedFloat(new_score)).or_insert_with(Vec::new).push(member);
                Some(new_score)
            }
            _ => None,
        }
    }

    /// Reverse-rank: 0-indexed position when sorted by descending score.
    pub fn zrevrank(&self, key: u64, member: &[u8]) -> Option<i64> {
        let rank = self.zrank(key, member)?;
        let card = self.zcard(key);
        Some(card - 1 - rank)
    }

    /// ZRANGEBYSCORE — return members whose score lies within [min, max] (with exclusive bounds supported).
    /// `offset` and `count` mirror the LIMIT clause; pass count = None for unlimited.
    pub fn zrangebyscore(&self, key: u64, min: ScoreBound, max: ScoreBound, with_scores: bool, offset: usize, count: Option<usize>) -> Vec<(Vec<u8>, Option<f64>)> {
        let Some(entry) = self.dbs[self.current_db].get(&key) else { return vec![]; };
        if entry.is_expired() { return vec![]; }
        let ValueType::SortedSet(zset) = &entry.value else { return vec![]; };

        let mut out: Vec<(Vec<u8>, Option<f64>)> = Vec::new();
        let mut emitted = 0usize;
        let limit = count.unwrap_or(usize::MAX);

        for (score, members) in zset.scores.iter() {
            if !min.allows(score.0) {
                continue;
            }
            if !max.allows_upper(score.0) {
                break;
            }
            // Within a single score bucket, deliver members in their stored order (insertion order in this impl).
            for m in members {
                if emitted < offset {
                    emitted += 1;
                    continue;
                }
                if out.len() >= limit {
                    return out;
                }
                out.push((m.clone(), if with_scores { Some(score.0) } else { None }));
            }
        }
        out
    }

    /// ZREVRANGEBYSCORE — same as zrangebyscore but in descending order. Note `max` first then `min`.
    pub fn zrevrangebyscore(&self, key: u64, max: ScoreBound, min: ScoreBound, with_scores: bool, offset: usize, count: Option<usize>) -> Vec<(Vec<u8>, Option<f64>)> {
        let Some(entry) = self.dbs[self.current_db].get(&key) else { return vec![]; };
        if entry.is_expired() { return vec![]; }
        let ValueType::SortedSet(zset) = &entry.value else { return vec![]; };

        let mut out: Vec<(Vec<u8>, Option<f64>)> = Vec::new();
        let mut emitted = 0usize;
        let limit = count.unwrap_or(usize::MAX);

        for (score, members) in zset.scores.iter().rev() {
            if !max.allows_upper(score.0) {
                continue;
            }
            if !min.allows(score.0) {
                break;
            }
            // Reverse-iterate within the bucket to match Redis behavior.
            for m in members.iter().rev() {
                if emitted < offset {
                    emitted += 1;
                    continue;
                }
                if out.len() >= limit {
                    return out;
                }
                out.push((m.clone(), if with_scores { Some(score.0) } else { None }));
            }
        }
        out
    }

    /// ZCOUNT — number of members with score in [min, max].
    pub fn zcount(&self, key: u64, min: ScoreBound, max: ScoreBound) -> i64 {
        let Some(entry) = self.dbs[self.current_db].get(&key) else { return 0; };
        if entry.is_expired() { return 0; }
        let ValueType::SortedSet(zset) = &entry.value else { return 0; };

        let mut n = 0i64;
        for (score, members) in zset.scores.iter() {
            if !min.allows(score.0) { continue; }
            if !max.allows_upper(score.0) { break; }
            n += members.len() as i64;
        }
        n
    }

    /// ZPOPMIN — remove and return the `count` members with the lowest scores.
    pub fn zpopmin(&mut self, key: u64, count: usize) -> Vec<(Vec<u8>, f64)> {
        let Some(entry) = self.dbs[self.current_db].get_mut(&key) else { return vec![]; };
        if entry.is_expired() {
            self.dbs[self.current_db].remove(&key);
            return vec![];
        }
        let ValueType::SortedSet(zset) = &mut entry.value else { return vec![]; };

        let mut popped: Vec<(Vec<u8>, f64)> = Vec::new();
        while popped.len() < count {
            let Some((&score_key, bucket)) = zset.scores.iter_mut().next() else { break; };
            if bucket.is_empty() {
                let sk = score_key;
                zset.scores.remove(&sk);
                continue;
            }
            let member = bucket.remove(0);
            zset.members.remove(&member);
            popped.push((member, score_key.0));
            if bucket.is_empty() {
                let sk = score_key;
                zset.scores.remove(&sk);
            }
        }
        if zset.members.is_empty() {
            self.dbs[self.current_db].remove(&key);
        }
        popped
    }

    /// ZPOPMAX — remove and return the `count` members with the highest scores.
    pub fn zpopmax(&mut self, key: u64, count: usize) -> Vec<(Vec<u8>, f64)> {
        let Some(entry) = self.dbs[self.current_db].get_mut(&key) else { return vec![]; };
        if entry.is_expired() {
            self.dbs[self.current_db].remove(&key);
            return vec![];
        }
        let ValueType::SortedSet(zset) = &mut entry.value else { return vec![]; };

        let mut popped: Vec<(Vec<u8>, f64)> = Vec::new();
        while popped.len() < count {
            let Some((&score_key, bucket)) = zset.scores.iter_mut().next_back() else { break; };
            if bucket.is_empty() {
                let sk = score_key;
                zset.scores.remove(&sk);
                continue;
            }
            let member = bucket.pop().unwrap();
            zset.members.remove(&member);
            popped.push((member, score_key.0));
            if bucket.is_empty() {
                let sk = score_key;
                zset.scores.remove(&sk);
            }
        }
        if zset.members.is_empty() {
            self.dbs[self.current_db].remove(&key);
        }
        popped
    }

    /// ZRANGEBYLEX — members with the same score, lex-ordered, in [min, max].
    /// Redis docs say members must have the same score; we don't enforce that — we just
    /// gather all members and sort lexicographically.
    pub fn zrangebylex(&self, key: u64, min: LexBound, max: LexBound, offset: usize, count: Option<usize>) -> Vec<Vec<u8>> {
        let Some(entry) = self.dbs[self.current_db].get(&key) else { return vec![]; };
        if entry.is_expired() { return vec![]; }
        let ValueType::SortedSet(zset) = &entry.value else { return vec![]; };

        let mut all: Vec<Vec<u8>> = zset.members.keys().cloned().collect();
        all.sort();
        let mut out = Vec::new();
        let mut emitted = 0usize;
        let limit = count.unwrap_or(usize::MAX);
        for m in all {
            if !min.allows_lower(&m) { continue; }
            if !max.allows_upper(&m) { break; }
            if emitted < offset { emitted += 1; continue; }
            if out.len() >= limit { break; }
            out.push(m);
        }
        out
    }

    /// ZLEXCOUNT — number of members in lex range.
    pub fn zlexcount(&self, key: u64, min: LexBound, max: LexBound) -> i64 {
        let Some(entry) = self.dbs[self.current_db].get(&key) else { return 0; };
        if entry.is_expired() { return 0; }
        let ValueType::SortedSet(zset) = &entry.value else { return 0; };

        let mut all: Vec<&Vec<u8>> = zset.members.keys().collect();
        all.sort();
        let mut n = 0i64;
        for m in all {
            if !min.allows_lower(m) { continue; }
            if !max.allows_upper(m) { break; }
            n += 1;
        }
        n
    }

    /// ZUNIONSTORE / ZINTERSTORE / ZDIFFSTORE common implementation.
    /// `op` is "union", "inter", or "diff". Returns count of members in the destination.
    pub fn zstore_op(&mut self, dest: u64, src_keys: &[u64], weights: Option<&[f64]>, agg: ZAggregate, op: &str) -> i64 {
        use std::collections::HashMap;

        let mut accum: HashMap<Vec<u8>, f64> = HashMap::new();
        let mut counts: HashMap<Vec<u8>, usize> = HashMap::new();
        let n = src_keys.len();

        for (i, k) in src_keys.iter().enumerate() {
            let weight = weights.and_then(|w| w.get(i)).copied().unwrap_or(1.0);
            // Members from a sorted set, OR from a plain set (score = 1.0 by Redis convention).
            let members_with_scores: Vec<(Vec<u8>, f64)> = match self.dbs[self.current_db].get(k) {
                Some(e) if !e.is_expired() => match &e.value {
                    ValueType::SortedSet(z) => z.members.iter().map(|(m, s)| (m.clone(), *s)).collect(),
                    ValueType::Set(s) => s.iter().map(|m| (m.clone(), 1.0)).collect(),
                    _ => vec![],
                },
                _ => vec![],
            };
            for (m, s) in members_with_scores {
                let weighted = s * weight;
                accum.entry(m.clone())
                    .and_modify(|cur| {
                        *cur = match agg {
                            ZAggregate::Sum => *cur + weighted,
                            ZAggregate::Min => cur.min(weighted),
                            ZAggregate::Max => cur.max(weighted),
                        };
                    })
                    .or_insert(weighted);
                *counts.entry(m).or_insert(0) += 1;
            }
        }

        let final_members: Vec<(f64, Vec<u8>)> = match op {
            "union" => accum.into_iter().map(|(m, s)| (s, m)).collect(),
            "inter" => accum.into_iter()
                .filter(|(m, _)| counts.get(m).copied().unwrap_or(0) == n)
                .map(|(m, s)| (s, m)).collect(),
            "diff" => {
                // Only members that appear in the FIRST key and not in any subsequent key.
                if src_keys.is_empty() { return 0; }
                let first_members: Vec<(Vec<u8>, f64)> = match self.dbs[self.current_db].get(&src_keys[0]) {
                    Some(e) if !e.is_expired() => match &e.value {
                        ValueType::SortedSet(z) => z.members.iter().map(|(m, s)| (m.clone(), *s)).collect(),
                        ValueType::Set(s) => s.iter().map(|m| (m.clone(), 1.0)).collect(),
                        _ => vec![],
                    },
                    _ => vec![],
                };
                let other_members: std::collections::HashSet<Vec<u8>> = src_keys[1..].iter()
                    .flat_map(|k| match self.dbs[self.current_db].get(k) {
                        Some(e) if !e.is_expired() => match &e.value {
                            ValueType::SortedSet(z) => z.members.keys().cloned().collect::<Vec<_>>(),
                            ValueType::Set(s) => s.iter().cloned().collect(),
                            _ => vec![],
                        },
                        _ => vec![],
                    })
                    .collect();
                first_members.into_iter()
                    .filter(|(m, _)| !other_members.contains(m))
                    .map(|(m, s)| (s, m)).collect()
            }
            _ => vec![],
        };

        // Clear destination and rebuild.
        self.dbs[self.current_db].remove(&dest);
        let count = final_members.len() as i64;
        if !final_members.is_empty() {
            self.zadd(dest, final_members);
        }
        count
    }

    /// Copy contents of `src` to `dst`. If `replace` is false and `dst` exists, returns false (no-op).
    /// Returns true on success.
    pub fn copy_key(&mut self, src: u64, dst: u64, replace: bool) -> bool {
        if !replace && self.dbs[self.current_db].contains_key(&dst) {
            return false;
        }
        let Some(entry) = self.dbs[self.current_db].get(&src).cloned() else { return false; };
        if entry.is_expired() { return false; }
        self.dbs[self.current_db].insert(dst, entry);
        true
    }

    /// RANDOMKEY — return one random hashed-key id, or None if empty.
    /// The caller is responsible for mapping the hashed id back to a string;
    /// FenicDB stores only the hash so we return the hash itself encoded as decimal.
    /// (Real Redis returns the actual key string.)
    pub fn random_key(&self) -> Option<u64> {
        if self.dbs[self.current_db].is_empty() { return None; }
        let idx = (now_ms() as usize) % self.dbs[self.current_db].len();
        self.dbs[self.current_db].keys().nth(idx).copied()
    }

    /// SINTERSTORE / SUNIONSTORE / SDIFFSTORE common implementation.
    /// Computes the set operation across `src_keys` and writes the result to `dest`.
    /// Returns the cardinality of the resulting set. If the result is empty, `dest` is deleted.
    pub fn sstore_op(&mut self, dest: u64, src_keys: &[u64], op: &str) -> i64 {
        use std::collections::HashSet;
        let sets: Vec<HashSet<Vec<u8>>> = src_keys.iter().map(|k| {
            match self.dbs[self.current_db].get(k) {
                Some(e) if !e.is_expired() => match &e.value {
                    ValueType::Set(s) => s.clone(),
                    // Sorted set members count as set members.
                    ValueType::SortedSet(z) => z.members.keys().cloned().collect(),
                    _ => HashSet::new(),
                },
                _ => HashSet::new(),
            }
        }).collect();

        let result: HashSet<Vec<u8>> = match op {
            "union" => sets.into_iter().flatten().collect(),
            "inter" => {
                let mut iter = sets.into_iter();
                match iter.next() {
                    Some(first) => iter.fold(first, |acc, s| acc.intersection(&s).cloned().collect()),
                    None => HashSet::new(),
                }
            }
            "diff" => {
                let mut iter = sets.into_iter();
                match iter.next() {
                    Some(first) => iter.fold(first, |acc, s| acc.difference(&s).cloned().collect()),
                    None => HashSet::new(),
                }
            }
            _ => HashSet::new(),
        };

        let count = result.len() as i64;
        self.dbs[self.current_db].remove(&dest);
        if !result.is_empty() {
            self.dbs[self.current_db].insert(dest, StorageEntry {
                value: ValueType::Set(result),
                expires_at: None,
            });
        }
        count
    }

    /// ZADD with flags. Returns (response_count, optional_incr_result).
    /// - response_count: with CH = added+updated, without CH = added only.
    /// - optional_incr_result: Some(new_score) if INCR flag, else None.
    pub fn zadd_with_flags(&mut self, key: u64, members: Vec<(f64, Vec<u8>)>, flags: ZAddFlags) -> (i64, Option<f64>) {
        // INCR allows only one member
        if flags.incr && members.len() != 1 {
            return (0, None);
        }
        // NX and XX mutually exclusive
        if flags.nx && flags.xx { return (0, None); }
        // GT and LT mutually exclusive, and incompatible with NX
        if flags.gt && flags.lt { return (0, None); }
        if (flags.gt || flags.lt) && flags.nx { return (0, None); }

        let entry = self.dbs[self.current_db].entry(key).or_insert_with(|| StorageEntry {
            value: ValueType::SortedSet(SortedSetData::default()),
            expires_at: None,
        });
        if entry.is_expired() {
            *entry = StorageEntry { value: ValueType::SortedSet(SortedSetData::default()), expires_at: None };
        }
        let ValueType::SortedSet(zset) = &mut entry.value else { return (0, None); };

        let mut added = 0i64;
        let mut updated = 0i64;
        let mut incr_result: Option<f64> = None;

        for (mut score, member) in members {
            let existing = zset.members.get(&member).copied();
            if flags.xx && existing.is_none() { continue; }
            if flags.nx && existing.is_some() { continue; }
            if flags.incr {
                if let Some(prev) = existing {
                    score = prev + score;
                }
                incr_result = Some(score);
            }
            if let Some(prev) = existing {
                if flags.gt && score <= prev { continue; }
                if flags.lt && score >= prev { continue; }
                if prev == score { continue; }
                // Remove old score bucket
                if let Some(bucket) = zset.scores.get_mut(&OrderedFloat(prev)) {
                    bucket.retain(|m| m != &member);
                    if bucket.is_empty() { zset.scores.remove(&OrderedFloat(prev)); }
                }
                zset.members.insert(member.clone(), score);
                zset.scores.entry(OrderedFloat(score)).or_insert_with(Vec::new).push(member);
                updated += 1;
            } else {
                zset.members.insert(member.clone(), score);
                zset.scores.entry(OrderedFloat(score)).or_insert_with(Vec::new).push(member);
                added += 1;
            }
        }

        let count = if flags.ch { added + updated } else { added };
        (count, incr_result)
    }

    // ========== Set Operations ==========
    
    /// Add members to a set (SADD)
    pub fn sadd(&mut self, key: u64, members: Vec<Vec<u8>>) -> usize {
        let entry = self.dbs[self.current_db].entry(key).or_insert_with(|| StorageEntry {
            value: ValueType::Set(HashSet::new()),
            expires_at: None,
        });
        
        if entry.is_expired() {
            *entry = StorageEntry { value: ValueType::Set(HashSet::new()), expires_at: None };
        }
        
        match &mut entry.value {
            ValueType::Set(set) => {
                let mut added = 0;
                for m in members {
                    if set.insert(m) { added += 1; }
                }
                added
            }
            _ => 0,
        }
    }
    
    /// Remove members from a set (SREM)
    pub fn srem(&mut self, key: u64, members: &[Vec<u8>]) -> usize {
        if let Some(entry) = self.dbs[self.current_db].get_mut(&key) {
            if entry.is_expired() { self.dbs[self.current_db].remove(&key); return 0; }
            if let ValueType::Set(set) = &mut entry.value {
                let removed = members.iter().filter(|m| set.remove(*m)).count();
                if set.is_empty() { self.dbs[self.current_db].remove(&key); }
                return removed;
            }
        }
        0
    }
    
    /// Get all members (SMEMBERS)
    pub fn smembers(&self, key: u64) -> Vec<Vec<u8>> {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return vec![]; }
            if let ValueType::Set(set) = &entry.value {
                return set.iter().cloned().collect();
            }
        }
        vec![]
    }
    
    /// Check if member exists (SISMEMBER)
    pub fn sismember(&self, key: u64, member: &[u8]) -> bool {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return false; }
            if let ValueType::Set(set) = &entry.value {
                return set.contains(member);
            }
        }
        false
    }
    
    /// Get set cardinality (SCARD)
    pub fn scard(&self, key: u64) -> usize {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return 0; }
            if let ValueType::Set(set) = &entry.value {
                return set.len();
            }
        }
        0
    }
    
    /// Remove and return random members (SPOP)
    pub fn spop(&mut self, key: u64, count: usize) -> Vec<Vec<u8>> {
        let mut result = vec![];
        if let Some(entry) = self.dbs[self.current_db].get_mut(&key) {
            if entry.is_expired() { self.dbs[self.current_db].remove(&key); return result; }
            if let ValueType::Set(set) = &mut entry.value {
                for _ in 0..count {
                    if let Some(m) = set.iter().next().cloned() {
                        set.remove(&m);
                        result.push(m);
                    } else { break; }
                }
                if set.is_empty() { self.dbs[self.current_db].remove(&key); }
            }
        }
        result
    }
    
    /// Get random members without removing (SRANDMEMBER)
    pub fn srandmember(&self, key: u64, count: usize) -> Vec<Vec<u8>> {
        if let Some(entry) = self.dbs[self.current_db].get(&key) {
            if entry.is_expired() { return vec![]; }
            if let ValueType::Set(set) = &entry.value {
                return set.iter().take(count).cloned().collect();
            }
        }
        vec![]
    }
    
    /// Union of sets (SUNION)
    pub fn sunion(&self, keys: &[u64]) -> Vec<Vec<u8>> {
        let mut result: HashSet<Vec<u8>> = HashSet::new();
        for &key in keys {
            if let Some(entry) = self.dbs[self.current_db].get(&key) {
                if !entry.is_expired() {
                    if let ValueType::Set(set) = &entry.value {
                        result.extend(set.iter().cloned());
                    }
                }
            }
        }
        result.into_iter().collect()
    }
    
    /// Intersection of sets (SINTER)
    pub fn sinter(&self, keys: &[u64]) -> Vec<Vec<u8>> {
        if keys.is_empty() { return vec![]; }
        let mut iter = keys.iter();
        let first_key = *iter.next().unwrap();
        
        let first_set: HashSet<Vec<u8>> = if let Some(e) = self.dbs[self.current_db].get(&first_key) {
            if !e.is_expired() {
                if let ValueType::Set(s) = &e.value { s.clone() } else { HashSet::new() }
            } else { HashSet::new() }
        } else { HashSet::new() };
        
        let mut result = first_set;
        for &key in iter {
            if let Some(entry) = self.dbs[self.current_db].get(&key) {
                if !entry.is_expired() {
                    if let ValueType::Set(set) = &entry.value {
                        result = result.intersection(set).cloned().collect();
                    } else { return vec![]; }
                } else { return vec![]; }
            } else { return vec![]; }
        }
        result.into_iter().collect()
    }
    
    /// Difference of sets (SDIFF)
    pub fn sdiff(&self, keys: &[u64]) -> Vec<Vec<u8>> {
        if keys.is_empty() { return vec![]; }
        let mut iter = keys.iter();
        let first_key = *iter.next().unwrap();
        
        let first_set: HashSet<Vec<u8>> = if let Some(e) = self.dbs[self.current_db].get(&first_key) {
            if !e.is_expired() {
                if let ValueType::Set(s) = &e.value { s.clone() } else { HashSet::new() }
            } else { HashSet::new() }
        } else { HashSet::new() };
        
        let mut result = first_set;
        for &key in iter {
            if let Some(entry) = self.dbs[self.current_db].get(&key) {
                if !entry.is_expired() {
                    if let ValueType::Set(set) = &entry.value {
                        result = result.difference(set).cloned().collect();
                    }
                }
            }
        }
        result.into_iter().collect()
    }
    
    // ========== List Extras ==========
    
    /// Set element at index (LSET)
    pub fn lset(&mut self, key: u64, index: i64, value: Vec<u8>) -> bool {
        if let Some(entry) = self.dbs[self.current_db].get_mut(&key) {
            if entry.is_expired() { return false; }
            if let ValueType::List(list) = &mut entry.value {
                let len = list.len() as i64;
                let idx = if index < 0 { len + index } else { index };
                if idx >= 0 && idx < len {
                    list[idx as usize] = value;
                    return true;
                }
            }
        }
        false
    }
    
    /// Insert before/after pivot (LINSERT)
    pub fn linsert(&mut self, key: u64, before: bool, pivot: &[u8], value: Vec<u8>) -> i64 {
        if let Some(entry) = self.dbs[self.current_db].get_mut(&key) {
            if entry.is_expired() { return -1; }
            if let ValueType::List(list) = &mut entry.value {
                if let Some(pos) = list.iter().position(|x| x == pivot) {
                    let insert_pos = if before { pos } else { pos + 1 };
                    list.insert(insert_pos, value);
                    return list.len() as i64;
                }
                return -1; // Pivot not found
            }
        }
        0 // Key doesn't exist
    }
    
    /// Remove elements (LREM)
    pub fn lrem(&mut self, key: u64, count: i64, value: &[u8]) -> i64 {
        if let Some(entry) = self.dbs[self.current_db].get_mut(&key) {
            if entry.is_expired() { return 0; }
            if let ValueType::List(list) = &mut entry.value {
                let mut removed = 0i64;
                let abs_count = count.abs() as usize;
                let mut to_remove = Vec::new();
                
                if count == 0 {
                    // Remove all occurrences
                    to_remove = list.iter().enumerate().filter(|(_, v)| *v == value).map(|(i, _)| i).collect();
                } else if count > 0 {
                    // Remove from head
                    for (i, v) in list.iter().enumerate() {
                        if v == value && to_remove.len() < abs_count { to_remove.push(i); }
                    }
                } else {
                    // Remove from tail (count < 0)
                    for (i, v) in list.iter().enumerate().rev() {
                        if v == value && to_remove.len() < abs_count { to_remove.push(i); }
                    }
                }
                
                for (offset, i) in to_remove.iter().enumerate() {
                    list.remove(i - offset);
                    removed += 1;
                }
                
                if list.is_empty() { self.dbs[self.current_db].remove(&key); }
                return removed;
            }
        }
        0
    }
    
    // ========== Hash Extras ==========
    
    /// Increment hash field by integer (HINCRBY)
    pub fn hincrby(&mut self, key: u64, field: Vec<u8>, increment: i64) -> i64 {
        let entry = self.dbs[self.current_db].entry(key).or_insert_with(StorageEntry::hash);
        if entry.is_expired() { *entry = StorageEntry::hash(); }
        
        if let ValueType::Hash(hash) = &mut entry.value {
            let current: i64 = hash.get(&field)
                .and_then(|v| String::from_utf8_lossy(v).parse().ok())
                .unwrap_or(0);
            let new_val = current + increment;
            hash.insert(field, new_val.to_string().into_bytes());
            return new_val;
        }
        0
    }
    
    /// Increment hash field by float (HINCRBYFLOAT)
    pub fn hincrbyfloat(&mut self, key: u64, field: Vec<u8>, increment: f64) -> f64 {
        let entry = self.dbs[self.current_db].entry(key).or_insert_with(StorageEntry::hash);
        if entry.is_expired() { *entry = StorageEntry::hash(); }
        
        if let ValueType::Hash(hash) = &mut entry.value {
            let current: f64 = hash.get(&field)
                .and_then(|v| String::from_utf8_lossy(v).parse().ok())
                .unwrap_or(0.0);
            let new_val = current + increment;
            hash.insert(field, new_val.to_string().into_bytes());
            return new_val;
        }
        0.0
    }
}

#[cfg(test)]
mod zset_ext_tests {
    use super::*;

    fn setup() -> Storage {
        let mut s = Storage::new();
        s.zadd(1, vec![
            (1.0, b"a".to_vec()),
            (2.0, b"b".to_vec()),
            (3.0, b"c".to_vec()),
            (4.0, b"d".to_vec()),
        ]);
        s
    }

    #[test]
    fn parse_score_bounds() {
        assert_eq!(ScoreBound::parse(b"-inf").unwrap(), ScoreBound::NegInf);
        assert_eq!(ScoreBound::parse(b"+inf").unwrap(), ScoreBound::PosInf);
        assert_eq!(ScoreBound::parse(b"inf").unwrap(), ScoreBound::PosInf);
        assert_eq!(ScoreBound::parse(b"5").unwrap(), ScoreBound::Inclusive(5.0));
        assert_eq!(ScoreBound::parse(b"(5").unwrap(), ScoreBound::Exclusive(5.0));
        assert!(ScoreBound::parse(b"abc").is_err());
    }

    #[test]
    fn zincrby_creates_and_updates() {
        let mut s = Storage::new();
        assert_eq!(s.zincrby(7, 1.0, b"x".to_vec()), Some(1.0));
        assert_eq!(s.zincrby(7, 2.5, b"x".to_vec()), Some(3.5));
        assert_eq!(s.zscore(7, b"x"), Some(3.5));
    }

    #[test]
    fn zrangebyscore_inclusive_and_exclusive() {
        let s = setup();
        // [2, 3] inclusive → b, c
        let r = s.zrangebyscore(1, ScoreBound::Inclusive(2.0), ScoreBound::Inclusive(3.0), false, 0, None);
        let names: Vec<_> = r.iter().map(|(m, _)| m.clone()).collect();
        assert_eq!(names, vec![b"b".to_vec(), b"c".to_vec()]);
        // (1, 3) exclusive low → b, c
        let r2 = s.zrangebyscore(1, ScoreBound::Exclusive(1.0), ScoreBound::Inclusive(3.0), false, 0, None);
        let names2: Vec<_> = r2.iter().map(|(m, _)| m.clone()).collect();
        assert_eq!(names2, vec![b"b".to_vec(), b"c".to_vec()]);
        // (-inf, +inf) → all four
        let all = s.zrangebyscore(1, ScoreBound::NegInf, ScoreBound::PosInf, true, 0, None);
        assert_eq!(all.len(), 4);
        // limit
        let limited = s.zrangebyscore(1, ScoreBound::NegInf, ScoreBound::PosInf, false, 1, Some(2));
        let lnames: Vec<_> = limited.iter().map(|(m, _)| m.clone()).collect();
        assert_eq!(lnames, vec![b"b".to_vec(), b"c".to_vec()]);
    }

    #[test]
    fn zrevrangebyscore_descending() {
        let s = setup();
        let r = s.zrevrangebyscore(1, ScoreBound::Inclusive(3.0), ScoreBound::Inclusive(1.0), false, 0, None);
        let names: Vec<_> = r.iter().map(|(m, _)| m.clone()).collect();
        assert_eq!(names, vec![b"c".to_vec(), b"b".to_vec(), b"a".to_vec()]);
    }

    #[test]
    fn zcount_counts_in_range() {
        let s = setup();
        assert_eq!(s.zcount(1, ScoreBound::NegInf, ScoreBound::PosInf), 4);
        assert_eq!(s.zcount(1, ScoreBound::Inclusive(2.0), ScoreBound::Inclusive(3.0)), 2);
        assert_eq!(s.zcount(1, ScoreBound::Exclusive(1.0), ScoreBound::Exclusive(4.0)), 2);
    }

    #[test]
    fn zpopmin_pops_lowest() {
        let mut s = setup();
        let popped = s.zpopmin(1, 2);
        assert_eq!(popped.len(), 2);
        assert_eq!(popped[0].0, b"a".to_vec());
        assert_eq!(popped[0].1, 1.0);
        assert_eq!(popped[1].0, b"b".to_vec());
        assert_eq!(s.zcard(1), 2);
    }

    #[test]
    fn zpopmax_pops_highest() {
        let mut s = setup();
        let popped = s.zpopmax(1, 1);
        assert_eq!(popped.len(), 1);
        assert_eq!(popped[0].0, b"d".to_vec());
        assert_eq!(popped[0].1, 4.0);
        assert_eq!(s.zcard(1), 3);
    }

    #[test]
    fn zpopmin_drains_and_removes_key() {
        let mut s = setup();
        let popped = s.zpopmin(1, 100);
        assert_eq!(popped.len(), 4);
        assert_eq!(s.zcard(1), 0);
        assert!(!s.exists(1));
    }

    #[test]
    fn zrevrank_mirrors_zrank() {
        let s = setup();
        assert_eq!(s.zrank(1, b"a"), Some(0));
        assert_eq!(s.zrevrank(1, b"a"), Some(3));
        assert_eq!(s.zrank(1, b"d"), Some(3));
        assert_eq!(s.zrevrank(1, b"d"), Some(0));
        assert_eq!(s.zrevrank(1, b"missing"), None);
    }
}
