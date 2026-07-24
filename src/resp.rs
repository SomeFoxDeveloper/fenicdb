/// Redis Serialization Protocol (RESP) Parser and Serializer
/// Full redis-cli support: PING, SET, GET, DEL, MULTI, EXEC, DISCARD, KEYS, FLUSHDB, etc.

// Pre-serialized responses for zero-allocation hot paths
pub const RESP_OK: &[u8] = b"+OK\r\n";
pub const RESP_PONG: &[u8] = b"+PONG\r\n";
pub const RESP_QUEUED: &[u8] = b"+QUEUED\r\n";
pub const RESP_NULL: &[u8] = b"$-1\r\n";
pub const RESP_EMPTY_ARRAY: &[u8] = b"*0\r\n";
pub const RESP_ZERO: &[u8] = b":0\r\n";
pub const RESP_ONE: &[u8] = b":1\r\n";
pub const RESP_NULL_ARRAY: &[u8] = b"*-1\r\n";
pub const RESP_NEG_ONE: &[u8] = b":-1\r\n";
pub const RESP_NEG_TWO: &[u8] = b":-2\r\n";

// Common error frames precomputed once — avoid the format!/Error/serialize cycle per error.
pub const ERR_NOAUTH: &[u8] = b"-NOAUTH Authentication required\r\n";
pub const ERR_WRONGTYPE: &[u8] = b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
pub const ERR_NOSCRIPT: &[u8] = b"-NOSCRIPT No matching script. Please use EVAL.\r\n";
pub const ERR_WRONGPASS: &[u8] = b"-WRONGPASS invalid username-password pair\r\n";
pub const ERR_OUT_OF_RANGE: &[u8] = b"-ERR value is out of range\r\n";
pub const ERR_NOT_INT: &[u8] = b"-ERR value is not an integer or out of range\r\n";
pub const ERR_NOT_FLOAT: &[u8] = b"-ERR value is not a valid float\r\n";
pub const ERR_SYNTAX: &[u8] = b"-ERR syntax error\r\n";
pub const ERR_UNKNOWN_CMD: &[u8] = b"-ERR unknown command\r\n";
pub const ERR_EXEC_NO_MULTI: &[u8] = b"-ERR EXEC without MULTI\r\n";
pub const ERR_DISCARD_NO_MULTI: &[u8] = b"-ERR DISCARD without MULTI\r\n";
pub const ERR_WATCH_IN_MULTI: &[u8] = b"-ERR WATCH inside MULTI is not allowed\r\n";
pub const ERR_REPL_NOT_ENABLED: &[u8] = b"-ERR replication is not enabled in this build\r\n";
pub const ERR_NOPROTO: &[u8] = b"-NOPROTO unsupported protocol version\r\n";

#[derive(Debug, Clone)]
pub enum RespValue {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Option<Vec<u8>>),
    Array(Vec<RespValue>),
    // Zero-copy variants for hot paths
    StaticBytes(&'static [u8]),
    // RESP3 frame types. When a connection is in RESP2 mode they degrade gracefully —
    // see `serialize_versioned`.
    Map(Vec<(RespValue, RespValue)>),
    Set(Vec<RespValue>),
    Bool(bool),
    Double(f64),
    /// Explicit RESP3 null. RESP2 mode degrades this to BulkString(None).
    NullV3,
    /// RESP3 push frame: `>N\r\n...`. RESP2 mode degrades to Array.
    Push(Vec<RespValue>),
}

#[derive(Debug, Clone)]
pub enum Command {
    Ping,
    Echo { message: Vec<u8> },
    Set { key: Vec<u8>, value: Vec<u8>, ex: Option<u64>, px: Option<u64> },
    Get { key: Vec<u8> },
    Del { keys: Vec<Vec<u8>> },
    Exists { keys: Vec<Vec<u8>> },
    Multi,
    Exec,
    Discard,
    Keys { pattern: Vec<u8> },
    FlushDb,
    FlushAll,
    DbSize,
    Info,
    Command,
    CommandDocs,
    Client { subcommand: String },
    Config { subcommand: String },
    Select { db: i64 },
    Quit,
    Type { key: Vec<u8> },
    
    // TTL commands
    Expire { key: Vec<u8>, seconds: u64 },
    PExpire { key: Vec<u8>, milliseconds: u64 },
    Ttl { key: Vec<u8> },
    PTtl { key: Vec<u8> },
    Persist { key: Vec<u8> },
    
    // List commands
    LPush { key: Vec<u8>, values: Vec<Vec<u8>> },
    RPush { key: Vec<u8>, values: Vec<Vec<u8>> },
    LPop { key: Vec<u8>, count: usize },
    RPop { key: Vec<u8>, count: usize },
    LRange { key: Vec<u8>, start: i64, stop: i64 },
    LLen { key: Vec<u8> },
    LIndex { key: Vec<u8>, index: i64 },
    
    // Hash commands
    HSet { key: Vec<u8>, fields: Vec<(Vec<u8>, Vec<u8>)> },
    HGet { key: Vec<u8>, field: Vec<u8> },
    HDel { key: Vec<u8>, fields: Vec<Vec<u8>> },
    HGetAll { key: Vec<u8> },
    HKeys { key: Vec<u8> },
    HVals { key: Vec<u8> },
    HLen { key: Vec<u8> },
    HExists { key: Vec<u8>, field: Vec<u8> },
    
    // AOF commands
    BgRewriteAof,
    
    // RDB snapshot commands
    Save,
    BgSave,
    LastSave,
    
    // Enterprise backup commands
    BackupStatus,
    BackupInfo,
    BackupList,
    BackupPolicy { key: Option<Vec<u8>>, value: Option<u64> },
    BackupSnapshot,
    RestoreFrom { filename: Vec<u8> },
    ExportMerged { filename: Option<Vec<u8>> },
    
    // Security commands
    Auth { username: Option<Vec<u8>>, password: Vec<u8> },
    AclList,
    AclWhoami,
    AclSetUser { username: Vec<u8>, rules: Vec<Vec<u8>> },
    AclDelUser { usernames: Vec<Vec<u8>> },
    
    // Cluster commands
    ClusterInfo,
    ClusterNodes,
    ClusterSlots,
    ClusterKeyslot { key: Vec<u8> },
    ClusterMeet { ip: Vec<u8>, port: u16 },
    ClusterAddSlots { slots: Vec<u16> },
    ClusterDelSlots { slots: Vec<u16> },
    ClusterSetSlot { slot: u16, subcommand: Vec<u8>, node_id: Option<Vec<u8>> },
    ClusterReplicate { node_id: Vec<u8> },
    ClusterFailover,
    ClusterReset { hard: bool },
    
    // Replication commands
    SlaveOf { host: Vec<u8>, port: u16 },
    ReplicaOf { host: Vec<u8>, port: u16 },
    ReplConf { args: Vec<Vec<u8>> },
    Psync { repl_id: Vec<u8>, offset: i64 },
    Wait { numreplicas: i64, timeout: i64 },
    
    // Sorted Set commands
    ZAdd { key: Vec<u8>, members: Vec<(f64, Vec<u8>)> },
    ZRange { key: Vec<u8>, start: i64, stop: i64, withscores: bool },
    ZRevRange { key: Vec<u8>, start: i64, stop: i64, withscores: bool },
    ZRank { key: Vec<u8>, member: Vec<u8> },
    ZScore { key: Vec<u8>, member: Vec<u8> },
    ZRem { key: Vec<u8>, members: Vec<Vec<u8>> },
    ZCard { key: Vec<u8> },
    
    // Counter commands
    Incr { key: Vec<u8> },
    Decr { key: Vec<u8> },
    IncrBy { key: Vec<u8>, increment: i64 },
    DecrBy { key: Vec<u8>, decrement: i64 },
    IncrByFloat { key: Vec<u8>, increment: f64 },
    
    // Multi-key string commands
    MGet { keys: Vec<Vec<u8>> },
    MSet { pairs: Vec<(Vec<u8>, Vec<u8>)> },
    MSetNx { pairs: Vec<(Vec<u8>, Vec<u8>)> },
    
    // String manipulation
    Append { key: Vec<u8>, value: Vec<u8> },
    Strlen { key: Vec<u8> },
    GetRange { key: Vec<u8>, start: i64, end: i64 },
    SetRange { key: Vec<u8>, offset: i64, value: Vec<u8> },
    SetEx { key: Vec<u8>, seconds: u64, value: Vec<u8> },
    SetNx { key: Vec<u8>, value: Vec<u8> },
    GetSet { key: Vec<u8>, value: Vec<u8> },
    GetDel { key: Vec<u8> },
    
    // Set commands
    SAdd { key: Vec<u8>, members: Vec<Vec<u8>> },
    SRem { key: Vec<u8>, members: Vec<Vec<u8>> },
    SMembers { key: Vec<u8> },
    SIsMember { key: Vec<u8>, member: Vec<u8> },
    SCard { key: Vec<u8> },
    SPop { key: Vec<u8>, count: usize },
    SRandMember { key: Vec<u8>, count: Option<i64> },
    SUnion { keys: Vec<Vec<u8>> },
    SInter { keys: Vec<Vec<u8>> },
    SDiff { keys: Vec<Vec<u8>> },
    
    // List extras
    LSet { key: Vec<u8>, index: i64, value: Vec<u8> },
    LInsert { key: Vec<u8>, before: bool, pivot: Vec<u8>, value: Vec<u8> },
    LRem { key: Vec<u8>, count: i64, value: Vec<u8> },
    
    // Hash extras
    HIncrBy { key: Vec<u8>, field: Vec<u8>, increment: i64 },
    HIncrByFloat { key: Vec<u8>, field: Vec<u8>, increment: f64 },
    HSetNx { key: Vec<u8>, field: Vec<u8>, value: Vec<u8> },
    HMSet { key: Vec<u8>, fields: Vec<(Vec<u8>, Vec<u8>)> },
    HMGet { key: Vec<u8>, fields: Vec<Vec<u8>> },
    
    // Scan commands
    Scan { cursor: u64, pattern: Option<Vec<u8>>, count: Option<u64> },
    HScan { key: Vec<u8>, cursor: u64, pattern: Option<Vec<u8>>, count: Option<u64> },
    SScan { key: Vec<u8>, cursor: u64, pattern: Option<Vec<u8>>, count: Option<u64> },
    ZScan { key: Vec<u8>, cursor: u64, pattern: Option<Vec<u8>>, count: Option<u64> },
    
    // Utility commands
    Rename { key: Vec<u8>, newkey: Vec<u8> },
    RenameNx { key: Vec<u8>, newkey: Vec<u8> },
    Time,

    // ===== Extended commands (added for full Redis compatibility) =====

    // Sorted-set extensions
    ZIncrBy { key: Vec<u8>, increment: f64, member: Vec<u8> },
    ZRangeByScore { key: Vec<u8>, min: Vec<u8>, max: Vec<u8>, with_scores: bool, offset: usize, count: Option<usize> },
    ZRevRangeByScore { key: Vec<u8>, max: Vec<u8>, min: Vec<u8>, with_scores: bool, offset: usize, count: Option<usize> },
    ZCount { key: Vec<u8>, min: Vec<u8>, max: Vec<u8> },
    ZPopMin { key: Vec<u8>, count: usize },
    ZPopMax { key: Vec<u8>, count: usize },
    ZRevRank { key: Vec<u8>, member: Vec<u8> },
    ZRangeByLex { key: Vec<u8>, min: Vec<u8>, max: Vec<u8>, offset: usize, count: Option<usize> },
    ZLexCount { key: Vec<u8>, min: Vec<u8>, max: Vec<u8> },
    ZUnionStore { dest: Vec<u8>, keys: Vec<Vec<u8>>, weights: Option<Vec<f64>>, aggregate: ZAgg },
    ZInterStore { dest: Vec<u8>, keys: Vec<Vec<u8>>, weights: Option<Vec<f64>>, aggregate: ZAgg },
    ZDiffStore { dest: Vec<u8>, keys: Vec<Vec<u8>> },

    // Bitmap commands
    SetBit { key: Vec<u8>, offset: u64, value: u8 },
    GetBit { key: Vec<u8>, offset: u64 },
    BitCount { key: Vec<u8>, start: Option<i64>, end: Option<i64>, bit_range: bool },
    BitOp { op: BitOpKind, dest: Vec<u8>, srcs: Vec<Vec<u8>> },
    BitPos { key: Vec<u8>, bit: u8, start: Option<i64>, end: Option<i64> },

    // HyperLogLog
    PfAdd { key: Vec<u8>, elements: Vec<Vec<u8>> },
    PfCount { keys: Vec<Vec<u8>> },
    PfMerge { dest: Vec<u8>, srcs: Vec<Vec<u8>> },

    // Geo
    GeoAdd { key: Vec<u8>, items: Vec<(f64, f64, Vec<u8>)> },
    GeoPos { key: Vec<u8>, members: Vec<Vec<u8>> },
    GeoDist { key: Vec<u8>, m1: Vec<u8>, m2: Vec<u8>, unit: GeoUnit },
    GeoSearch { key: Vec<u8>, lon: f64, lat: f64, radius_m: f64, count: Option<usize>, with_coord: bool, with_dist: bool },

    // Streams
    XAdd { key: Vec<u8>, id: Vec<u8>, fields: Vec<(Vec<u8>, Vec<u8>)> },
    XLen { key: Vec<u8> },
    XRange { key: Vec<u8>, start: Vec<u8>, end: Vec<u8>, count: Option<usize> },
    XRevRange { key: Vec<u8>, end: Vec<u8>, start: Vec<u8>, count: Option<usize> },
    XRead { count: Option<usize>, keys: Vec<Vec<u8>>, ids: Vec<Vec<u8>> },
    // Stream consumer groups
    XGroupCreate { key: Vec<u8>, group: Vec<u8>, start_id: Vec<u8> },
    XGroupDestroy { key: Vec<u8>, group: Vec<u8> },
    XReadGroup { group: Vec<u8>, consumer: Vec<u8>, count: Option<usize>, keys: Vec<Vec<u8>>, ids: Vec<Vec<u8>> },
    XAck { key: Vec<u8>, group: Vec<u8>, ids: Vec<Vec<u8>> },
    XPending { key: Vec<u8>, group: Vec<u8> },
    // Scripting (EVAL / EVALSHA / SCRIPT LOAD/EXISTS/FLUSH)
    Eval { script: Vec<u8>, numkeys: usize, keys: Vec<Vec<u8>>, args: Vec<Vec<u8>> },
    EvalSha { sha: Vec<u8>, numkeys: usize, keys: Vec<Vec<u8>>, args: Vec<Vec<u8>> },
    ScriptLoad { script: Vec<u8> },
    ScriptExists { hashes: Vec<Vec<u8>> },
    ScriptFlush,

    // Pub/Sub
    Subscribe { channels: Vec<Vec<u8>> },
    Unsubscribe { channels: Vec<Vec<u8>> },
    PSubscribe { patterns: Vec<Vec<u8>> },
    PUnsubscribe { patterns: Vec<Vec<u8>> },
    Publish { channel: Vec<u8>, message: Vec<u8> },
    PubSubChannels { pattern: Option<Vec<u8>> },
    PubSubNumSub { channels: Vec<Vec<u8>> },
    PubSubNumPat,

    // Transactions: WATCH / UNWATCH
    Watch { keys: Vec<Vec<u8>> },
    Unwatch,

    // Blocking
    BLPop { keys: Vec<Vec<u8>>, timeout_ms: u64 },
    BRPop { keys: Vec<Vec<u8>>, timeout_ms: u64 },
    BZPopMin { keys: Vec<Vec<u8>>, timeout_ms: u64 },
    BZPopMax { keys: Vec<Vec<u8>>, timeout_ms: u64 },

    // Set-algebra writes
    SInterStore { dest: Vec<u8>, keys: Vec<Vec<u8>> },
    SUnionStore { dest: Vec<u8>, keys: Vec<Vec<u8>> },
    SDiffStore { dest: Vec<u8>, keys: Vec<Vec<u8>> },

    // SORT
    Sort { key: Vec<u8>, by: Option<Vec<u8>>, limit: Option<(i64, i64)>, get: Vec<Vec<u8>>, asc: bool, alpha: bool, store: Option<Vec<u8>> },

    // Utility / introspection
    Unlink { keys: Vec<Vec<u8>> },
    Touch { keys: Vec<Vec<u8>> },
    Copy { src: Vec<u8>, dst: Vec<u8>, replace: bool },
    RandomKey,
    Move { key: Vec<u8>, db: i64 },
    ObjectSub { sub: Vec<u8>, key: Option<Vec<u8>> },
    MemoryUsage { key: Vec<u8> },
    MemoryStats,
    DebugSub { sub: Vec<u8>, key: Option<Vec<u8>> },
    Slowlog { sub: Vec<u8>, arg: Option<Vec<u8>> },
    Latency { sub: Vec<u8> },
    Hello { proto: Option<i64> },
    Reset,

    // SET with full flag set (NX/XX/KEEPTTL/EXAT/PXAT/GET)
    SetExt { key: Vec<u8>, value: Vec<u8>, ex: Option<u64>, px: Option<u64>, exat: Option<u64>, pxat: Option<u64>, nx: bool, xx: bool, keepttl: bool, get: bool },

    // ZADD with flags
    ZAddExt { key: Vec<u8>, members: Vec<(f64, Vec<u8>)>, nx: bool, xx: bool, gt: bool, lt: bool, ch: bool, incr: bool },

    // Modern list / set commands (Redis 6.0.6+, 6.2+, 7.0+)
    LPos { key: Vec<u8>, element: Vec<u8>, rank: i64, count: Option<usize>, maxlen: Option<usize> },
    LMpop { keys: Vec<Vec<u8>>, left: bool, count: usize },
    BLMpop { timeout_ms: u64, keys: Vec<Vec<u8>>, left: bool, count: usize },
    SMisMember { key: Vec<u8>, members: Vec<Vec<u8>> },
    SInterCard { keys: Vec<Vec<u8>>, limit: usize },

    Unknown(String),
}

#[derive(Debug, Clone, Copy)]
pub enum ZAgg { Sum, Min, Max }

#[derive(Debug, Clone, Copy)]
pub enum BitOpKind { And, Or, Xor, Not }

#[derive(Debug, Clone, Copy)]
pub enum GeoUnit { M, Km, Mi, Ft }


impl RespValue {
    #[inline(always)]
    pub fn serialize(&self, out: &mut Vec<u8>) {
        match self {
            RespValue::StaticBytes(bytes) => {
                out.extend_from_slice(bytes);
            }
            RespValue::SimpleString(s) => {
                out.push(b'+');
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            RespValue::Error(e) => {
                serialize_error(e, out);
            }
            RespValue::Integer(i) => {
                // Fast path for common values
                match *i {
                    0 => out.extend_from_slice(RESP_ZERO),
                    1 => out.extend_from_slice(RESP_ONE),
                    _ => {
                        out.push(b':');
                        let mut buffer = itoa::Buffer::new();
                        out.extend_from_slice(buffer.format(*i).as_bytes());
                        out.extend_from_slice(b"\r\n");
                    }
                }
            }
            RespValue::BulkString(None) => {
                out.extend_from_slice(RESP_NULL);
            }
            RespValue::BulkString(Some(data)) => {
                out.push(b'$');
                let mut buffer = itoa::Buffer::new();
                out.extend_from_slice(buffer.format(data.len()).as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(data);
                out.extend_from_slice(b"\r\n");
            }
            RespValue::Array(items) => {
                if items.is_empty() {
                    out.extend_from_slice(RESP_EMPTY_ARRAY);
                } else {
                    out.push(b'*');
                    let mut buffer = itoa::Buffer::new();
                    out.extend_from_slice(buffer.format(items.len()).as_bytes());
                    out.extend_from_slice(b"\r\n");
                    for item in items {
                        item.serialize(out);
                    }
                }
            }
            // RESP3 types in RESP2 fallback: degrade to existing RESP2 shapes.
            RespValue::Map(pairs) => {
                out.push(b'*');
                let mut buffer = itoa::Buffer::new();
                out.extend_from_slice(buffer.format(pairs.len() * 2).as_bytes());
                out.extend_from_slice(b"\r\n");
                for (k, v) in pairs {
                    k.serialize(out);
                    v.serialize(out);
                }
            }
            RespValue::Set(items) => {
                // RESP2: same wire shape as Array
                out.push(b'*');
                let mut buffer = itoa::Buffer::new();
                out.extend_from_slice(buffer.format(items.len()).as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.serialize(out);
                }
            }
            RespValue::Bool(b) => {
                out.extend_from_slice(if *b { RESP_ONE } else { RESP_ZERO });
            }
            RespValue::Double(d) => {
                let s = format!("{}", d);
                out.push(b'$');
                let mut buffer = itoa::Buffer::new();
                out.extend_from_slice(buffer.format(s.len()).as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            RespValue::NullV3 => {
                out.extend_from_slice(RESP_NULL);
            }
            RespValue::Push(items) => {
                // RESP2: emit as Array
                out.push(b'*');
                let mut buffer = itoa::Buffer::new();
                out.extend_from_slice(buffer.format(items.len()).as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.serialize(out);
                }
            }
        }
    }

    /// RESP3 serialization. Falls back to RESP2 for variants that have no RESP3-specific form.
    pub fn serialize_v3(&self, out: &mut Vec<u8>) {
        match self {
            RespValue::Map(pairs) => {
                out.push(b'%');
                let mut buffer = itoa::Buffer::new();
                out.extend_from_slice(buffer.format(pairs.len()).as_bytes());
                out.extend_from_slice(b"\r\n");
                for (k, v) in pairs {
                    k.serialize_v3(out);
                    v.serialize_v3(out);
                }
            }
            RespValue::Set(items) => {
                out.push(b'~');
                let mut buffer = itoa::Buffer::new();
                out.extend_from_slice(buffer.format(items.len()).as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.serialize_v3(out);
                }
            }
            RespValue::Bool(b) => {
                out.extend_from_slice(if *b { b"#t\r\n" } else { b"#f\r\n" });
            }
            RespValue::Double(d) => {
                out.push(b',');
                let s = format!("{}", d);
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            RespValue::NullV3 | RespValue::BulkString(None) => {
                out.extend_from_slice(b"_\r\n");
            }
            RespValue::Push(items) => {
                out.push(b'>');
                let mut buffer = itoa::Buffer::new();
                out.extend_from_slice(buffer.format(items.len()).as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.serialize_v3(out);
                }
            }
            RespValue::Array(items) => {
                out.push(b'*');
                let mut buffer = itoa::Buffer::new();
                out.extend_from_slice(buffer.format(items.len()).as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.serialize_v3(out);
                }
            }
            // Everything else uses RESP2 encoding (RESP3 is a superset).
            _ => self.serialize(out),
        }
    }

    /// Serialize using `version` (2 or 3).
    #[inline]
    pub fn serialize_versioned(&self, out: &mut Vec<u8>, version: u8) {
        if version >= 3 { self.serialize_v3(out); } else { self.serialize(out); }
    }
    
    #[inline(always)]
    pub fn ok() -> Self {
        RespValue::StaticBytes(RESP_OK)
    }
    
    #[inline(always)]
    pub fn queued() -> Self {
        RespValue::StaticBytes(RESP_QUEUED)
    }
    
    #[inline(always)]
    pub fn pong() -> Self {
        RespValue::StaticBytes(RESP_PONG)
    }
    
    #[inline(always)]
    pub fn null() -> Self {
        RespValue::StaticBytes(RESP_NULL)
    }
    
    #[inline(always)]
    pub fn error(msg: &str) -> Self {
        RespValue::Error(msg.into())
    }
}

#[cold]
fn serialize_error(e: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(b"-ERR ");
    out.extend_from_slice(e.as_bytes());
    out.extend_from_slice(b"\r\n");
}

/// Parse RESP from buffer. Returns (command, bytes_consumed) or None if incomplete.
#[inline(always)]
pub fn parse_resp(buf: &[u8]) -> Option<(Command, usize)> {
    if buf.is_empty() {
        return None;
    }

    match buf[0] {
        b'*' => parse_array(buf),
        b'+' | b'-' | b':' | b'$' => parse_inline(buf),
        _ => parse_inline(buf), // Inline command
    }
}

#[inline(always)]
fn parse_array(buf: &[u8]) -> Option<(Command, usize)> {
    let crlf = find_crlf(buf)?;
    let count: i32 = std::str::from_utf8(&buf[1..crlf]).ok()?.parse().ok()?;
    
    if count <= 0 {
        return Some((Command::Unknown("empty".into()), crlf + 2));
    }

    // SECURITY: Limit maximum array size to prevent allocation DoS (1M items max)
    const MAX_ARRAY_SIZE: i32 = 1_000_000;
    if count > MAX_ARRAY_SIZE {
        return Some((Command::Unknown("Array too large (DoS protection)".into()), crlf + 2));
    }

    let mut pos = crlf + 2;
    let mut parts: Vec<Vec<u8>> = Vec::with_capacity(count as usize);

    for _ in 0..count {
        if pos >= buf.len() {
            return None;
        }
        
        if buf[pos] == b'$' {
            let len_end = find_crlf(&buf[pos..])?;
            let len: i32 = std::str::from_utf8(&buf[pos+1..pos+len_end]).ok()?.parse().ok()?;
            
            if len < 0 {
                parts.push(vec![]);
                pos = pos + len_end + 2;
            } else {
                let data_start = pos + len_end + 2;
                let data_end = data_start + len as usize;
                if data_end + 2 > buf.len() {
                    return None;
                }
                parts.push(buf[data_start..data_end].to_vec());
                pos = data_end + 2;
            }
        } else {
            return None;
        }
    }

    Some((parts_to_command(parts), pos))
}

#[inline]
fn parse_inline(buf: &[u8]) -> Option<(Command, usize)> {
    let crlf = find_crlf(buf)?;
    let line = std::str::from_utf8(&buf[..crlf]).ok()?;
    let parts: Vec<Vec<u8>> = line.split_whitespace()
        .map(|s| s.as_bytes().to_vec())
        .collect();
    
    Some((parts_to_command(parts), crlf + 2))
}

#[inline(always)]
fn parts_to_command(parts: Vec<Vec<u8>>) -> Command {
    if parts.is_empty() {
        return Command::Unknown("empty".into());
    }

    let cmd_bytes = &parts[0];
    
    // Helper to parse integer from bytes
    fn parse_i64(b: &[u8]) -> i64 {
        String::from_utf8_lossy(b).parse().unwrap_or(0)
    }
    fn parse_u64(b: &[u8]) -> u64 {
        String::from_utf8_lossy(b).parse().unwrap_or(0)
    }
    fn parse_f64(b: &[u8]) -> f64 {
        String::from_utf8_lossy(b).parse().unwrap_or(0.0)
    }
    
    // Check commands by length for fast matching
    match cmd_bytes.len() {
        3 => {
            if cmd_bytes.eq_ignore_ascii_case(b"GET") {
                if parts.len() >= 2 {
                    return Command::Get { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SET") {
                if parts.len() >= 3 {
                    // Parse SET key value [EX seconds] [PX milliseconds]
                    let mut ex = None;
                    let mut px = None;
                    let mut i = 3;
                    while i < parts.len() {
                        if parts[i].eq_ignore_ascii_case(b"EX") && i + 1 < parts.len() {
                            ex = Some(parse_u64(&parts[i + 1]));
                            i += 2;
                        } else if parts[i].eq_ignore_ascii_case(b"PX") && i + 1 < parts.len() {
                            px = Some(parse_u64(&parts[i + 1]));
                            i += 2;
                        } else {
                            i += 1;
                        }
                    }
                    return Command::Set { 
                        key: parts[1].clone(), 
                        value: parts[2].clone(),
                        ex,
                        px,
                    };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"DEL") {
                if parts.len() >= 2 {
                    return Command::Del { keys: parts[1..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"ACL") {
                if parts.len() >= 2 {
                    let sub = &parts[1];
                    if sub.eq_ignore_ascii_case(b"LIST") {
                        return Command::AclList;
                    } else if sub.eq_ignore_ascii_case(b"WHOAMI") {
                        return Command::AclWhoami;
                    } else if sub.eq_ignore_ascii_case(b"SETUSER") && parts.len() >= 3 {
                        return Command::AclSetUser {
                            username: parts[2].clone(),
                            rules: parts[3..].to_vec(),
                        };
                    } else if sub.eq_ignore_ascii_case(b"DELUSER") && parts.len() >= 3 {
                        return Command::AclDelUser {
                            usernames: parts[2..].to_vec(),
                        };
                    }
                }
                return Command::AclList;
            } else if cmd_bytes.eq_ignore_ascii_case(b"TTL") {
                if parts.len() >= 2 {
                    return Command::Ttl { key: parts[1].clone() };
                }
            }
        }
        4 => {
            if cmd_bytes.eq_ignore_ascii_case(b"PING") {
                return Command::Ping;
            } else if cmd_bytes.eq_ignore_ascii_case(b"AUTH") {
                if parts.len() >= 3 {
                    return Command::Auth {
                        username: Some(parts[1].clone()),
                        password: parts[2].clone(),
                    };
                } else if parts.len() >= 2 {
                    return Command::Auth {
                        username: None,
                        password: parts[1].clone(),
                    };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"ECHO") {
                if parts.len() >= 2 {
                    return Command::Echo { message: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"EXEC") {
                return Command::Exec;
            } else if cmd_bytes.eq_ignore_ascii_case(b"KEYS") {
                if parts.len() >= 2 {
                    return Command::Keys { pattern: parts[1].clone() };
                }
                return Command::Keys { pattern: b"*".to_vec() };
            } else if cmd_bytes.eq_ignore_ascii_case(b"INFO") {
                return Command::Info;
            } else if cmd_bytes.eq_ignore_ascii_case(b"QUIT") {
                return Command::Quit;
            } else if cmd_bytes.eq_ignore_ascii_case(b"TYPE") {
                if parts.len() >= 2 {
                    return Command::Type { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"PTTL") {
                if parts.len() >= 2 {
                    return Command::PTtl { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"LPOP") {
                if parts.len() >= 2 {
                    let count = if parts.len() >= 3 { parse_u64(&parts[2]) as usize } else { 1 };
                    return Command::LPop { key: parts[1].clone(), count };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"RPOP") {
                if parts.len() >= 2 {
                    let count = if parts.len() >= 3 { parse_u64(&parts[2]) as usize } else { 1 };
                    return Command::RPop { key: parts[1].clone(), count };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"LLEN") {
                if parts.len() >= 2 {
                    return Command::LLen { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"ZADD") {
                // ZADD key score member [score member ...]
                if parts.len() >= 4 && (parts.len() - 2) % 2 == 0 {
                    let key = parts[1].clone();
                    let mut members = Vec::new();
                    let mut i = 2;
                    while i + 1 < parts.len() {
                        let score = parse_f64(&parts[i]);
                        let member = parts[i + 1].clone();
                        members.push((score, member));
                        i += 2;
                    }
                    return Command::ZAdd { key, members };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"ZREM") {
                // ZREM key member [member ...]
                if parts.len() >= 3 {
                    return Command::ZRem { key: parts[1].clone(), members: parts[2..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HGET") {
                if parts.len() >= 3 {
                    return Command::HGet { key: parts[1].clone(), field: parts[2].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HDEL") {
                if parts.len() >= 3 {
                    return Command::HDel { key: parts[1].clone(), fields: parts[2..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HSET") {
                if parts.len() >= 4 {
                    let mut fields = Vec::new();
                    let mut i = 2;
                    while i + 1 < parts.len() {
                        fields.push((parts[i].clone(), parts[i + 1].clone()));
                        i += 2;
                    }
                    return Command::HSet { key: parts[1].clone(), fields };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HLEN") {
                if parts.len() >= 2 {
                    return Command::HLen { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"INCR") {
                if parts.len() >= 2 {
                    return Command::Incr { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"DECR") {
                if parts.len() >= 2 {
                    return Command::Decr { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"MGET") {
                if parts.len() >= 2 {
                    return Command::MGet { keys: parts[1..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"MSET") {
                if parts.len() >= 3 && (parts.len() - 1) % 2 == 0 {
                    let mut pairs = Vec::new();
                    let mut i = 1;
                    while i + 1 < parts.len() {
                        pairs.push((parts[i].clone(), parts[i + 1].clone()));
                        i += 2;
                    }
                    return Command::MSet { pairs };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SADD") {
                if parts.len() >= 3 {
                    return Command::SAdd { key: parts[1].clone(), members: parts[2..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SREM") {
                if parts.len() >= 3 {
                    return Command::SRem { key: parts[1].clone(), members: parts[2..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SPOP") {
                if parts.len() >= 2 {
                    let count = if parts.len() >= 3 { parse_u64(&parts[2]) as usize } else { 1 };
                    return Command::SPop { key: parts[1].clone(), count };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"LSET") {
                if parts.len() >= 4 {
                    return Command::LSet { key: parts[1].clone(), index: parse_i64(&parts[2]), value: parts[3].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"LREM") {
                if parts.len() >= 4 {
                    return Command::LRem { key: parts[1].clone(), count: parse_i64(&parts[2]), value: parts[3].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"TIME") {
                return Command::Time;
            } else if cmd_bytes.eq_ignore_ascii_case(b"SCAN") {
                if parts.len() >= 2 {
                    let cursor = parse_u64(&parts[1]);
                    let mut pattern = None;
                    let mut count = None;
                    let mut i = 2;
                    while i < parts.len() {
                        if parts[i].eq_ignore_ascii_case(b"MATCH") && i + 1 < parts.len() {
                            pattern = Some(parts[i + 1].clone());
                            i += 2;
                        } else if parts[i].eq_ignore_ascii_case(b"COUNT") && i + 1 < parts.len() {
                            count = Some(parse_u64(&parts[i + 1]));
                            i += 2;
                        } else {
                            i += 1;
                        }
                    }
                    return Command::Scan { cursor, pattern, count };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"WAIT") {
                if parts.len() >= 3 {
                    return Command::Wait { numreplicas: parse_i64(&parts[1]), timeout: parse_i64(&parts[2]) };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SAVE") {
                return Command::Save;
            }
        }
        5 => {
            if cmd_bytes.eq_ignore_ascii_case(b"MULTI") {
                return Command::Multi;
            } else if cmd_bytes.eq_ignore_ascii_case(b"LPUSH") {
                if parts.len() >= 3 {
                    return Command::LPush { key: parts[1].clone(), values: parts[2..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"RPUSH") {
                if parts.len() >= 3 {
                    return Command::RPush { key: parts[1].clone(), values: parts[2..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HKEYS") {
                if parts.len() >= 2 {
                    return Command::HKeys { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HVALS") {
                if parts.len() >= 2 {
                    return Command::HVals { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"ZRANK") {
                // ZRANK key member
                if parts.len() >= 3 {
                    return Command::ZRank { key: parts[1].clone(), member: parts[2].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"ZCARD") {
                // ZCARD key
                if parts.len() >= 2 {
                    return Command::ZCard { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SCARD") {
                if parts.len() >= 2 {
                    return Command::SCard { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SDIFF") {
                if parts.len() >= 2 {
                    return Command::SDiff { keys: parts[1..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HMGET") {
                if parts.len() >= 3 {
                    return Command::HMGet { key: parts[1].clone(), fields: parts[2..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HMSET") {
                if parts.len() >= 4 && (parts.len() - 2) % 2 == 0 {
                    let mut fields = Vec::new();
                    let mut i = 2;
                    while i + 1 < parts.len() {
                        fields.push((parts[i].clone(), parts[i + 1].clone()));
                        i += 2;
                    }
                    return Command::HMSet { key: parts[1].clone(), fields };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HSCAN") {
                if parts.len() >= 3 {
                    let cursor = parse_u64(&parts[2]);
                    return Command::HScan { key: parts[1].clone(), cursor, pattern: None, count: None };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SSCAN") {
                if parts.len() >= 3 {
                    let cursor = parse_u64(&parts[2]);
                    return Command::SScan { key: parts[1].clone(), cursor, pattern: None, count: None };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"ZSCAN") {
                if parts.len() >= 3 {
                    let cursor = parse_u64(&parts[2]);
                    return Command::ZScan { key: parts[1].clone(), cursor, pattern: None, count: None };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SETEX") {
                if parts.len() >= 4 {
                    return Command::SetEx { key: parts[1].clone(), seconds: parse_u64(&parts[2]), value: parts[3].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SETNX") {
                if parts.len() >= 3 {
                    return Command::SetNx { key: parts[1].clone(), value: parts[2].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"PSYNC") {
                if parts.len() >= 3 {
                    return Command::Psync { repl_id: parts[1].clone(), offset: parse_i64(&parts[2]) };
                }
            }
        }
        6 => {
            if cmd_bytes.eq_ignore_ascii_case(b"EXISTS") {
                if parts.len() >= 2 {
                    return Command::Exists { keys: parts[1..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SELECT") {
                if parts.len() >= 2 {
                    let db = parse_i64(&parts[1]);
                    return Command::Select { db };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"DBSIZE") {
                return Command::DbSize;
            } else if cmd_bytes.eq_ignore_ascii_case(b"EXPORT") {
                // EXPORT MERGED [filename]
                if parts.len() >= 2 && parts[1].eq_ignore_ascii_case(b"MERGED") {
                    let filename = if parts.len() >= 3 { Some(parts[2].clone()) } else { None };
                    return Command::ExportMerged { filename };
                }
                return Command::ExportMerged { filename: None };
            } else if cmd_bytes.eq_ignore_ascii_case(b"CLIENT") {
                if parts.len() >= 2 {
                    return Command::Client {
                        subcommand: String::from_utf8_lossy(&parts[1]).to_uppercase(),
                    };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"CONFIG") {
                if parts.len() >= 2 {
                    return Command::Config {
                        subcommand: String::from_utf8_lossy(&parts[1]).to_uppercase(),
                    };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"EXPIRE") {
                if parts.len() >= 3 {
                    return Command::Expire { key: parts[1].clone(), seconds: parse_u64(&parts[2]) };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"LRANGE") {
                if parts.len() >= 4 {
                    return Command::LRange { 
                        key: parts[1].clone(), 
                        start: parse_i64(&parts[2]),
                        stop: parse_i64(&parts[3]),
                    };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"LINDEX") {
                if parts.len() >= 3 {
                    return Command::LIndex { key: parts[1].clone(), index: parse_i64(&parts[2]) };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"ZRANGE") {
                // ZRANGE key start stop [WITHSCORES]
                if parts.len() >= 4 {
                    let withscores = parts.iter().any(|p| p.eq_ignore_ascii_case(b"WITHSCORES"));
                    return Command::ZRange { 
                        key: parts[1].clone(), 
                        start: parse_i64(&parts[2]),
                        stop: parse_i64(&parts[3]),
                        withscores,
                    };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"ZSCORE") {
                // ZSCORE key member
                if parts.len() >= 3 {
                    return Command::ZScore { key: parts[1].clone(), member: parts[2].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"INCRBY") {
                if parts.len() >= 3 {
                    return Command::IncrBy { key: parts[1].clone(), increment: parse_i64(&parts[2]) };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"DECRBY") {
                if parts.len() >= 3 {
                    return Command::DecrBy { key: parts[1].clone(), decrement: parse_i64(&parts[2]) };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"APPEND") {
                if parts.len() >= 3 {
                    return Command::Append { key: parts[1].clone(), value: parts[2].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"STRLEN") {
                if parts.len() >= 2 {
                    return Command::Strlen { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"BGSAVE") {
                return Command::BgSave;
            } else if cmd_bytes.eq_ignore_ascii_case(b"RENAME") {
                if parts.len() >= 3 {
                    return Command::Rename { key: parts[1].clone(), newkey: parts[2].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SINTER") {
                if parts.len() >= 2 {
                    return Command::SInter { keys: parts[1..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SUNION") {
                if parts.len() >= 2 {
                    return Command::SUnion { keys: parts[1..].to_vec() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"GETSET") {
                if parts.len() >= 3 {
                    return Command::GetSet { key: parts[1].clone(), value: parts[2].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"GETDEL") {
                if parts.len() >= 2 {
                    return Command::GetDel { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"MSETNX") {
                if parts.len() >= 3 && (parts.len() - 1) % 2 == 0 {
                    let mut pairs = Vec::new();
                    let mut i = 1;
                    while i + 1 < parts.len() {
                        pairs.push((parts[i].clone(), parts[i + 1].clone()));
                        i += 2;
                    }
                    return Command::MSetNx { pairs };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"BACKUP") {
                if parts.len() >= 2 {
                    if parts[1].eq_ignore_ascii_case(b"STATUS") {
                        return Command::BackupStatus;
                    } else if parts[1].eq_ignore_ascii_case(b"INFO") {
                        return Command::BackupInfo;
                    } else if parts[1].eq_ignore_ascii_case(b"LIST") {
                        return Command::BackupList;
                    } else if parts[1].eq_ignore_ascii_case(b"SNAPSHOT") {
                        return Command::BackupSnapshot;
                    } else if parts[1].eq_ignore_ascii_case(b"POLICY") {
                        // BACKUP POLICY [key] [value]
                        // BACKUP POLICY - show all
                        // BACKUP POLICY SET key value
                        // BACKUP POLICY GET key
                        if parts.len() >= 4 && parts[2].eq_ignore_ascii_case(b"SET") {
                            let key = parts[3].clone();
                            let value = if parts.len() >= 5 {
                                Some(parse_u64(&parts[4]))
                            } else {
                                None
                            };
                            return Command::BackupPolicy { key: Some(key), value };
                        } else if parts.len() >= 4 && parts[2].eq_ignore_ascii_case(b"GET") {
                            return Command::BackupPolicy { key: Some(parts[3].clone()), value: None };
                        }
                        return Command::BackupPolicy { key: None, value: None }; // Show all
                    }
                }
                return Command::BackupInfo; // Default to INFO
            }
        }
        7 => {
            if cmd_bytes.eq_ignore_ascii_case(b"DISCARD") {
                return Command::Discard;
            } else if cmd_bytes.eq_ignore_ascii_case(b"FLUSHDB") {
                return Command::FlushDb;
            } else if cmd_bytes.eq_ignore_ascii_case(b"RESTORE") {
                // RESTORE FROM <filename>
                if parts.len() >= 3 && parts[1].eq_ignore_ascii_case(b"FROM") {
                    return Command::RestoreFrom { filename: parts[2].clone() };
                }
                return Command::Unknown("RESTORE requires: RESTORE FROM <filename>".to_string());
            } else if cmd_bytes.eq_ignore_ascii_case(b"COMMAND") {
                if parts.len() >= 2 {
                    if parts[1].eq_ignore_ascii_case(b"DOCS") {
                        return Command::CommandDocs;
                    }
                }
                return Command::Command;
            } else if cmd_bytes.eq_ignore_ascii_case(b"PEXPIRE") {
                if parts.len() >= 3 {
                    return Command::PExpire { key: parts[1].clone(), milliseconds: parse_u64(&parts[2]) };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"PERSIST") {
                if parts.len() >= 2 {
                    return Command::Persist { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HGETALL") {
                if parts.len() >= 2 {
                    return Command::HGetAll { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HEXISTS") {
                if parts.len() >= 3 {
                    return Command::HExists { key: parts[1].clone(), field: parts[2].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HINCRBY") {
                if parts.len() >= 4 {
                    return Command::HIncrBy { key: parts[1].clone(), field: parts[2].clone(), increment: parse_i64(&parts[3]) };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"LINSERT") {
                if parts.len() >= 5 {
                    let before = parts[2].eq_ignore_ascii_case(b"BEFORE");
                    return Command::LInsert { key: parts[1].clone(), before, pivot: parts[3].clone(), value: parts[4].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"HSETNX") || cmd_bytes.eq_ignore_ascii_case(b"HSETNX") {
                if parts.len() >= 4 {
                    return Command::HSetNx { key: parts[1].clone(), field: parts[2].clone(), value: parts[3].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"CLUSTER") {
                if parts.len() >= 2 {
                    let sub = &parts[1];
                    if sub.eq_ignore_ascii_case(b"INFO") {
                        return Command::ClusterInfo;
                    } else if sub.eq_ignore_ascii_case(b"NODES") {
                        return Command::ClusterNodes;
                    } else if sub.eq_ignore_ascii_case(b"SLOTS") {
                        return Command::ClusterSlots;
                    } else if sub.eq_ignore_ascii_case(b"KEYSLOT") && parts.len() >= 3 {
                        return Command::ClusterKeyslot { key: parts[2].clone() };
                    } else if sub.eq_ignore_ascii_case(b"MEET") && parts.len() >= 4 {
                        return Command::ClusterMeet { 
                            ip: parts[2].clone(), 
                            port: parse_u64(&parts[3]) as u16 
                        };
                    } else if sub.eq_ignore_ascii_case(b"ADDSLOTS") && parts.len() >= 3 {
                        let slots: Vec<u16> = parts[2..].iter()
                            .map(|p| parse_u64(p) as u16)
                            .collect();
                        return Command::ClusterAddSlots { slots };
                    } else if sub.eq_ignore_ascii_case(b"DELSLOTS") && parts.len() >= 3 {
                        let slots: Vec<u16> = parts[2..].iter()
                            .map(|p| parse_u64(p) as u16)
                            .collect();
                        return Command::ClusterDelSlots { slots };
                    } else if sub.eq_ignore_ascii_case(b"REPLICATE") && parts.len() >= 3 {
                        return Command::ClusterReplicate { node_id: parts[2].clone() };
                    } else if sub.eq_ignore_ascii_case(b"FAILOVER") {
                        return Command::ClusterFailover;
                    } else if sub.eq_ignore_ascii_case(b"RESET") {
                        let hard = parts.get(2).map(|p| p.eq_ignore_ascii_case(b"HARD")).unwrap_or(false);
                        return Command::ClusterReset { hard };
                    }
                }
                return Command::ClusterInfo;  // Default subcommand
            } else if cmd_bytes.eq_ignore_ascii_case(b"SLAVEOF") || cmd_bytes.eq_ignore_ascii_case(b"REPLICAOF") {
                if parts.len() >= 3 {
                    return Command::ReplicaOf { 
                        host: parts[1].clone(), 
                        port: parse_u64(&parts[2]) as u16 
                    };
                }
            }
        }
        8 => {
            if cmd_bytes.eq_ignore_ascii_case(b"FLUSHALL") {
                return Command::FlushAll;
            } else if cmd_bytes.eq_ignore_ascii_case(b"REPLCONF") {
                return Command::ReplConf { args: parts[1..].to_vec() };
            } else if cmd_bytes.eq_ignore_ascii_case(b"SMEMBERS") {
                if parts.len() >= 2 {
                    return Command::SMembers { key: parts[1].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"GETRANGE") {
                if parts.len() >= 4 {
                    return Command::GetRange { key: parts[1].clone(), start: parse_i64(&parts[2]), end: parse_i64(&parts[3]) };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"SETRANGE") {
                if parts.len() >= 4 {
                    return Command::SetRange { key: parts[1].clone(), offset: parse_i64(&parts[2]), value: parts[3].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"RENAMENX") {
                if parts.len() >= 3 {
                    return Command::RenameNx { key: parts[1].clone(), newkey: parts[2].clone() };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"LASTSAVE") {
                return Command::LastSave;
            }
        }
        9 => {
            if cmd_bytes.eq_ignore_ascii_case(b"SISMEMBER") {
                if parts.len() >= 3 {
                    return Command::SIsMember { key: parts[1].clone(), member: parts[2].clone() };
                }
            }
        }
        11 => {
            if cmd_bytes.eq_ignore_ascii_case(b"SRANDMEMBER") {
                if parts.len() >= 2 {
                    let count = if parts.len() >= 3 { Some(parse_i64(&parts[2])) } else { None };
                    return Command::SRandMember { key: parts[1].clone(), count };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"INCRBYFLOAT") {
                if parts.len() >= 3 {
                    return Command::IncrByFloat { key: parts[1].clone(), increment: parse_f64(&parts[2]) };
                }
            }
        }
        12 => {
            if cmd_bytes.eq_ignore_ascii_case(b"HINCRBYFLOAT") {
                if parts.len() >= 4 {
                    return Command::HIncrByFloat { key: parts[1].clone(), field: parts[2].clone(), increment: parse_f64(&parts[3]) };
                }
            } else if cmd_bytes.eq_ignore_ascii_case(b"BGREWRITEAOF") {
                return Command::BgRewriteAof;
            }
        }
        _ => {}
    }

    // Extended command parser — handles all commands added after the original length-keyed dispatch.
    if let Some(c) = parse_extended(cmd_bytes, &parts) {
        return c;
    }

    // Fallback for unknown commands
    Command::Unknown(String::from_utf8_lossy(cmd_bytes).to_uppercase())
}

/// Extended command parser. Returns Some(Command) if matched, None otherwise.
fn parse_extended(cmd: &[u8], parts: &[Vec<u8>]) -> Option<Command> {
    fn parse_i64(b: &[u8]) -> i64 { std::str::from_utf8(b).ok().and_then(|s| s.parse().ok()).unwrap_or(0) }
    fn parse_u64(b: &[u8]) -> u64 { std::str::from_utf8(b).ok().and_then(|s| s.parse().ok()).unwrap_or(0) }
    fn parse_f64(b: &[u8]) -> f64 { std::str::from_utf8(b).ok().and_then(|s| s.parse().ok()).unwrap_or(0.0) }
    fn parse_usize(b: &[u8]) -> usize { std::str::from_utf8(b).ok().and_then(|s| s.parse().ok()).unwrap_or(0) }

    let eq = |s: &[u8]| cmd.eq_ignore_ascii_case(s);

    // ---------- Sorted-set extensions ----------
    if eq(b"ZINCRBY") && parts.len() >= 4 {
        return Some(Command::ZIncrBy { key: parts[1].clone(), increment: parse_f64(&parts[2]), member: parts[3].clone() });
    }
    if eq(b"ZRANGEBYSCORE") && parts.len() >= 4 {
        let (with_scores, offset, count) = parse_zrange_tail(&parts[4..]);
        return Some(Command::ZRangeByScore { key: parts[1].clone(), min: parts[2].clone(), max: parts[3].clone(), with_scores, offset, count });
    }
    if eq(b"ZREVRANGEBYSCORE") && parts.len() >= 4 {
        let (with_scores, offset, count) = parse_zrange_tail(&parts[4..]);
        return Some(Command::ZRevRangeByScore { key: parts[1].clone(), max: parts[2].clone(), min: parts[3].clone(), with_scores, offset, count });
    }
    if eq(b"ZCOUNT") && parts.len() >= 4 {
        return Some(Command::ZCount { key: parts[1].clone(), min: parts[2].clone(), max: parts[3].clone() });
    }
    if eq(b"ZPOPMIN") && parts.len() >= 2 {
        let count = if parts.len() >= 3 { parse_usize(&parts[2]) } else { 1 };
        return Some(Command::ZPopMin { key: parts[1].clone(), count });
    }
    if eq(b"ZPOPMAX") && parts.len() >= 2 {
        let count = if parts.len() >= 3 { parse_usize(&parts[2]) } else { 1 };
        return Some(Command::ZPopMax { key: parts[1].clone(), count });
    }
    if eq(b"ZREVRANK") && parts.len() >= 3 {
        return Some(Command::ZRevRank { key: parts[1].clone(), member: parts[2].clone() });
    }
    if eq(b"ZRANGEBYLEX") && parts.len() >= 4 {
        let (_, offset, count) = parse_zrange_tail(&parts[4..]);
        return Some(Command::ZRangeByLex { key: parts[1].clone(), min: parts[2].clone(), max: parts[3].clone(), offset, count });
    }
    if eq(b"ZLEXCOUNT") && parts.len() >= 4 {
        return Some(Command::ZLexCount { key: parts[1].clone(), min: parts[2].clone(), max: parts[3].clone() });
    }
    if (eq(b"ZUNIONSTORE") || eq(b"ZINTERSTORE")) && parts.len() >= 4 {
        let numkeys = parse_usize(&parts[2]);
        if 3 + numkeys > parts.len() { return None; }
        let keys: Vec<Vec<u8>> = parts[3..3+numkeys].to_vec();
        let (weights, aggregate) = parse_zstore_tail(&parts[3+numkeys..]);
        let dest = parts[1].clone();
        return Some(if eq(b"ZUNIONSTORE") {
            Command::ZUnionStore { dest, keys, weights, aggregate }
        } else {
            Command::ZInterStore { dest, keys, weights, aggregate }
        });
    }
    if eq(b"ZDIFFSTORE") && parts.len() >= 4 {
        let numkeys = parse_usize(&parts[2]);
        if 3 + numkeys > parts.len() { return None; }
        return Some(Command::ZDiffStore { dest: parts[1].clone(), keys: parts[3..3+numkeys].to_vec() });
    }

    // ---------- Bitmaps ----------
    if eq(b"SETBIT") && parts.len() >= 4 {
        let v = if parts[3].as_slice() == b"1" { 1 } else { 0 };
        return Some(Command::SetBit { key: parts[1].clone(), offset: parse_u64(&parts[2]), value: v });
    }
    if eq(b"GETBIT") && parts.len() >= 3 {
        return Some(Command::GetBit { key: parts[1].clone(), offset: parse_u64(&parts[2]) });
    }
    if eq(b"BITCOUNT") && parts.len() >= 2 {
        let start = parts.get(2).map(|b| parse_i64(b));
        let end = parts.get(3).map(|b| parse_i64(b));
        let bit_range = parts.get(4).map(|b| b.eq_ignore_ascii_case(b"BIT")).unwrap_or(false);
        return Some(Command::BitCount { key: parts[1].clone(), start, end, bit_range });
    }
    if eq(b"BITOP") && parts.len() >= 4 {
        let op = match parts[1].as_slice() {
            b"AND" | b"and" => BitOpKind::And,
            b"OR" | b"or" => BitOpKind::Or,
            b"XOR" | b"xor" => BitOpKind::Xor,
            b"NOT" | b"not" => BitOpKind::Not,
            _ => return Some(Command::Unknown("BITOP unknown op".into())),
        };
        return Some(Command::BitOp { op, dest: parts[2].clone(), srcs: parts[3..].to_vec() });
    }
    if eq(b"BITPOS") && parts.len() >= 3 {
        let bit = if parts[2].as_slice() == b"1" { 1 } else { 0 };
        let start = parts.get(3).map(|b| parse_i64(b));
        let end = parts.get(4).map(|b| parse_i64(b));
        return Some(Command::BitPos { key: parts[1].clone(), bit, start, end });
    }

    // ---------- HyperLogLog ----------
    if eq(b"PFADD") && parts.len() >= 2 {
        return Some(Command::PfAdd { key: parts[1].clone(), elements: parts[2..].to_vec() });
    }
    if eq(b"PFCOUNT") && parts.len() >= 2 {
        return Some(Command::PfCount { keys: parts[1..].to_vec() });
    }
    if eq(b"PFMERGE") && parts.len() >= 2 {
        return Some(Command::PfMerge { dest: parts[1].clone(), srcs: parts[2..].to_vec() });
    }

    // ---------- Geo ----------
    if eq(b"GEOADD") && parts.len() >= 5 && (parts.len() - 2) % 3 == 0 {
        let mut items = Vec::new();
        let mut i = 2;
        while i + 2 < parts.len() {
            items.push((parse_f64(&parts[i]), parse_f64(&parts[i+1]), parts[i+2].clone()));
            i += 3;
        }
        return Some(Command::GeoAdd { key: parts[1].clone(), items });
    }
    if eq(b"GEOPOS") && parts.len() >= 3 {
        return Some(Command::GeoPos { key: parts[1].clone(), members: parts[2..].to_vec() });
    }
    if eq(b"GEODIST") && parts.len() >= 4 {
        let unit = parts.get(4).map(|u| match u.as_slice() {
            b"km" | b"KM" => GeoUnit::Km,
            b"mi" | b"MI" => GeoUnit::Mi,
            b"ft" | b"FT" => GeoUnit::Ft,
            _ => GeoUnit::M,
        }).unwrap_or(GeoUnit::M);
        return Some(Command::GeoDist { key: parts[1].clone(), m1: parts[2].clone(), m2: parts[3].clone(), unit });
    }
    if eq(b"GEOSEARCH") && parts.len() >= 6 {
        // GEOSEARCH key FROMLONLAT lon lat BYRADIUS radius unit [COUNT n] [WITHCOORD] [WITHDIST]
        let mut lon = 0.0; let mut lat = 0.0; let mut radius_m = 0.0;
        let mut count = None; let mut with_coord = false; let mut with_dist = false;
        let mut i = 2;
        while i < parts.len() {
            match parts[i].as_slice() {
                b"FROMLONLAT" | b"fromlonlat" if i+2 < parts.len() => {
                    lon = parse_f64(&parts[i+1]); lat = parse_f64(&parts[i+2]); i += 3;
                }
                b"BYRADIUS" | b"byradius" if i+2 < parts.len() => {
                    let r = parse_f64(&parts[i+1]);
                    let unit_mult = match parts[i+2].as_slice() {
                        b"km" | b"KM" => 1000.0,
                        b"mi" | b"MI" => 1609.344,
                        b"ft" | b"FT" => 0.3048,
                        _ => 1.0,
                    };
                    radius_m = r * unit_mult;
                    i += 3;
                }
                b"COUNT" | b"count" if i+1 < parts.len() => { count = Some(parse_usize(&parts[i+1])); i += 2; }
                b"WITHCOORD" | b"withcoord" => { with_coord = true; i += 1; }
                b"WITHDIST" | b"withdist" => { with_dist = true; i += 1; }
                _ => i += 1,
            }
        }
        return Some(Command::GeoSearch { key: parts[1].clone(), lon, lat, radius_m, count, with_coord, with_dist });
    }

    // ---------- Streams ----------
    if eq(b"XADD") && parts.len() >= 5 && (parts.len() - 3) % 2 == 0 {
        let mut fields = Vec::new();
        let mut i = 3;
        while i + 1 < parts.len() { fields.push((parts[i].clone(), parts[i+1].clone())); i += 2; }
        return Some(Command::XAdd { key: parts[1].clone(), id: parts[2].clone(), fields });
    }
    if eq(b"XLEN") && parts.len() >= 2 {
        return Some(Command::XLen { key: parts[1].clone() });
    }
    if (eq(b"XRANGE") || eq(b"XREVRANGE")) && parts.len() >= 4 {
        let count = if parts.len() >= 6 && parts[4].eq_ignore_ascii_case(b"COUNT") { Some(parse_usize(&parts[5])) } else { None };
        return Some(if eq(b"XRANGE") {
            Command::XRange { key: parts[1].clone(), start: parts[2].clone(), end: parts[3].clone(), count }
        } else {
            Command::XRevRange { key: parts[1].clone(), end: parts[2].clone(), start: parts[3].clone(), count }
        });
    }
    if eq(b"XREAD") && parts.len() >= 4 {
        // XREAD [COUNT n] STREAMS k1 k2 ... id1 id2 ...
        let mut count = None;
        let mut idx = 1;
        if parts[idx].eq_ignore_ascii_case(b"COUNT") && idx+1 < parts.len() {
            count = Some(parse_usize(&parts[idx+1])); idx += 2;
        }
        if idx < parts.len() && parts[idx].eq_ignore_ascii_case(b"STREAMS") {
            idx += 1;
            let rest = &parts[idx..];
            if rest.len() % 2 != 0 { return None; }
            let half = rest.len() / 2;
            return Some(Command::XRead { count, keys: rest[..half].to_vec(), ids: rest[half..].to_vec() });
        }
    }

    // ---------- Stream consumer groups ----------
    if eq(b"XGROUP") && parts.len() >= 4 {
        let sub = &parts[1];
        if sub.eq_ignore_ascii_case(b"CREATE") && parts.len() >= 5 {
            return Some(Command::XGroupCreate {
                key: parts[2].clone(),
                group: parts[3].clone(),
                start_id: parts[4].clone(),
            });
        }
        if sub.eq_ignore_ascii_case(b"DESTROY") {
            return Some(Command::XGroupDestroy { key: parts[2].clone(), group: parts[3].clone() });
        }
    }
    if eq(b"XREADGROUP") && parts.len() >= 7 {
        // XREADGROUP GROUP <name> <consumer> [COUNT <n>] STREAMS <key1> ... <id1> ...
        if !parts[1].eq_ignore_ascii_case(b"GROUP") { return None; }
        let group = parts[2].clone();
        let consumer = parts[3].clone();
        let mut idx = 4;
        let mut count = None;
        if idx < parts.len() && parts[idx].eq_ignore_ascii_case(b"COUNT") && idx + 1 < parts.len() {
            count = Some(parse_usize(&parts[idx + 1]));
            idx += 2;
        }
        if idx >= parts.len() || !parts[idx].eq_ignore_ascii_case(b"STREAMS") { return None; }
        idx += 1;
        let rest = &parts[idx..];
        if rest.len() % 2 != 0 { return None; }
        let half = rest.len() / 2;
        return Some(Command::XReadGroup {
            group, consumer, count,
            keys: rest[..half].to_vec(),
            ids: rest[half..].to_vec(),
        });
    }
    if eq(b"XACK") && parts.len() >= 4 {
        return Some(Command::XAck { key: parts[1].clone(), group: parts[2].clone(), ids: parts[3..].to_vec() });
    }
    if eq(b"XPENDING") && parts.len() >= 3 {
        return Some(Command::XPending { key: parts[1].clone(), group: parts[2].clone() });
    }

    // ---------- Scripting ----------
    if eq(b"EVAL") && parts.len() >= 3 {
        let numkeys = parse_usize(&parts[2]);
        if 3 + numkeys > parts.len() { return None; }
        return Some(Command::Eval {
            script: parts[1].clone(),
            numkeys,
            keys: parts[3..3+numkeys].to_vec(),
            args: parts[3+numkeys..].to_vec(),
        });
    }
    if eq(b"EVALSHA") && parts.len() >= 3 {
        let numkeys = parse_usize(&parts[2]);
        if 3 + numkeys > parts.len() { return None; }
        return Some(Command::EvalSha {
            sha: parts[1].clone(),
            numkeys,
            keys: parts[3..3+numkeys].to_vec(),
            args: parts[3+numkeys..].to_vec(),
        });
    }
    if eq(b"SCRIPT") && parts.len() >= 2 {
        let sub = &parts[1];
        if sub.eq_ignore_ascii_case(b"LOAD") && parts.len() >= 3 {
            return Some(Command::ScriptLoad { script: parts[2].clone() });
        }
        if sub.eq_ignore_ascii_case(b"EXISTS") && parts.len() >= 3 {
            return Some(Command::ScriptExists { hashes: parts[2..].to_vec() });
        }
        if sub.eq_ignore_ascii_case(b"FLUSH") {
            return Some(Command::ScriptFlush);
        }
    }

    // ---------- Pub/Sub ----------
    if eq(b"SUBSCRIBE") && parts.len() >= 2 { return Some(Command::Subscribe { channels: parts[1..].to_vec() }); }
    if eq(b"UNSUBSCRIBE") { return Some(Command::Unsubscribe { channels: parts[1..].to_vec() }); }
    if eq(b"PSUBSCRIBE") && parts.len() >= 2 { return Some(Command::PSubscribe { patterns: parts[1..].to_vec() }); }
    if eq(b"PUNSUBSCRIBE") { return Some(Command::PUnsubscribe { patterns: parts[1..].to_vec() }); }
    if eq(b"PUBLISH") && parts.len() >= 3 { return Some(Command::Publish { channel: parts[1].clone(), message: parts[2].clone() }); }
    if eq(b"PUBSUB") && parts.len() >= 2 {
        let sub = &parts[1];
        if sub.eq_ignore_ascii_case(b"CHANNELS") {
            return Some(Command::PubSubChannels { pattern: parts.get(2).cloned() });
        }
        if sub.eq_ignore_ascii_case(b"NUMSUB") {
            return Some(Command::PubSubNumSub { channels: parts[2..].to_vec() });
        }
        if sub.eq_ignore_ascii_case(b"NUMPAT") {
            return Some(Command::PubSubNumPat);
        }
    }

    // ---------- WATCH / UNWATCH ----------
    if eq(b"WATCH") && parts.len() >= 2 { return Some(Command::Watch { keys: parts[1..].to_vec() }); }
    if eq(b"UNWATCH") { return Some(Command::Unwatch); }

    // ---------- Blocking ----------
    if eq(b"BLPOP") && parts.len() >= 3 {
        let timeout_ms = (parse_f64(&parts[parts.len()-1]) * 1000.0) as u64;
        return Some(Command::BLPop { keys: parts[1..parts.len()-1].to_vec(), timeout_ms });
    }
    if eq(b"BRPOP") && parts.len() >= 3 {
        let timeout_ms = (parse_f64(&parts[parts.len()-1]) * 1000.0) as u64;
        return Some(Command::BRPop { keys: parts[1..parts.len()-1].to_vec(), timeout_ms });
    }
    if eq(b"BZPOPMIN") && parts.len() >= 3 {
        let timeout_ms = (parse_f64(&parts[parts.len()-1]) * 1000.0) as u64;
        return Some(Command::BZPopMin { keys: parts[1..parts.len()-1].to_vec(), timeout_ms });
    }
    if eq(b"BZPOPMAX") && parts.len() >= 3 {
        let timeout_ms = (parse_f64(&parts[parts.len()-1]) * 1000.0) as u64;
        return Some(Command::BZPopMax { keys: parts[1..parts.len()-1].to_vec(), timeout_ms });
    }

    // ---------- Set-algebra writes ----------
    if eq(b"SINTERSTORE") && parts.len() >= 3 {
        return Some(Command::SInterStore { dest: parts[1].clone(), keys: parts[2..].to_vec() });
    }
    if eq(b"SUNIONSTORE") && parts.len() >= 3 {
        return Some(Command::SUnionStore { dest: parts[1].clone(), keys: parts[2..].to_vec() });
    }
    if eq(b"SDIFFSTORE") && parts.len() >= 3 {
        return Some(Command::SDiffStore { dest: parts[1].clone(), keys: parts[2..].to_vec() });
    }

    // ---------- SORT ----------
    if eq(b"SORT") && parts.len() >= 2 {
        let key = parts[1].clone();
        let mut by: Option<Vec<u8>> = None;
        let mut limit: Option<(i64, i64)> = None;
        let mut get: Vec<Vec<u8>> = Vec::new();
        let mut asc = true;
        let mut alpha = false;
        let mut store: Option<Vec<u8>> = None;
        let mut i = 2;
        while i < parts.len() {
            if parts[i].eq_ignore_ascii_case(b"BY") && i + 1 < parts.len() {
                by = Some(parts[i + 1].clone()); i += 2;
            } else if parts[i].eq_ignore_ascii_case(b"LIMIT") && i + 2 < parts.len() {
                let off = parse_i64(&parts[i + 1]);
                let cnt = parse_i64(&parts[i + 2]);
                limit = Some((off, cnt));
                i += 3;
            } else if parts[i].eq_ignore_ascii_case(b"GET") && i + 1 < parts.len() {
                get.push(parts[i + 1].clone()); i += 2;
            } else if parts[i].eq_ignore_ascii_case(b"ASC") { asc = true; i += 1; }
            else if parts[i].eq_ignore_ascii_case(b"DESC") { asc = false; i += 1; }
            else if parts[i].eq_ignore_ascii_case(b"ALPHA") { alpha = true; i += 1; }
            else if parts[i].eq_ignore_ascii_case(b"STORE") && i + 1 < parts.len() {
                store = Some(parts[i + 1].clone()); i += 2;
            } else { i += 1; }
        }
        return Some(Command::Sort { key, by, limit, get, asc, alpha, store });
    }

    // ---------- Utility ----------
    if eq(b"UNLINK") && parts.len() >= 2 { return Some(Command::Unlink { keys: parts[1..].to_vec() }); }
    if eq(b"TOUCH") && parts.len() >= 2 { return Some(Command::Touch { keys: parts[1..].to_vec() }); }
    if eq(b"COPY") && parts.len() >= 3 {
        let replace = parts.iter().skip(3).any(|a| a.eq_ignore_ascii_case(b"REPLACE"));
        return Some(Command::Copy { src: parts[1].clone(), dst: parts[2].clone(), replace });
    }
    if eq(b"RANDOMKEY") { return Some(Command::RandomKey); }
    if eq(b"MOVE") && parts.len() >= 3 { return Some(Command::Move { key: parts[1].clone(), db: parse_i64(&parts[2]) }); }
    if eq(b"OBJECT") && parts.len() >= 2 {
        return Some(Command::ObjectSub { sub: parts[1].clone(), key: parts.get(2).cloned() });
    }
    if eq(b"MEMORY") && parts.len() >= 2 {
        if parts[1].eq_ignore_ascii_case(b"USAGE") && parts.len() >= 3 {
            return Some(Command::MemoryUsage { key: parts[2].clone() });
        }
        if parts[1].eq_ignore_ascii_case(b"STATS") {
            return Some(Command::MemoryStats);
        }
    }
    if eq(b"DEBUG") && parts.len() >= 2 {
        return Some(Command::DebugSub { sub: parts[1].clone(), key: parts.get(2).cloned() });
    }
    if eq(b"SLOWLOG") && parts.len() >= 2 {
        return Some(Command::Slowlog { sub: parts[1].clone(), arg: parts.get(2).cloned() });
    }
    if eq(b"LATENCY") && parts.len() >= 2 {
        return Some(Command::Latency { sub: parts[1].clone() });
    }
    if eq(b"HELLO") {
        let proto = parts.get(1).map(|p| parse_i64(p));
        return Some(Command::Hello { proto });
    }
    if eq(b"RESET") { return Some(Command::Reset); }

    // ---------- Override SET / ZADD when extended flags are present ----------
    if eq(b"SET") && parts.len() >= 3 && set_uses_extended_flags(parts) {
        return Some(parse_set_ext(parts));
    }
    if eq(b"ZADD") && parts.len() >= 4 && zadd_uses_extended_flags(parts) {
        return Some(parse_zadd_ext(parts));
    }

    // ---------- Modern list / set commands ----------
    // LPOS key element [RANK rank] [COUNT count] [MAXLEN len]
    if eq(b"LPOS") && parts.len() >= 3 {
        let mut rank: i64 = 1;
        let mut count: Option<usize> = None;
        let mut maxlen: Option<usize> = None;
        let mut i = 3;
        while i < parts.len() {
            if parts[i].eq_ignore_ascii_case(b"RANK") && i + 1 < parts.len() {
                rank = parse_i64(&parts[i + 1]);
                i += 2;
            } else if parts[i].eq_ignore_ascii_case(b"COUNT") && i + 1 < parts.len() {
                count = Some(parse_usize(&parts[i + 1]));
                i += 2;
            } else if parts[i].eq_ignore_ascii_case(b"MAXLEN") && i + 1 < parts.len() {
                maxlen = Some(parse_usize(&parts[i + 1]));
                i += 2;
            } else { i += 1; }
        }
        return Some(Command::LPos { key: parts[1].clone(), element: parts[2].clone(), rank, count, maxlen });
    }

    // LMPOP numkeys key [key ...] LEFT|RIGHT [COUNT count]
    if eq(b"LMPOP") && parts.len() >= 4 {
        let numkeys = parse_usize(&parts[1]);
        if numkeys == 0 || 2 + numkeys > parts.len() { return None; }
        let keys = parts[2..2 + numkeys].to_vec();
        let dir_idx = 2 + numkeys;
        if dir_idx >= parts.len() { return None; }
        let left = if parts[dir_idx].eq_ignore_ascii_case(b"LEFT") { true }
                   else if parts[dir_idx].eq_ignore_ascii_case(b"RIGHT") { false }
                   else { return None; };
        let mut count: usize = 1;
        if dir_idx + 2 < parts.len() && parts[dir_idx + 1].eq_ignore_ascii_case(b"COUNT") {
            count = parse_usize(&parts[dir_idx + 2]).max(1);
        }
        return Some(Command::LMpop { keys, left, count });
    }

    // BLMPOP timeout numkeys key [key ...] LEFT|RIGHT [COUNT count]
    if eq(b"BLMPOP") && parts.len() >= 5 {
        let timeout_secs = parse_f64(&parts[1]);
        let timeout_ms = (timeout_secs * 1000.0).max(0.0) as u64;
        let numkeys = parse_usize(&parts[2]);
        if numkeys == 0 || 3 + numkeys > parts.len() { return None; }
        let keys = parts[3..3 + numkeys].to_vec();
        let dir_idx = 3 + numkeys;
        if dir_idx >= parts.len() { return None; }
        let left = if parts[dir_idx].eq_ignore_ascii_case(b"LEFT") { true }
                   else if parts[dir_idx].eq_ignore_ascii_case(b"RIGHT") { false }
                   else { return None; };
        let mut count: usize = 1;
        if dir_idx + 2 < parts.len() && parts[dir_idx + 1].eq_ignore_ascii_case(b"COUNT") {
            count = parse_usize(&parts[dir_idx + 2]).max(1);
        }
        return Some(Command::BLMpop { timeout_ms, keys, left, count });
    }

    // SMISMEMBER key member [member ...]
    if eq(b"SMISMEMBER") && parts.len() >= 3 {
        return Some(Command::SMisMember { key: parts[1].clone(), members: parts[2..].to_vec() });
    }

    // SINTERCARD numkeys key [key ...] [LIMIT n]
    if eq(b"SINTERCARD") && parts.len() >= 3 {
        let numkeys = parse_usize(&parts[1]);
        if numkeys == 0 || 2 + numkeys > parts.len() { return None; }
        let keys = parts[2..2 + numkeys].to_vec();
        let mut limit: usize = 0;  // 0 = no limit
        if 2 + numkeys + 1 < parts.len() && parts[2 + numkeys].eq_ignore_ascii_case(b"LIMIT") {
            limit = parse_usize(&parts[2 + numkeys + 1]);
        }
        return Some(Command::SInterCard { keys, limit });
    }

    None
}

fn parse_zrange_tail(tail: &[Vec<u8>]) -> (bool, usize, Option<usize>) {
    let mut with_scores = false;
    let mut offset = 0usize;
    let mut count: Option<usize> = None;
    let mut i = 0;
    while i < tail.len() {
        if tail[i].eq_ignore_ascii_case(b"WITHSCORES") { with_scores = true; i += 1; }
        else if tail[i].eq_ignore_ascii_case(b"LIMIT") && i + 2 < tail.len() {
            offset = std::str::from_utf8(&tail[i+1]).ok().and_then(|s| s.parse().ok()).unwrap_or(0);
            count = std::str::from_utf8(&tail[i+2]).ok().and_then(|s| s.parse().ok());
            i += 3;
        } else { i += 1; }
    }
    (with_scores, offset, count)
}

fn parse_zstore_tail(tail: &[Vec<u8>]) -> (Option<Vec<f64>>, ZAgg) {
    let mut weights = None;
    let mut agg = ZAgg::Sum;
    let mut i = 0;
    while i < tail.len() {
        if tail[i].eq_ignore_ascii_case(b"WEIGHTS") {
            let mut w = Vec::new();
            i += 1;
            while i < tail.len() {
                if let Ok(s) = std::str::from_utf8(&tail[i]) {
                    if let Ok(v) = s.parse::<f64>() { w.push(v); i += 1; continue; }
                }
                break;
            }
            weights = Some(w);
        } else if tail[i].eq_ignore_ascii_case(b"AGGREGATE") && i + 1 < tail.len() {
            agg = match tail[i+1].as_slice() {
                b"MIN" | b"min" => ZAgg::Min,
                b"MAX" | b"max" => ZAgg::Max,
                _ => ZAgg::Sum,
            };
            i += 2;
        } else { i += 1; }
    }
    (weights, agg)
}

fn set_uses_extended_flags(parts: &[Vec<u8>]) -> bool {
    parts.iter().skip(3).any(|p| {
        p.eq_ignore_ascii_case(b"NX") || p.eq_ignore_ascii_case(b"XX")
        || p.eq_ignore_ascii_case(b"KEEPTTL") || p.eq_ignore_ascii_case(b"EXAT")
        || p.eq_ignore_ascii_case(b"PXAT") || p.eq_ignore_ascii_case(b"GET")
    })
}

fn parse_set_ext(parts: &[Vec<u8>]) -> Command {
    let mut ex = None; let mut px = None; let mut exat = None; let mut pxat = None;
    let mut nx = false; let mut xx = false; let mut keepttl = false; let mut get = false;
    let mut i = 3;
    while i < parts.len() {
        let p = &parts[i];
        if p.eq_ignore_ascii_case(b"EX") && i + 1 < parts.len() {
            ex = std::str::from_utf8(&parts[i+1]).ok().and_then(|s| s.parse().ok()); i += 2;
        } else if p.eq_ignore_ascii_case(b"PX") && i + 1 < parts.len() {
            px = std::str::from_utf8(&parts[i+1]).ok().and_then(|s| s.parse().ok()); i += 2;
        } else if p.eq_ignore_ascii_case(b"EXAT") && i + 1 < parts.len() {
            exat = std::str::from_utf8(&parts[i+1]).ok().and_then(|s| s.parse().ok()); i += 2;
        } else if p.eq_ignore_ascii_case(b"PXAT") && i + 1 < parts.len() {
            pxat = std::str::from_utf8(&parts[i+1]).ok().and_then(|s| s.parse().ok()); i += 2;
        } else if p.eq_ignore_ascii_case(b"NX") { nx = true; i += 1; }
        else if p.eq_ignore_ascii_case(b"XX") { xx = true; i += 1; }
        else if p.eq_ignore_ascii_case(b"KEEPTTL") { keepttl = true; i += 1; }
        else if p.eq_ignore_ascii_case(b"GET") { get = true; i += 1; }
        else { i += 1; }
    }
    Command::SetExt { key: parts[1].clone(), value: parts[2].clone(), ex, px, exat, pxat, nx, xx, keepttl, get }
}

fn zadd_uses_extended_flags(parts: &[Vec<u8>]) -> bool {
    parts.iter().skip(2).any(|p| {
        let s = p.as_slice();
        s.eq_ignore_ascii_case(b"NX") || s.eq_ignore_ascii_case(b"XX")
        || s.eq_ignore_ascii_case(b"GT") || s.eq_ignore_ascii_case(b"LT")
        || s.eq_ignore_ascii_case(b"CH") || s.eq_ignore_ascii_case(b"INCR")
    })
}

fn parse_zadd_ext(parts: &[Vec<u8>]) -> Command {
    let mut nx = false; let mut xx = false; let mut gt = false; let mut lt = false;
    let mut ch = false; let mut incr = false;
    let mut i = 2;
    while i < parts.len() {
        let p = &parts[i];
        if p.eq_ignore_ascii_case(b"NX") { nx = true; i += 1; }
        else if p.eq_ignore_ascii_case(b"XX") { xx = true; i += 1; }
        else if p.eq_ignore_ascii_case(b"GT") { gt = true; i += 1; }
        else if p.eq_ignore_ascii_case(b"LT") { lt = true; i += 1; }
        else if p.eq_ignore_ascii_case(b"CH") { ch = true; i += 1; }
        else if p.eq_ignore_ascii_case(b"INCR") { incr = true; i += 1; }
        else { break; }
    }
    let mut members = Vec::new();
    while i + 1 < parts.len() {
        let score = std::str::from_utf8(&parts[i]).ok().and_then(|s| s.parse().ok()).unwrap_or(0.0);
        members.push((score, parts[i+1].clone()));
        i += 2;
    }
    Command::ZAddExt { key: parts[1].clone(), members, nx, xx, gt, lt, ch, incr }
}

#[inline(always)]
fn find_crlf(buf: &[u8]) -> Option<usize> {
    use memchr::memchr;
    let mut offset = 0;
    while let Some(idx) = memchr(b'\r', &buf[offset..]) {
        let pos = offset + idx;
        if pos + 1 < buf.len() && buf[pos + 1] == b'\n' {
            return Some(pos);
        }
        offset = pos + 1;
    }
    None
}

/// Hash a key (bytes) to u64 for storage
#[inline(always)]
pub fn hash_key(key: &[u8]) -> u64 {
    // SECURITY: Use seeds from env or default to fixed seeds (for backward compat)
    // To secure against collision attacks, set FENICDB_HASH_SEED="123,456,789,101"
    static SEEDS: std::sync::OnceLock<[u64; 4]> = std::sync::OnceLock::new();
    let seeds = SEEDS.get_or_init(|| {
        if let Ok(seed_str) = std::env::var("FENICDB_HASH_SEED") {
            let parts: Vec<u64> = seed_str.split(',')
                .filter_map(|s| s.trim().parse().ok())
                .collect();
            if parts.len() == 4 {
                log::info!("SECURITY: Using custom hash seeds");
                return [parts[0], parts[1], parts[2], parts[3]];
            }
        }
        // Default fixed seeds (warn about potential collision attacks)
        // log::warn!("SECURITY: Using fixed hash seeds (INSECURE). Set FENICDB_HASH_SEED to randomize.");
        [1, 2, 3, 4]
    });
    
    ahash::RandomState::with_seeds(seeds[0], seeds[1], seeds[2], seeds[3]).hash_one(key)
}
