// FenicDB Library - Expose modules for binaries and external tools

pub mod storage;
pub mod aof;
pub mod rdb;
pub mod resp;
pub mod compression;

// Security modules
pub mod acl;
pub mod ratelimit;
pub mod audit;
pub mod password_validator;
pub mod encryption;
pub mod secrets;

// Dashboard
pub mod stats;
pub mod templates;

// Backup system
pub mod backup;

// Configuration
pub mod config;

// Pub/Sub registry (SUBSCRIBE/PUBLISH/PSUBSCRIBE)
pub mod pubsub;

// WATCH/UNWATCH key-version registry for optimistic MULTI/EXEC
pub mod watch;

// Bitmap commands (SETBIT/GETBIT/BITCOUNT/BITOP/BITPOS)
pub mod bitmap;

// HyperLogLog probabilistic cardinality (PFADD/PFCOUNT/PFMERGE)
pub mod hyperloglog;

// Streams primitive (XADD/XLEN/XRANGE/XREVRANGE/XREAD + consumer groups)
pub mod streams;

// Lua scripting (EVAL / EVALSHA / SCRIPT)
pub mod scripting;

// Blocking-command waiter registry (BLPOP / BRPOP / BZPOPMIN / BZPOPMAX)
pub mod blocking;

// Slow-query log
pub mod slowlog;

// Sentinel: HA monitoring + failover
pub mod sentinel;
