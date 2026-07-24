//! Redis-Sentinel-compatible high-availability monitor.
//!
//! This is **Phase 1** of Sentinel: the structural skeleton, configuration registry,
//! periodic PING/INFO health checks, and the failover orchestration plumbing.
//!
//! What works:
//! * `SENTINEL MASTERS / MASTER / REPLICAS / SENTINELS / GET-MASTER-ADDR-BY-NAME / CKQUORUM /
//!   FAILOVER / IS-MASTER-DOWN-BY-ADDR` answer correctly against the in-memory model.
//! * The monitor loop pings the master, parses `INFO replication`, and flips SDOWN.
//! * `PUBLISH __sentinel__:hello` is emitted on the local pubsub bus once per tick so other
//!   sentinels (in the same process) can in principle discover us.
//! * Explicit failover via `force_failover()` walks: select replica → SLAVEOF NO ONE → poll
//!   for `role:master` → SLAVEOF <new> to the rest.
//!
//! What's stubbed (documented inline with `// TODO:`):
//! * Cross-process peer-sentinel discovery via a real `__sentinel__:hello` SUBSCRIBE loop.
//! * Vote tally for ODOWN — `is_master_down_by_addr` returns this sentinel's local opinion only.
//! * Replica auto-discovery from `INFO replication`'s `slaveN:` lines (parser exists but the
//!   merge into the replica list is one-shot, not maintenance-free).
//! * Persistent sentinel.conf rewrite — config lives in memory.
//! * TLS for sentinel-to-server connections.
//! * Concurrency cap from `parallel_syncs` during SLAVEOF reconfiguration.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use log::{error, info, warn};
use parking_lot::RwLock;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// ============================================================================
// Types
// ============================================================================

#[derive(Debug, Clone)]
pub struct MonitoredMaster {
    pub name: String,
    pub addr: SocketAddr,
    pub quorum: u32,
    pub down_after_ms: u64,
    pub failover_timeout_ms: u64,
    pub parallel_syncs: u32,
}

#[derive(Debug, Clone)]
pub struct ReplicaInfo {
    pub addr: SocketAddr,
    pub run_id: Option<String>,
    pub last_offset: i64,
    pub last_ping_ok_ms: u64,
    pub role_reported: String,
}

#[derive(Debug, Clone)]
pub struct PeerSentinelInfo {
    pub addr: SocketAddr,
    pub run_id: Option<String>,
    pub last_hello_ms: u64,
    pub leader_vote_epoch: u64,
    pub leader_vote_target: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FailoverState {
    None,
    WaitStart,
    SelectReplica { candidate: SocketAddr },
    SendSlaveOfNoOne { candidate: SocketAddr, sent_at_ms: u64 },
    WaitPromotion { candidate: SocketAddr, started_at_ms: u64 },
    ReconfigSlaves { new_master: SocketAddr, reconfigured: u32 },
    Done { new_master: SocketAddr },
}

#[derive(Debug, Clone)]
pub struct MasterRuntimeState {
    pub last_ok_ms: u64,
    pub sdown: bool,
    pub odown: bool,
    pub role_reported: String,
    pub replicas: Vec<ReplicaInfo>,
    pub peer_sentinels: Vec<PeerSentinelInfo>,
    pub run_id: Option<String>,
    pub last_offset: i64,
    pub leader_epoch: u64,
    pub failover_state: FailoverState,
}

impl Default for MasterRuntimeState {
    fn default() -> Self {
        Self {
            last_ok_ms: now_ms(),
            sdown: false,
            odown: false,
            role_reported: "unknown".to_string(),
            replicas: Vec::new(),
            peer_sentinels: Vec::new(),
            run_id: None,
            last_offset: 0,
            leader_epoch: 0,
            failover_state: FailoverState::None,
        }
    }
}

#[derive(Debug)]
pub struct SentinelState {
    pub my_run_id: String,
    pub current_epoch: u64,
    pub masters: HashMap<String, (MonitoredMaster, MasterRuntimeState)>,
    pub my_port: u16,
}

impl SentinelState {
    pub fn new(my_port: u16) -> Self {
        Self {
            my_run_id: generate_run_id(),
            current_epoch: 0,
            masters: HashMap::new(),
            my_port,
        }
    }
}

pub fn state() -> &'static RwLock<SentinelState> {
    static SINGLETON: OnceLock<RwLock<SentinelState>> = OnceLock::new();
    SINGLETON.get_or_init(|| {
        let port = std::env::var("SENTINEL_PORT")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(26379u16);
        RwLock::new(SentinelState::new(port))
    })
}

// ============================================================================
// Utilities
// ============================================================================

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn generate_run_id() -> String {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id() as u128;
    format!("{:032x}{:08x}", ts, pid)
}

// ============================================================================
// Configuration management — backs SENTINEL MONITOR/REMOVE/SET
// ============================================================================

/// Register a master for monitoring. If the name already exists, replaces the configuration
/// and resets the runtime state.
pub fn add_master(
    name: String,
    ip: &str,
    port: u16,
    quorum: u32,
    down_after_ms: u64,
    failover_timeout_ms: u64,
    parallel_syncs: u32,
) -> Result<(), String> {
    let addr_str = format!("{}:{}", ip, port);
    let addr: SocketAddr = addr_str
        .parse()
        .map_err(|_| format!("ERR invalid address {}", addr_str))?;

    let cfg = MonitoredMaster {
        name: name.clone(),
        addr,
        quorum,
        down_after_ms,
        failover_timeout_ms,
        parallel_syncs,
    };
    let runtime = MasterRuntimeState::default();

    let mut st = state().write();
    st.masters.insert(name, (cfg, runtime));
    Ok(())
}

pub fn remove_master(name: &str) -> bool {
    state().write().masters.remove(name).is_some()
}

/// Update a single configuration field for a master.
pub fn set_master_option(name: &str, option: &str, value: &str) -> Result<(), String> {
    let mut st = state().write();
    let (cfg, _) = st
        .masters
        .get_mut(name)
        .ok_or_else(|| format!("ERR No such master with that name ({})", name))?;
    match option.to_ascii_lowercase().as_str() {
        "down-after-milliseconds" => {
            cfg.down_after_ms = value
                .parse()
                .map_err(|_| "ERR invalid down-after-milliseconds value".to_string())?;
        }
        "failover-timeout" => {
            cfg.failover_timeout_ms = value
                .parse()
                .map_err(|_| "ERR invalid failover-timeout value".to_string())?;
        }
        "parallel-syncs" => {
            cfg.parallel_syncs = value
                .parse()
                .map_err(|_| "ERR invalid parallel-syncs value".to_string())?;
        }
        "quorum" => {
            cfg.quorum = value
                .parse()
                .map_err(|_| "ERR invalid quorum value".to_string())?;
        }
        other => {
            return Err(format!("ERR unknown option '{}'", other));
        }
    }
    Ok(())
}

// ============================================================================
// Read-side summaries — back SENTINEL MASTERS/MASTER/REPLICAS/SENTINELS/etc.
// ============================================================================

fn master_field_map(name: &str, cfg: &MonitoredMaster, runtime: &MasterRuntimeState) -> Vec<(String, String)> {
    let flags = if runtime.odown {
        "o_down"
    } else if runtime.sdown {
        "s_down"
    } else {
        "ok"
    };
    vec![
        ("name".into(), name.into()),
        ("ip".into(), cfg.addr.ip().to_string()),
        ("port".into(), cfg.addr.port().to_string()),
        ("runid".into(), runtime.run_id.clone().unwrap_or_default()),
        ("flags".into(), flags.into()),
        ("role".into(), runtime.role_reported.clone()),
        ("last-ok-ping-reply".into(), runtime.last_ok_ms.to_string()),
        (
            "last-ping-sent".into(),
            now_ms().saturating_sub(runtime.last_ok_ms).to_string(),
        ),
        ("master-link-status".into(), if runtime.sdown { "down".into() } else { "ok".into() }),
        ("master-link-down-time".into(), if runtime.sdown { now_ms().saturating_sub(runtime.last_ok_ms).to_string() } else { "0".into() }),
        ("master-host".into(), cfg.addr.ip().to_string()),
        ("master-port".into(), cfg.addr.port().to_string()),
        ("quorum".into(), cfg.quorum.to_string()),
        ("down-after-milliseconds".into(), cfg.down_after_ms.to_string()),
        ("failover-timeout".into(), cfg.failover_timeout_ms.to_string()),
        ("parallel-syncs".into(), cfg.parallel_syncs.to_string()),
        ("num-slaves".into(), runtime.replicas.len().to_string()),
        ("num-other-sentinels".into(), runtime.peer_sentinels.len().to_string()),
        ("config-epoch".into(), runtime.leader_epoch.to_string()),
        ("current-epoch".into(), state_current_epoch().to_string()),
    ]
}

fn state_current_epoch() -> u64 {
    state().read().current_epoch
}

pub fn masters_summary() -> Vec<Vec<(String, String)>> {
    let st = state().read();
    st.masters
        .iter()
        .map(|(name, (cfg, rt))| master_field_map(name, cfg, rt))
        .collect()
}

pub fn master_summary(name: &str) -> Option<Vec<(String, String)>> {
    let st = state().read();
    st.masters
        .get(name)
        .map(|(cfg, rt)| master_field_map(name, cfg, rt))
}

pub fn replicas_summary(name: &str) -> Vec<Vec<(String, String)>> {
    let st = state().read();
    let Some((_, rt)) = st.masters.get(name) else {
        return Vec::new();
    };
    rt.replicas
        .iter()
        .map(|r| {
            let down = r.last_ping_ok_ms == 0
                || now_ms().saturating_sub(r.last_ping_ok_ms) > 30_000;
            vec![
                ("name".into(), format!("{}", r.addr)),
                ("ip".into(), r.addr.ip().to_string()),
                ("port".into(), r.addr.port().to_string()),
                ("runid".into(), r.run_id.clone().unwrap_or_default()),
                ("flags".into(), if down { "s_down,slave".into() } else { "slave".into() }),
                ("role".into(), r.role_reported.clone()),
                ("last-ping-reply".into(), now_ms().saturating_sub(r.last_ping_ok_ms).to_string()),
                ("slave-repl-offset".into(), r.last_offset.to_string()),
            ]
        })
        .collect()
}

pub fn peer_sentinels_summary(name: &str) -> Vec<Vec<(String, String)>> {
    let st = state().read();
    let Some((_, rt)) = st.masters.get(name) else {
        return Vec::new();
    };
    rt.peer_sentinels
        .iter()
        .map(|p| {
            vec![
                ("name".into(), format!("{}", p.addr)),
                ("ip".into(), p.addr.ip().to_string()),
                ("port".into(), p.addr.port().to_string()),
                ("runid".into(), p.run_id.clone().unwrap_or_default()),
                ("last-hello-message".into(), now_ms().saturating_sub(p.last_hello_ms).to_string()),
                ("voted-leader".into(), p.leader_vote_target.clone().unwrap_or_default()),
                ("voted-leader-epoch".into(), p.leader_vote_epoch.to_string()),
            ]
        })
        .collect()
}

pub fn get_master_addr(name: &str) -> Option<(String, u16)> {
    let st = state().read();
    st.masters
        .get(name)
        .map(|(cfg, _)| (cfg.addr.ip().to_string(), cfg.addr.port()))
}

/// Verify the quorum is reachable. Returns the number of sentinels available (including self).
pub fn ckquorum(name: &str) -> Result<String, String> {
    let st = state().read();
    let (cfg, rt) = st
        .masters
        .get(name)
        .ok_or_else(|| format!("ERR No such master with that name ({})", name))?;
    // We count ourselves + peers that we've heard from in the last 30s.
    let now = now_ms();
    let live_peers = rt
        .peer_sentinels
        .iter()
        .filter(|p| now.saturating_sub(p.last_hello_ms) < 30_000)
        .count() as u32;
    let total = 1 + live_peers;
    if total >= cfg.quorum {
        Ok(format!("OK {} usable Sentinels. Quorum and failover authorization can be reached", total))
    } else {
        Err(format!(
            "NOQUORUM Not enough available Sentinels to reach the specified quorum for master '{}'. {} usable Sentinels are reachable, for failover at least {} are required",
            name, total, cfg.quorum
        ))
    }
}

// ============================================================================
// Down-by-addr vote — back SENTINEL IS-MASTER-DOWN-BY-ADDR
// ============================================================================

/// Returns `(is_down, leader_runid, leader_epoch)`. `leader_runid` is `*` if we have no opinion.
/// Single-process opinion only — this is what *we* think; quorum aggregation happens by the
/// requester sending this to N peers and counting.
pub fn is_master_down_by_addr(
    ip: &str,
    port: u16,
    requester_epoch: u64,
    requester_runid: &str,
) -> (bool, String, u64) {
    let st = state().read();
    // Find a master by ip:port
    let down = st
        .masters
        .values()
        .find(|(cfg, _)| cfg.addr.ip().to_string() == ip && cfg.addr.port() == port)
        .map(|(_, rt)| rt.sdown || rt.odown)
        .unwrap_or(false);

    let leader_runid = if !requester_runid.is_empty() && requester_runid != "*" {
        // We're being asked to grant a vote. In Phase 1, grant it if the requester's epoch
        // is at least our current epoch.
        if requester_epoch >= st.current_epoch {
            requester_runid.to_string()
        } else {
            "*".to_string()
        }
    } else {
        "*".to_string()
    };

    (down, leader_runid, st.current_epoch)
}

// ============================================================================
// Failover — called from SENTINEL FAILOVER or auto from monitor loop
// ============================================================================

/// Mark the named master as needing a failover. Returns Err if no such master.
pub fn force_failover(name: &str) -> Result<(), String> {
    let mut st = state().write();
    let (_, rt) = st
        .masters
        .get_mut(name)
        .ok_or_else(|| format!("ERR No such master with that name ({})", name))?;
    rt.odown = true;
    rt.failover_state = FailoverState::WaitStart;
    Ok(())
}

/// Try to drive any in-progress failover one step forward. Called from the monitor loop
/// (after refreshing master state) so the failover advances on the tick cadence.
async fn drive_failover(name: &str) {
    let snapshot = {
        let st = state().read();
        st.masters.get(name).map(|(c, r)| (c.clone(), r.clone()))
    };
    let Some((cfg, rt)) = snapshot else { return };

    match rt.failover_state {
        FailoverState::None => return,
        FailoverState::Done { .. } => return,
        FailoverState::WaitStart => {
            // Pick the best replica.
            let Some(candidate) = pick_best_replica(&rt) else {
                warn!("Sentinel: failover for {} aborted — no replicas known yet", name);
                return;
            };
            info!("Sentinel: failover for {} → promoting {}", name, candidate);
            transition(name, FailoverState::SendSlaveOfNoOne { candidate, sent_at_ms: now_ms() });
            // Fire the SLAVEOF NO ONE.
            match raw_resp_call(candidate, &[b"SLAVEOF", b"NO", b"ONE"], 5_000).await {
                Ok(_) => transition(name, FailoverState::WaitPromotion { candidate, started_at_ms: now_ms() }),
                Err(e) => {
                    error!("Sentinel: SLAVEOF NO ONE to {} failed: {}", candidate, e);
                    transition(name, FailoverState::None);
                }
            }
        }
        FailoverState::SendSlaveOfNoOne { candidate, .. } |
        FailoverState::SelectReplica { candidate } => {
            // Pre-flight is handled in WaitStart; this is a re-entry from a prior tick.
            transition(name, FailoverState::WaitPromotion { candidate, started_at_ms: now_ms() });
        }
        FailoverState::WaitPromotion { candidate, started_at_ms } => {
            // Poll the candidate's role.
            if let Ok(info) = info_replication(candidate).await {
                if info.contains("role:master") {
                    info!("Sentinel: {} promoted, reconfiguring other replicas", candidate);
                    transition(name, FailoverState::ReconfigSlaves { new_master: candidate, reconfigured: 0 });
                    return;
                }
            }
            if now_ms().saturating_sub(started_at_ms) > cfg.failover_timeout_ms {
                error!("Sentinel: promotion timeout for {}", candidate);
                transition(name, FailoverState::None);
            }
        }
        FailoverState::ReconfigSlaves { new_master, reconfigured: _ } => {
            // Send SLAVEOF <new_master> to every other replica. Parallel-syncs not enforced.
            let replicas: Vec<SocketAddr> = rt
                .replicas
                .iter()
                .map(|r| r.addr)
                .filter(|a| *a != new_master)
                .collect();
            let ip = new_master.ip().to_string();
            let port_str = new_master.port().to_string();
            let mut count = 0u32;
            for r in replicas {
                let args: [&[u8]; 3] = [b"SLAVEOF", ip.as_bytes(), port_str.as_bytes()];
                if raw_resp_call(r, &args, 5_000).await.is_ok() {
                    count += 1;
                }
            }
            info!("Sentinel: reconfigured {} replicas to follow new master {}", count, new_master);
            // Update our own configured master to the new one.
            {
                let mut st = state().write();
                if let Some((cfg, rt)) = st.masters.get_mut(name) {
                    cfg.addr = new_master;
                    rt.sdown = false;
                    rt.odown = false;
                    rt.failover_state = FailoverState::Done { new_master };
                    rt.last_ok_ms = now_ms();
                }
            }
        }
    }
}

fn transition(name: &str, next: FailoverState) {
    let mut st = state().write();
    if let Some((_, rt)) = st.masters.get_mut(name) {
        rt.failover_state = next;
    }
}

fn pick_best_replica(rt: &MasterRuntimeState) -> Option<SocketAddr> {
    let now = now_ms();
    rt.replicas
        .iter()
        .filter(|r| r.last_ping_ok_ms > 0 && now.saturating_sub(r.last_ping_ok_ms) < 30_000)
        .max_by(|a, b| {
            // Prefer higher offset; tiebreak lower run_id (lex).
            a.last_offset
                .cmp(&b.last_offset)
                .then_with(|| b.run_id.cmp(&a.run_id))
        })
        .map(|r| r.addr)
}

// ============================================================================
// Monitor loop
// ============================================================================

/// Run the monitoring loop forever. Pings configured masters every second, flips SDOWN
/// after `down_after_ms`, advances any in-flight failover state machine.
pub async fn run_monitor_loop() {
    info!("Sentinel monitor loop starting");
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        let names: Vec<String> = state().read().masters.keys().cloned().collect();
        for name in names {
            if let Err(e) = tick_master(&name).await {
                warn!("Sentinel: monitor tick for {} failed: {}", name, e);
            }
            drive_failover(&name).await;
        }
        // PUBLISH __sentinel__:hello on the local pubsub bus so other in-process sentinels
        // (or pubsub subscribers via the dashboard) can see liveness. Cross-process discovery
        // requires a real SUBSCRIBE loop — see module doc.
        publish_hello().await;
    }
}

async fn tick_master(name: &str) -> Result<(), String> {
    let cfg = state()
        .read()
        .masters
        .get(name)
        .map(|(c, _)| c.clone())
        .ok_or_else(|| "master vanished".to_string())?;

    // PING
    let ping_ok = raw_resp_call(cfg.addr, &[b"PING"], 1_000).await.is_ok();
    if ping_ok {
        let mut st = state().write();
        if let Some((_, rt)) = st.masters.get_mut(name) {
            rt.last_ok_ms = now_ms();
            rt.sdown = false;
        }
    } else {
        let mut st = state().write();
        if let Some((_, rt)) = st.masters.get_mut(name) {
            if now_ms().saturating_sub(rt.last_ok_ms) > cfg.down_after_ms {
                if !rt.sdown {
                    warn!("Sentinel: master {} flipped SDOWN (no PONG for >{}ms)", name, cfg.down_after_ms);
                }
                rt.sdown = true;
            }
        }
    }

    // INFO replication — only when we can talk to the master.
    if ping_ok {
        if let Ok(info) = info_replication(cfg.addr).await {
            apply_info(name, &info);
        }
    }
    Ok(())
}

async fn info_replication(addr: SocketAddr) -> Result<String, String> {
    let v = raw_resp_call(addr, &[b"INFO", b"replication"], 2_000)
        .await
        .map_err(|e| e.to_string())?;
    match v {
        RespBulk::String(s) => Ok(s),
        RespBulk::Other => Err("INFO replication: unexpected RESP shape".into()),
    }
}

/// Apply a parsed INFO replication block to the master's runtime state.
fn apply_info(name: &str, info: &str) {
    let mut st = state().write();
    let Some((_, rt)) = st.masters.get_mut(name) else { return };
    for line in info.lines() {
        let line = line.trim();
        if let Some(v) = line.strip_prefix("role:") {
            rt.role_reported = v.to_string();
        } else if let Some(v) = line.strip_prefix("master_replid:") {
            rt.run_id = Some(v.to_string());
        } else if let Some(v) = line.strip_prefix("master_repl_offset:") {
            rt.last_offset = v.parse().unwrap_or(0);
        } else if line.starts_with("slave") && line.contains("ip=") && line.contains("port=") {
            // Lines look like: slave0:ip=127.0.0.1,port=6380,state=online,offset=...,lag=0
            if let Some(after) = line.split_once(':').map(|x| x.1) {
                let mut ip = String::new();
                let mut port = 0u16;
                let mut offset = 0i64;
                for kv in after.split(',') {
                    let (k, v) = kv.split_once('=').unwrap_or(("", ""));
                    match k {
                        "ip" => ip = v.to_string(),
                        "port" => port = v.parse().unwrap_or(0),
                        "offset" => offset = v.parse().unwrap_or(0),
                        _ => {}
                    }
                }
                if !ip.is_empty() && port > 0 {
                    let addr_str = format!("{}:{}", ip, port);
                    if let Ok(addr) = addr_str.parse::<SocketAddr>() {
                        upsert_replica(rt, addr, offset);
                    }
                }
            }
        }
    }
}

fn upsert_replica(rt: &mut MasterRuntimeState, addr: SocketAddr, offset: i64) {
    if let Some(existing) = rt.replicas.iter_mut().find(|r| r.addr == addr) {
        existing.last_offset = offset;
        existing.last_ping_ok_ms = now_ms();
    } else {
        rt.replicas.push(ReplicaInfo {
            addr,
            run_id: None,
            last_offset: offset,
            last_ping_ok_ms: now_ms(),
            role_reported: "slave".to_string(),
        });
    }
}

async fn publish_hello() {
    let msg = {
        let st = state().read();
        let port = st.my_port;
        let runid = st.my_run_id.clone();
        let epoch = st.current_epoch;
        let names: Vec<String> = st.masters.keys().cloned().collect();
        // One announcement per monitored master, comma-separated as Redis does.
        names
            .into_iter()
            .map(|name| {
                let (mip, mport) = st
                    .masters
                    .get(&name)
                    .map(|(cfg, _)| (cfg.addr.ip().to_string(), cfg.addr.port()))
                    .unwrap_or_else(|| ("0.0.0.0".to_string(), 0));
                format!("127.0.0.1,{},{},{},{},{},{}", port, runid, epoch, name, mip, mport)
            })
            .collect::<Vec<_>>()
    };
    let pubsub = crate::pubsub::PubSubManager::global();
    for line in msg {
        let _ = pubsub.publish(b"__sentinel__:hello", line.as_bytes());
    }
}

// ============================================================================
// Tiny RESP client — just enough to PING/INFO/SLAVEOF a target server.
// ============================================================================

enum RespBulk {
    String(String),
    Other,
}

async fn raw_resp_call(
    addr: SocketAddr,
    args: &[&[u8]],
    timeout_ms: u64,
) -> std::io::Result<RespBulk> {
    let stream = tokio::time::timeout(
        Duration::from_millis(timeout_ms),
        TcpStream::connect(addr),
    )
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timeout"))??;
    let _ = stream.set_nodelay(true);

    let (mut read, mut write) = stream.into_split();

    let mut req = Vec::with_capacity(64);
    req.extend_from_slice(b"*");
    req.extend_from_slice(args.len().to_string().as_bytes());
    req.extend_from_slice(b"\r\n");
    for a in args {
        req.extend_from_slice(b"$");
        req.extend_from_slice(a.len().to_string().as_bytes());
        req.extend_from_slice(b"\r\n");
        req.extend_from_slice(a);
        req.extend_from_slice(b"\r\n");
    }
    tokio::time::timeout(Duration::from_millis(timeout_ms), write.write_all(&req))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "write timeout"))??;

    // Read a single response frame. Adequate for PING/INFO/SLAVEOF.
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 1024];
    loop {
        let n = tokio::time::timeout(Duration::from_millis(timeout_ms), read.read(&mut tmp))
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "read timeout"))??;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if frame_complete(&buf) {
            break;
        }
        if buf.len() > 1 << 20 {
            break; // 1 MB cap
        }
    }
    Ok(decode_top_level(&buf))
}

fn frame_complete(buf: &[u8]) -> bool {
    if buf.is_empty() {
        return false;
    }
    match buf[0] {
        b'+' | b'-' | b':' => buf.windows(2).any(|w| w == b"\r\n"),
        b'$' => {
            // $<len>\r\n<payload>\r\n
            if let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
                if let Ok(s) = std::str::from_utf8(&buf[1..pos]) {
                    if let Ok(len) = s.parse::<i64>() {
                        if len < 0 {
                            return true;
                        }
                        return buf.len() >= pos + 2 + len as usize + 2;
                    }
                }
            }
            false
        }
        b'*' => buf.windows(2).filter(|w| w == b"\r\n").count() >= 2, // good enough for short frames
        _ => false,
    }
}

fn decode_top_level(buf: &[u8]) -> RespBulk {
    if buf.is_empty() {
        return RespBulk::Other;
    }
    match buf[0] {
        b'+' | b'-' | b':' => {
            if let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
                if let Ok(s) = std::str::from_utf8(&buf[1..pos]) {
                    return RespBulk::String(s.to_string());
                }
            }
            RespBulk::Other
        }
        b'$' => {
            if let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
                if let Ok(s) = std::str::from_utf8(&buf[1..pos]) {
                    if let Ok(len) = s.parse::<i64>() {
                        if len < 0 {
                            return RespBulk::Other;
                        }
                        let start = pos + 2;
                        let end = start + len as usize;
                        if end <= buf.len() {
                            if let Ok(s) = std::str::from_utf8(&buf[start..end]) {
                                return RespBulk::String(s.to_string());
                            }
                        }
                    }
                }
            }
            RespBulk::Other
        }
        _ => RespBulk::Other,
    }
}
