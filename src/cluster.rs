//! Clustering module for FenicDB
//! Supports multi-node clustering with hash slots

use std::net::SocketAddr;
use std::collections::HashMap;

/// Number of hash slots (Redis uses 16384)
pub const HASH_SLOTS: u16 = 16384;

/// Check if cluster mode is enabled
pub fn is_cluster_enabled() -> bool {
    std::env::var("FENICDB_CLUSTER").map(|v| v == "1" || v.to_lowercase() == "true").unwrap_or(false)
}

/// Get cluster node ID (or generate one)
pub fn get_node_id() -> String {
    std::env::var("FENICDB_NODE_ID").unwrap_or_else(|_| {
        use std::time::{SystemTime, UNIX_EPOCH};
        let ts = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        format!("{:040x}", ts)
    })
}

/// Get cluster announce IP
pub fn get_announce_ip() -> Option<String> {
    std::env::var("FENICDB_CLUSTER_ANNOUNCE_IP").ok()
}

/// Get cluster announce port
pub fn get_announce_port() -> u16 {
    std::env::var("FENICDB_CLUSTER_ANNOUNCE_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(6379)
}

/// Get cluster region (e.g., "UK", "US", "EU", "ASIA")
pub fn get_cluster_region() -> String {
    std::env::var("FENICDB_CLUSTER_REGION")
        .unwrap_or_else(|_| "default".to_string())
}

/// Get cluster label (custom name for this cluster)
pub fn get_cluster_label() -> String {
    std::env::var("FENICDB_CLUSTER_LABEL")
        .unwrap_or_else(|_| get_cluster_region())
}

/// Get cluster datacenter
pub fn get_datacenter() -> String {
    std::env::var("FENICDB_DATACENTER")
        .unwrap_or_else(|_| "dc1".to_string())
}

/// Calculate hash slot for a key (CRC16 mod 16384)
#[inline]
pub fn hash_slot(key: &[u8]) -> u16 {
    // Check for hash tags {tag}
    if let Some(start) = key.iter().position(|&b| b == b'{') {
        if let Some(end) = key[start+1..].iter().position(|&b| b == b'}') {
            if end > 0 {
                return crc16(&key[start+1..start+1+end]) % HASH_SLOTS;
            }
        }
    }
    crc16(key) % HASH_SLOTS
}

/// CRC16 implementation (Redis variant)
fn crc16(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &byte in data {
        crc = ((crc << 8) ^ CRC16_TABLE[((crc >> 8) as u8 ^ byte) as usize]) & 0xFFFF;
    }
    crc
}

/// CRC16 lookup table (CCITT polynomial)
static CRC16_TABLE: [u16; 256] = [
    0x0000, 0x1021, 0x2042, 0x3063, 0x4084, 0x50a5, 0x60c6, 0x70e7,
    0x8108, 0x9129, 0xa14a, 0xb16b, 0xc18c, 0xd1ad, 0xe1ce, 0xf1ef,
    0x1231, 0x0210, 0x3273, 0x2252, 0x52b5, 0x4294, 0x72f7, 0x62d6,
    0x9339, 0x8318, 0xb37b, 0xa35a, 0xd3bd, 0xc39c, 0xf3ff, 0xe3de,
    0x2462, 0x3443, 0x0420, 0x1401, 0x64e6, 0x74c7, 0x44a4, 0x5485,
    0xa56a, 0xb54b, 0x8528, 0x9509, 0xe5ee, 0xf5cf, 0xc5ac, 0xd58d,
    0x3653, 0x2672, 0x1611, 0x0630, 0x76d7, 0x66f6, 0x5695, 0x46b4,
    0xb75b, 0xa77a, 0x9719, 0x8738, 0xf7df, 0xe7fe, 0xd79d, 0xc7bc,
    0x48c4, 0x58e5, 0x6886, 0x78a7, 0x0840, 0x1861, 0x2802, 0x3823,
    0xc9cc, 0xd9ed, 0xe98e, 0xf9af, 0x8948, 0x9969, 0xa90a, 0xb92b,
    0x5af5, 0x4ad4, 0x7ab7, 0x6a96, 0x1a71, 0x0a50, 0x3a33, 0x2a12,
    0xdbfd, 0xcbdc, 0xfbbf, 0xeb9e, 0x9b79, 0x8b58, 0xbb3b, 0xab1a,
    0x6ca6, 0x7c87, 0x4ce4, 0x5cc5, 0x2c22, 0x3c03, 0x0c60, 0x1c41,
    0xedae, 0xfd8f, 0xcdec, 0xddcd, 0xad2a, 0xbd0b, 0x8d68, 0x9d49,
    0x7e97, 0x6eb6, 0x5ed5, 0x4ef4, 0x3e13, 0x2e32, 0x1e51, 0x0e70,
    0xff9f, 0xefbe, 0xdfdd, 0xcffc, 0xbf1b, 0xaf3a, 0x9f59, 0x8f78,
    0x9188, 0x81a9, 0xb1ca, 0xa1eb, 0xd10c, 0xc12d, 0xf14e, 0xe16f,
    0x1080, 0x00a1, 0x30c2, 0x20e3, 0x5004, 0x4025, 0x7046, 0x6067,
    0x83b9, 0x9398, 0xa3fb, 0xb3da, 0xc33d, 0xd31c, 0xe37f, 0xf35e,
    0x02b1, 0x1290, 0x22f3, 0x32d2, 0x4235, 0x5214, 0x6277, 0x7256,
    0xb5ea, 0xa5cb, 0x95a8, 0x8589, 0xf56e, 0xe54f, 0xd52c, 0xc50d,
    0x34e2, 0x24c3, 0x14a0, 0x0481, 0x7466, 0x6447, 0x5424, 0x4405,
    0xa7db, 0xb7fa, 0x8799, 0x97b8, 0xe75f, 0xf77e, 0xc71d, 0xd73c,
    0x26d3, 0x36f2, 0x0691, 0x16b0, 0x6657, 0x7676, 0x4615, 0x5634,
    0xd94c, 0xc96d, 0xf90e, 0xe92f, 0x99c8, 0x89e9, 0xb98a, 0xa9ab,
    0x5844, 0x4865, 0x7806, 0x6827, 0x18c0, 0x08e1, 0x3882, 0x28a3,
    0xcb7d, 0xdb5c, 0xeb3f, 0xfb1e, 0x8bf9, 0x9bd8, 0xabbb, 0xbb9a,
    0x4a75, 0x5a54, 0x6a37, 0x7a16, 0x0af1, 0x1ad0, 0x2ab3, 0x3a92,
    0xfd2e, 0xed0f, 0xdd6c, 0xcd4d, 0xbdaa, 0xad8b, 0x9de8, 0x8dc9,
    0x7c26, 0x6c07, 0x5c64, 0x4c45, 0x3ca2, 0x2c83, 0x1ce0, 0x0cc1,
    0xef1f, 0xff3e, 0xcf5d, 0xdf7c, 0xaf9b, 0xbfba, 0x8fd9, 0x9ff8,
    0x6e17, 0x7e36, 0x4e55, 0x5e74, 0x2e93, 0x3eb2, 0x0ed1, 0x1ef0,
];

/// Cluster node state
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum NodeState {
    /// Node is online and healthy
    Online,
    /// Node is failing (not responding)
    Failing,
    /// Node has failed
    Failed,
    /// Node is in handshake
    Handshake,
}

/// Cluster node info
#[derive(Debug, Clone)]
pub struct ClusterNode {
    pub id: String,
    pub addr: SocketAddr,
    pub state: NodeState,
    pub is_master: bool,
    pub master_id: Option<String>,  // If slave, ID of master
    pub slots: Vec<(u16, u16)>,     // Slot ranges this node serves
    pub last_ping: std::time::Instant,
}

impl ClusterNode {
    pub fn new(id: String, addr: SocketAddr) -> Self {
        Self {
            id,
            addr,
            state: NodeState::Handshake,
            is_master: true,
            master_id: None,
            slots: Vec::new(),
            last_ping: std::time::Instant::now(),
        }
    }
    
    /// Check if this node serves a given slot
    pub fn serves_slot(&self, slot: u16) -> bool {
        self.slots.iter().any(|&(start, end)| slot >= start && slot <= end)
    }
}

/// Cluster state
pub struct ClusterState {
    /// This node's ID
    pub node_id: String,
    /// Known nodes
    pub nodes: HashMap<String, ClusterNode>,
    /// Slot to node ID mapping
    pub slot_map: [Option<String>; HASH_SLOTS as usize],
    /// Is cluster currently OK?
    pub cluster_ok: bool,
    /// Current configuration epoch (bumps on every successful failover / config change).
    pub current_epoch: u64,
    /// Per-target node, set of reporter ids that have flagged it as PFAIL.
    /// `pfail_reports[node_X]` contains the node ids that think X is PFAIL.
    pub pfail_reports: HashMap<String, std::collections::HashSet<String>>,
    /// `votes_cast[epoch]` = set of (voter_id, candidate_id). We track this so we never
    /// double-vote in the same epoch and so we can count incoming AUTH_ACK frames.
    pub votes_cast: HashMap<u64, std::collections::HashSet<(String, String)>>,
}

impl ClusterState {
    pub fn new() -> Self {
        Self {
            node_id: get_node_id(),
            nodes: HashMap::new(),
            slot_map: std::array::from_fn(|_| None),
            cluster_ok: false,
            current_epoch: 0,
            pfail_reports: HashMap::new(),
            votes_cast: HashMap::new(),
        }
    }
    
    /// Add or update a node
    pub fn add_node(&mut self, node: ClusterNode) {
        // Update slot map
        for &(start, end) in &node.slots {
            for slot in start..=end {
                self.slot_map[slot as usize] = Some(node.id.clone());
            }
        }
        self.nodes.insert(node.id.clone(), node);
        self.update_cluster_state();
    }
    
    /// Get node for a slot
    pub fn get_node_for_slot(&self, slot: u16) -> Option<&ClusterNode> {
        self.slot_map[slot as usize].as_ref().and_then(|id| self.nodes.get(id))
    }
    
    /// Get node for a key
    pub fn get_node_for_key(&self, key: &[u8]) -> Option<&ClusterNode> {
        let slot = hash_slot(key);
        self.get_node_for_slot(slot)
    }
    
    /// Check if this node serves a key
    pub fn serves_key(&self, key: &[u8]) -> bool {
        let slot = hash_slot(key);
        self.slot_map[slot as usize].as_ref().map(|id| id == &self.node_id).unwrap_or(false)
    }
    
    /// Get redirect info for a key (for MOVED response)
    pub fn get_redirect(&self, key: &[u8]) -> Option<(u16, SocketAddr)> {
        let slot = hash_slot(key);
        self.get_node_for_slot(slot).map(|node| (slot, node.addr))
    }
    
    /// Update overall cluster state
    fn update_cluster_state(&mut self) {
        // Cluster is OK if all slots are covered
        self.cluster_ok = self.slot_map.iter().all(|s| s.is_some());
    }
    
    /// Get cluster info for INFO command
    pub fn get_info(&self) -> String {
        format!(
            "# Cluster\r\ncluster_enabled:{}\r\ncluster_state:{}\r\ncluster_slots_assigned:{}\r\ncluster_known_nodes:{}\r\n",
            if is_cluster_enabled() { 1 } else { 0 },
            if self.cluster_ok { "ok" } else { "fail" },
            self.slot_map.iter().filter(|s| s.is_some()).count(),
            self.nodes.len()
        )
    }
    
    /// Get CLUSTER SLOTS response
    pub fn get_slots_response(&self) -> Vec<(u16, u16, Vec<(String, u16, String)>)> {
        let mut result = Vec::new();
        
        for node in self.nodes.values() {
            for &(start, end) in &node.slots {
                let node_info = vec![(
                    node.addr.ip().to_string(),
                    node.addr.port(),
                    node.id.clone()
                )];
                result.push((start, end, node_info));
            }
        }
        
        result
    }
}

impl Default for ClusterState {
    fn default() -> Self {
        Self::new()
    }
}

/// Global cluster state singleton. Empty by default — caller must ADDSLOTS to populate.
pub fn cluster_state() -> &'static parking_lot::RwLock<ClusterState> {
    use std::sync::OnceLock;
    static STATE: OnceLock<parking_lot::RwLock<ClusterState>> = OnceLock::new();
    STATE.get_or_init(|| {
        let mut s = ClusterState::new();
        // Self-register this node so that ADDSLOTS can attach slots to it.
        let port = get_announce_port();
        let ip = get_announce_ip().unwrap_or_else(|| "127.0.0.1".to_string());
        let addr: SocketAddr = format!("{}:{}", ip, port).parse().unwrap_or_else(|_| {
            "127.0.0.1:6379".parse().unwrap()
        });
        let node = ClusterNode::new(s.node_id.clone(), addr);
        s.nodes.insert(s.node_id.clone(), node);
        parking_lot::RwLock::new(s)
    })
}

/// Claim a range of slots for this local node. Used by `CLUSTER ADDSLOTS`.
pub fn add_local_slots(slots: &[u16]) -> Result<(), &'static str> {
    let mut s = cluster_state().write();
    let local_id = s.node_id.clone();
    for &slot in slots {
        if slot >= HASH_SLOTS { return Err("ERR slot out of range"); }
        s.slot_map[slot as usize] = Some(local_id.clone());
    }
    // Also record on the node's slot ranges (best-effort, range-compressed later).
    if let Some(node) = s.nodes.get_mut(&local_id) {
        // We compact later via update_cluster_state; for now, append singletons.
        for &slot in slots {
            node.slots.push((slot, slot));
        }
    }
    s.cluster_ok = s.slot_map.iter().all(|x| x.is_some());
    Ok(())
}

/// Release a range of slots from this node. Used by `CLUSTER DELSLOTS`.
pub fn del_local_slots(slots: &[u16]) -> Result<(), &'static str> {
    let mut s = cluster_state().write();
    for &slot in slots {
        if slot >= HASH_SLOTS { return Err("ERR slot out of range"); }
        s.slot_map[slot as usize] = None;
    }
    s.cluster_ok = s.slot_map.iter().all(|x| x.is_some());
    Ok(())
}

/// Slot migration state for `CLUSTER SETSLOT <slot> MIGRATING|IMPORTING|STABLE [node_id]`.
/// Tracked in a separate registry so we don't have to touch the slot_map / ClusterNode layout.
#[derive(Debug, Clone, PartialEq)]
pub enum SlotMigrationState {
    /// Slot is migrating OUT to the given node id.
    Migrating(String),
    /// Slot is being imported FROM the given node id.
    Importing(String),
}

/// Per-slot migration state. Lives in a singleton so we don't have to refactor ClusterState.
fn slot_migrations() -> &'static parking_lot::RwLock<HashMap<u16, SlotMigrationState>> {
    use std::sync::OnceLock;
    static M: OnceLock<parking_lot::RwLock<HashMap<u16, SlotMigrationState>>> = OnceLock::new();
    M.get_or_init(|| parking_lot::RwLock::new(HashMap::new()))
}

/// Read-only view of a slot's current migration state (None = stable).
pub fn get_slot_migration(slot: u16) -> Option<SlotMigrationState> {
    if slot >= HASH_SLOTS { return None; }
    slot_migrations().read().get(&slot).cloned()
}

/// `CLUSTER SETSLOT <slot> NODE <node_id>` — reassign ownership.
pub fn set_slot_owner(slot: u16, node_id: &str) -> Result<(), &'static str> {
    if slot >= HASH_SLOTS { return Err("ERR slot out of range"); }
    let mut s = cluster_state().write();
    s.slot_map[slot as usize] = Some(node_id.to_string());
    // Mark cluster_ok if all slots are now covered.
    s.cluster_ok = s.slot_map.iter().all(|x| x.is_some());
    // A reassignment ends any in-flight migration for this slot.
    drop(s);
    slot_migrations().write().remove(&slot);
    Ok(())
}

/// `CLUSTER SETSLOT <slot> MIGRATING|IMPORTING <node_id>` / `... STABLE`.
pub fn set_slot_migration(slot: u16, state: Option<SlotMigrationState>) -> Result<(), &'static str> {
    if slot >= HASH_SLOTS { return Err("ERR slot out of range"); }
    let mut m = slot_migrations().write();
    match state {
        Some(s) => { m.insert(slot, s); }
        None    => { m.remove(&slot); }
    }
    Ok(())
}

/// `CLUSTER REPLICATE <node_id>` — local node becomes a replica of <node_id>.
pub fn set_local_replica_of(master_id: &str) -> Result<(), &'static str> {
    if master_id.is_empty() { return Err("ERR invalid node id"); }
    let mut s = cluster_state().write();
    let local_id = s.node_id.clone();
    if master_id == local_id { return Err("ERR cannot replicate from self"); }
    if let Some(local) = s.nodes.get_mut(&local_id) {
        local.is_master = false;
        local.master_id = Some(master_id.to_string());
    } else {
        return Err("ERR local node not registered in cluster state");
    }
    Ok(())
}

/// `CLUSTER RESET [HARD|SOFT]` — clear cluster state at this node.
/// HARD: also clears known peers (keeping only self) and resets epoch to 0.
/// SOFT: just clears local slot ownership and migration state.
pub fn cluster_reset(hard: bool) -> Result<(), &'static str> {
    {
        let mut s = cluster_state().write();
        let local_id = s.node_id.clone();
        s.slot_map = std::array::from_fn(|_| None);
        if hard {
            s.nodes.retain(|id, _| id == &local_id);
            s.current_epoch = 0;
            s.pfail_reports.clear();
            s.votes_cast.clear();
            if let Some(local) = s.nodes.get_mut(&local_id) {
                local.is_master = true;
                local.master_id = None;
                local.slots.clear();
            }
        } else if let Some(local) = s.nodes.get_mut(&local_id) {
            local.slots.clear();
        }
        s.cluster_ok = false;
    }
    slot_migrations().write().clear();
    Ok(())
}

/// Public entry point for `CLUSTER FAILOVER` — kicks off the existing election state machine.
pub async fn trigger_failover() {
    initiate_failover().await;
}

/// If cluster mode is enabled AND this node does NOT serve the slot for `key`, return
/// a (slot, owning_node_addr) tuple suitable for emitting a `-MOVED <slot> <ip:port>` redirect.
/// Returns None when the local node serves the key, or when cluster mode is disabled.
pub fn check_redirect(key: &[u8]) -> Option<(u16, SocketAddr)> {
    if !is_cluster_enabled() { return None; }
    let s = cluster_state().read();
    if s.serves_key(key) { return None; }
    s.get_redirect(key)
}

// =============== Cluster bus: minimal PING/PONG/MEET gossip protocol ===============
//
// Frame format (all multi-byte values big-endian):
//   [4 bytes magic = b"FENC"] [1 byte type] [4 bytes payload_len] [payload...]
//
// Types:
//   0x01 PING   payload: 40-char hex node_id of sender
//   0x02 PONG   payload: 40-char hex node_id of sender
//   0x03 MEET   payload: 40-char hex node_id of sender + "@" + sender's "ip:port"
//   0x04 BYE    payload: 40-char hex node_id of sender
//
// NOT IMPLEMENTED: epoch-based config propagation, slot migration via gossip, failover
// election, FAIL/PFAIL state machine. This protocol carries enough to: introduce nodes
// via MEET, prove liveness via PING/PONG, and propagate basic membership.

const BUS_MAGIC: &[u8] = b"FENC";
const BUS_TYPE_PING: u8 = 0x01;
const BUS_TYPE_PONG: u8 = 0x02;
const BUS_TYPE_MEET: u8 = 0x03;
const BUS_TYPE_BYE: u8 = 0x04;
/// FAILREPORT: sender claims target is unreachable. Payload = `<reporter_id>@<target_id>`.
const BUS_TYPE_FAILREPORT: u8 = 0x05;
/// FAILOVER_AUTH_REQ: a replica is asking masters to vote for it. Payload = `<candidate>@<epoch>`.
const BUS_TYPE_AUTH_REQ: u8 = 0x06;
/// FAILOVER_AUTH_ACK: a master grants its vote. Payload = `<voter>@<epoch>@<candidate>`.
const BUS_TYPE_AUTH_ACK: u8 = 0x07;

/// Node is considered PFAIL after we go this long without hearing from it.
const NODE_TIMEOUT_MS: u128 = 15_000;
/// Node escalates from PFAIL to FAIL after this much additional time (Redis default 30s total).
const FAIL_ESCALATION_MS: u128 = 30_000;

/// Cluster bus port = data port + 10000 (Redis convention).
pub fn bus_port() -> u16 {
    get_announce_port().saturating_add(10000)
}

fn encode_frame(typ: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(9 + payload.len());
    out.extend_from_slice(BUS_MAGIC);
    out.push(typ);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

async fn read_frame<R: tokio::io::AsyncReadExt + Unpin>(reader: &mut R) -> Option<(u8, Vec<u8>)> {
    let mut header = [0u8; 9];
    reader.read_exact(&mut header).await.ok()?;
    if &header[0..4] != BUS_MAGIC { return None; }
    let typ = header[4];
    let len = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) as usize;
    if len > 65536 { return None; }
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await.ok()?;
    Some((typ, payload))
}

/// Bind the cluster bus listener and accept incoming gossip connections.
/// Runs forever; call from a tokio::spawn.
pub async fn run_cluster_bus(bind_addr: SocketAddr) {
    use tokio::net::TcpListener;
    let listener = match TcpListener::bind(bind_addr).await {
        Ok(l) => l,
        Err(e) => {
            log::warn!("Cluster bus failed to bind {}: {}", bind_addr, e);
            return;
        }
    };
    log::info!("Cluster bus listening on {}", bind_addr);

    // Spawn the periodic gossip task once.
    tokio::spawn(periodic_gossip());

    loop {
        match listener.accept().await {
            Ok((stream, _peer)) => {
                tokio::spawn(handle_bus_connection(stream));
            }
            Err(e) => {
                log::warn!("Cluster bus accept error: {}", e);
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
}

async fn handle_bus_connection(mut stream: tokio::net::TcpStream) {
    use tokio::io::AsyncWriteExt;
    let (rx, mut tx) = stream.split();
    let mut rx = tokio::io::BufReader::new(rx);
    while let Some((typ, payload)) = read_frame(&mut rx).await {
        match typ {
            BUS_TYPE_PING => {
                let sender_id = String::from_utf8_lossy(&payload).to_string();
                touch_node(&sender_id);
                let local_id = cluster_state().read().node_id.clone();
                let reply = encode_frame(BUS_TYPE_PONG, local_id.as_bytes());
                if tx.write_all(&reply).await.is_err() { break; }
            }
            BUS_TYPE_PONG => {
                let sender_id = String::from_utf8_lossy(&payload).to_string();
                touch_node(&sender_id);
            }
            BUS_TYPE_MEET => {
                // payload = "<node_id>@<ip:port>"
                let s = String::from_utf8_lossy(&payload).to_string();
                if let Some((node_id, addr_str)) = s.split_once('@') {
                    if let Ok(addr) = addr_str.parse::<SocketAddr>() {
                        let node = ClusterNode::new(node_id.to_string(), addr);
                        cluster_state().write().nodes.insert(node_id.to_string(), node);
                        log::info!("Cluster: MEET added node {} at {}", node_id, addr);
                    }
                }
                let local_id = cluster_state().read().node_id.clone();
                let reply = encode_frame(BUS_TYPE_PONG, local_id.as_bytes());
                if tx.write_all(&reply).await.is_err() { break; }
            }
            BUS_TYPE_BYE => {
                let sender_id = String::from_utf8_lossy(&payload).to_string();
                cluster_state().write().nodes.remove(&sender_id);
                break;
            }
            BUS_TYPE_FAILREPORT => {
                // payload = "<reporter_id>@<target_id>"
                let s = String::from_utf8_lossy(&payload).to_string();
                if let Some((reporter, target)) = s.split_once('@') {
                    let mut st = cluster_state().write();
                    st.pfail_reports.entry(target.to_string()).or_default().insert(reporter.to_string());
                    log::debug!("Cluster: received FAILREPORT for {} from {}", target, reporter);
                }
            }
            BUS_TYPE_AUTH_REQ => {
                // payload = "<candidate>@<epoch>"
                let s = String::from_utf8_lossy(&payload).to_string();
                if let Some((candidate, epoch_str)) = s.split_once('@') {
                    if let Ok(epoch) = epoch_str.parse::<u64>() {
                        let grant = {
                            let mut st = cluster_state().write();
                            let already_voted = st.votes_cast.get(&epoch)
                                .map(|set| set.iter().any(|(voter, _)| voter == &st.node_id))
                                .unwrap_or(false);
                            // Only masters can vote; this node must not have voted yet at this epoch.
                            let is_master = st.nodes.get(&st.node_id).map(|n| n.is_master).unwrap_or(true);
                            if is_master && !already_voted {
                                let voter = st.node_id.clone();
                                st.votes_cast.entry(epoch).or_default().insert((voter, candidate.to_string()));
                                if epoch > st.current_epoch { st.current_epoch = epoch; }
                                true
                            } else {
                                false
                            }
                        };
                        if grant {
                            let voter_id = cluster_state().read().node_id.clone();
                            let ack_payload = format!("{}@{}@{}", voter_id, epoch, candidate).into_bytes();
                            let frame = encode_frame(BUS_TYPE_AUTH_ACK, &ack_payload);
                            if tx.write_all(&frame).await.is_err() { break; }
                            log::info!("Cluster: granted vote to {} at epoch {}", candidate, epoch);
                        }
                    }
                }
            }
            BUS_TYPE_AUTH_ACK => {
                // payload = "<voter>@<epoch>@<candidate>"
                // We don't actively process ACKs here — the candidate's initiate_failover()
                // function reads them inline from the response stream. This branch exists
                // so unexpected ACK frames don't tear down the connection.
                log::debug!("Cluster: received unsolicited AUTH_ACK; ignoring");
            }
            _ => break,
        }
    }
}

/// Update `last_seen` for a node we just heard from.
fn touch_node(node_id: &str) {
    let mut s = cluster_state().write();
    if let Some(node) = s.nodes.get_mut(node_id) {
        node.last_ping = std::time::Instant::now();
    }
}

/// Periodic gossip: every 5s, send PING to one random known node + check for failures.
async fn periodic_gossip() {
    use rand::seq::SliceRandom;
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
    interval.tick().await; // skip first immediate tick
    loop {
        interval.tick().await;
        // Step 1: detect node failures based on last_ping age.
        check_failures().await;

        // Step 2: pick a random peer and ping them.
        let (local_id, candidates): (String, Vec<(String, SocketAddr)>) = {
            let s = cluster_state().read();
            let local_id = s.node_id.clone();
            let candidates = s.nodes.iter()
                .filter(|(id, _)| *id != &local_id)
                .map(|(id, n)| (id.clone(), n.addr))
                .collect();
            (local_id, candidates)
        };
        if candidates.is_empty() { continue; }
        let pick = candidates.choose(&mut rand::thread_rng()).cloned();
        if let Some((peer_id, peer_addr)) = pick {
            let bus_addr = SocketAddr::new(peer_addr.ip(), peer_addr.port().saturating_add(10000));
            if let Ok(mut stream) = tokio::net::TcpStream::connect(bus_addr).await {
                use tokio::io::AsyncWriteExt;
                let ping = encode_frame(BUS_TYPE_PING, local_id.as_bytes());
                if stream.write_all(&ping).await.is_ok() {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(2),
                        async {
                            let mut buf = vec![0u8; 9];
                            let _ = tokio::io::AsyncReadExt::read_exact(&mut stream, &mut buf).await;
                        }
                    ).await;
                    touch_node(&peer_id);
                }
            }
        }
    }
}

/// Step through every known node and update its failure state based on last_ping age.
/// - Online → Failing (PFAIL) after NODE_TIMEOUT_MS of silence.
/// - Failing → Failed (FAIL) once the timeout exceeds FAIL_ESCALATION_MS OR a majority of
///   our known masters has FAILREPORT'd it as PFAIL.
/// When we transition a node to FAIL, we broadcast FAILREPORT to all peers.
/// If a transitioned-to-FAIL node was our master, we initiate failover.
async fn check_failures() {
    let now = std::time::Instant::now();
    let mut newly_pfail: Vec<String> = Vec::new();
    let mut newly_fail: Vec<String> = Vec::new();
    let (local_id, our_master_id) = {
        let s = cluster_state().read();
        let local_id = s.node_id.clone();
        let our_master_id = s.nodes.get(&local_id).and_then(|n| n.master_id.clone());
        (local_id, our_master_id)
    };

    {
        let mut s = cluster_state().write();
        let total_masters = s.nodes.values().filter(|n| n.is_master).count();
        let quorum = (total_masters / 2) + 1; // simple majority of masters

        let node_ids: Vec<String> = s.nodes.keys().cloned().collect();
        for nid in node_ids {
            if nid == local_id { continue; }
            let (age_ms, state, is_master) = {
                let n = match s.nodes.get(&nid) { Some(n) => n, None => continue };
                (now.duration_since(n.last_ping).as_millis(), n.state, n.is_master)
            };

            match state {
                NodeState::Online | NodeState::Handshake => {
                    if age_ms >= NODE_TIMEOUT_MS {
                        if let Some(n) = s.nodes.get_mut(&nid) { n.state = NodeState::Failing; }
                        newly_pfail.push(nid.clone());
                    }
                }
                NodeState::Failing => {
                    // Escalate: time-based OR quorum-based.
                    let report_count = s.pfail_reports.get(&nid).map(|set| set.len()).unwrap_or(0);
                    if is_master && (age_ms >= FAIL_ESCALATION_MS || report_count >= quorum) {
                        if let Some(n) = s.nodes.get_mut(&nid) { n.state = NodeState::Failed; }
                        newly_fail.push(nid.clone());
                    }
                }
                NodeState::Failed => { /* terminal */ }
            }
        }
    }

    // Broadcast PFAIL observations and FAIL escalations.
    for nid in &newly_pfail {
        broadcast_failreport(&local_id, nid).await;
    }
    for nid in &newly_fail {
        log::warn!("Cluster: node {} marked FAIL", nid);
        broadcast_failreport(&local_id, nid).await;
        // If we were a replica of this master, initiate failover.
        if our_master_id.as_deref() == Some(nid) {
            tokio::spawn(initiate_failover());
        }
    }
}

/// Send a FAILREPORT for `target` to every known peer.
async fn broadcast_failreport(local_id: &str, target_id: &str) {
    let peers: Vec<SocketAddr> = {
        let s = cluster_state().read();
        s.nodes.iter()
            .filter(|(id, _)| id.as_str() != local_id)
            .map(|(_, n)| n.addr).collect()
    };
    let payload = format!("{}@{}", local_id, target_id).into_bytes();
    for addr in peers {
        let bus_addr = SocketAddr::new(addr.ip(), addr.port().saturating_add(10000));
        let frame = encode_frame(BUS_TYPE_FAILREPORT, &payload);
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            async {
                if let Ok(mut s) = tokio::net::TcpStream::connect(bus_addr).await {
                    use tokio::io::AsyncWriteExt;
                    let _ = s.write_all(&frame).await;
                }
            }
        ).await;
    }
}

/// Bumps the configuration epoch, broadcasts a FAILOVER_AUTH_REQ to all masters,
/// and on receiving majority votes promotes the local node by claiming the failed
/// master's slots. Minimal implementation — does NOT handle vote timeouts, election
/// epoch race conditions, or any of the corner cases Redis covers in cluster.c.
async fn initiate_failover() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (local_id, peers, master_id, epoch): (String, Vec<SocketAddr>, Option<String>, u64) = {
        let mut s = cluster_state().write();
        s.current_epoch += 1;
        let epoch = s.current_epoch;
        let local = s.node_id.clone();
        let master_id = s.nodes.get(&local).and_then(|n| n.master_id.clone());
        let peers: Vec<SocketAddr> = s.nodes.values()
            .filter(|n| n.is_master && n.id != local)
            .map(|n| SocketAddr::new(n.addr.ip(), n.addr.port().saturating_add(10000)))
            .collect();
        (local, peers, master_id, epoch)
    };
    log::info!("Cluster: initiating failover for master {:?} at epoch {}", master_id, epoch);

    let payload = format!("{}@{}", local_id, epoch).into_bytes();
    let mut votes_received = 1usize; // self-vote
    let needed = (peers.len() / 2) + 1;

    for addr in peers {
        let frame = encode_frame(BUS_TYPE_AUTH_REQ, &payload);
        let attempt = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            async {
                let mut s = tokio::net::TcpStream::connect(addr).await.ok()?;
                s.write_all(&frame).await.ok()?;
                // Wait for ACK frame: header + payload
                let mut header = [0u8; 9];
                s.read_exact(&mut header).await.ok()?;
                if &header[0..4] != BUS_MAGIC || header[4] != BUS_TYPE_AUTH_ACK { return None; }
                let len = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) as usize;
                if len > 4096 { return None; }
                let mut payload = vec![0u8; len];
                s.read_exact(&mut payload).await.ok()?;
                Some(payload)
            }
        ).await;
        if let Ok(Some(_payload)) = attempt {
            votes_received += 1;
        }
    }

    log::info!("Cluster: failover election got {} of {} needed votes", votes_received, needed);
    if votes_received >= needed {
        // Promote self: take over slots that the failed master owned.
        if let Some(failed_master) = master_id {
            let mut s = cluster_state().write();
            let local = s.node_id.clone();
            // Reassign each slot that pointed at the failed master.
            for slot_idx in 0..(HASH_SLOTS as usize) {
                if s.slot_map[slot_idx].as_deref() == Some(failed_master.as_str()) {
                    s.slot_map[slot_idx] = Some(local.clone());
                }
            }
            if let Some(n) = s.nodes.get_mut(&local) {
                n.is_master = true;
                n.master_id = None;
            }
            log::info!("Cluster: promoted to master at epoch {}", epoch);
        }
    } else {
        log::warn!("Cluster: failover election lost — only got {} votes", votes_received);
    }
}

/// Initiate CLUSTER MEET to a target node's bus port. Sends a MEET frame containing
/// our node_id + announce addr, then waits briefly for an ACK. Adds the peer to our
/// known nodes regardless of ACK so the periodic gossip can keep trying.
pub async fn meet(ip: &str, data_port: u16) {
    let bus_addr_str = format!("{}:{}", ip, data_port.saturating_add(10000));
    let bus_addr: SocketAddr = match bus_addr_str.parse() {
        Ok(a) => a,
        Err(_) => {
            log::warn!("Cluster MEET: invalid address {}", bus_addr_str);
            return;
        }
    };
    // Add a placeholder node entry so MOVED redirection has something to point at.
    {
        let mut s = cluster_state().write();
        let placeholder_id = format!("placeholder_{}_{}", ip, data_port);
        let data_addr: SocketAddr = format!("{}:{}", ip, data_port).parse().unwrap_or(bus_addr);
        s.nodes.insert(
            placeholder_id.clone(),
            ClusterNode::new(placeholder_id, data_addr),
        );
    }
    // Send MEET frame.
    let (local_id, local_data_addr): (String, String) = {
        let s = cluster_state().read();
        let ip = get_announce_ip().unwrap_or_else(|| "127.0.0.1".to_string());
        let port = get_announce_port();
        (s.node_id.clone(), format!("{}:{}", ip, port))
    };
    let payload = format!("{}@{}", local_id, local_data_addr).into_bytes();
    if let Ok(mut stream) = tokio::net::TcpStream::connect(bus_addr).await {
        use tokio::io::AsyncWriteExt;
        let frame = encode_frame(BUS_TYPE_MEET, &payload);
        let _ = stream.write_all(&frame).await;
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            async {
                let mut buf = vec![0u8; 9];
                let _ = tokio::io::AsyncReadExt::read_exact(&mut stream, &mut buf).await;
            }
        ).await;
        log::info!("Cluster MEET: sent to {}", bus_addr);
    } else {
        log::warn!("Cluster MEET: could not connect to bus {}", bus_addr);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_hash_slot() {
        // Test basic hashing
        let slot1 = hash_slot(b"foo");
        let slot2 = hash_slot(b"bar");
        assert!(slot1 < HASH_SLOTS);
        assert!(slot2 < HASH_SLOTS);
        
        // Test hash tags
        let slot_tagged = hash_slot(b"{user}:1234");
        let slot_same_tag = hash_slot(b"{user}:5678");
        assert_eq!(slot_tagged, slot_same_tag);  // Same tag = same slot
    }
    
    #[test]
    fn test_cluster_state() {
        let mut state = ClusterState::new();
        
        let mut node = ClusterNode::new("node1".to_string(), "127.0.0.1:6379".parse().unwrap());
        node.slots = vec![(0, 8191)];  // First half of slots
        state.add_node(node);
        
        assert!(state.slot_map[0].is_some());
        assert!(state.slot_map[8191].is_some());
        assert!(state.slot_map[8192].is_none());
    }
}
