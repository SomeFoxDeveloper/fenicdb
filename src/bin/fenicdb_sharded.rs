//! Shared-Nothing Architecture Server (DragonflyDB-style)
//! 
//! Each CPU core has its own isolated storage shard.
//! Keys are hashed to route to the correct shard.
//! Zero lock contention = linear CPU scaling.

use std::sync::Arc;
use std::collections::HashMap;
use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use rustc_hash::FxHasher;
use std::hash::{Hash, Hasher};

// Use modules from main crate
use fenicdb::resp::{RespValue, Command, parse_resp};

/// Number of shards (one per CPU core for maximum performance)
fn get_num_shards() -> usize {
    std::env::var("FENICDB_SHARDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(num_cpus::get)
}

/// Fast hash function for key routing
#[inline(always)]
fn hash_to_shard(key: &[u8], num_shards: usize) -> usize {
    let mut hasher = FxHasher::default();
    key.hash(&mut hasher);
    (hasher.finish() as usize) % num_shards
}

/// Message to send to a shard
enum ShardCmd {
    Set { key: Vec<u8>, value: Vec<u8>, reply: tokio::sync::oneshot::Sender<RespValue> },
    Get { key: Vec<u8>, reply: tokio::sync::oneshot::Sender<RespValue> },
    Del { key: Vec<u8>, reply: tokio::sync::oneshot::Sender<RespValue> },
    Ping { reply: tokio::sync::oneshot::Sender<RespValue> },
    DbSize { reply: tokio::sync::oneshot::Sender<RespValue> },
}

/// Shard actor - owns its data exclusively (no locks!)
async fn shard_actor(mut rx: mpsc::Receiver<ShardCmd>, shard_id: usize) {
    // Thread-local storage - no locks needed!
    let mut storage: HashMap<Vec<u8>, Vec<u8>> = HashMap::with_capacity(100_000);
    
    println!("[SHARD {}] Started with thread-local storage", shard_id);
    
    while let Some(cmd) = rx.recv().await {
        match cmd {
            ShardCmd::Set { key, value, reply } => {
                storage.insert(key, value);
                let _ = reply.send(RespValue::ok());
            }
            ShardCmd::Get { key, reply } => {
                let resp = storage.get(&key)
                    .map(|v| RespValue::BulkString(Some(v.clone())))
                    .unwrap_or_else(RespValue::null);
                let _ = reply.send(resp);
            }
            ShardCmd::Del { key, reply } => {
                let removed = storage.remove(&key).is_some();
                let _ = reply.send(RespValue::Integer(if removed { 1 } else { 0 }));
            }
            ShardCmd::Ping { reply } => {
                let _ = reply.send(RespValue::pong());
            }
            ShardCmd::DbSize { reply } => {
                let _ = reply.send(RespValue::Integer(storage.len() as i64));
            }
        }
    }
}

/// Shard router - holds channels to all shards
#[derive(Clone)]
struct ShardRouter {
    senders: Arc<Vec<mpsc::Sender<ShardCmd>>>,
    num_shards: usize,
}

impl ShardRouter {
    fn new(senders: Vec<mpsc::Sender<ShardCmd>>) -> Self {
        let num_shards = senders.len();
        Self {
            senders: Arc::new(senders),
            num_shards,
        }
    }
    
    #[inline(always)]
    fn get_shard(&self, key: &[u8]) -> &mpsc::Sender<ShardCmd> {
        let shard_id = hash_to_shard(key, self.num_shards);
        &self.senders[shard_id]
    }
    
    #[inline(always)]
    fn get_shard_by_id(&self, id: usize) -> &mpsc::Sender<ShardCmd> {
        &self.senders[id % self.num_shards]
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    println!(r#"
  ______          _       _____  ____  
 |  ____|        (_)     |  __ \|  _ \ 
 | |__ ___ _ __   _  ___ | |  | | |_) |
 |  __/ _ \ '_ \ | |/ __|| |  | |  _ < 
 | | |  __/ | | || | (__ | |__| | |_) |
 |_|  \___|_| |_||_|\___||_____/|____/ 
                                       
      SHARED-NOTHING Edition
      DragonflyDB-style Architecture
    "#);
    
    let port: u16 = std::env::var("FENICDB_PORT")
        .ok().and_then(|s| s.parse().ok()).unwrap_or(6379);
    let num_shards = get_num_shards();
    
    println!("[INFO] Starting {} shards (one per CPU core)", num_shards);
    
    // Create shard actors
    let mut senders = Vec::with_capacity(num_shards);
    for shard_id in 0..num_shards {
        let (tx, rx) = mpsc::channel(10_000);
        senders.push(tx);
        tokio::spawn(shard_actor(rx, shard_id));
    }
    
    let router = ShardRouter::new(senders);
    
    let addr = format!("0.0.0.0:{}", port);
    let listener = TcpListener::bind(&addr).await?;
    println!("[INFO] FenicDB Shared-Nothing listening on {}", addr);
    
    loop {
        let (socket, _) = listener.accept().await?;
        let router = router.clone();
        
        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, router).await {
                eprintln!("Client error: {}", e);
            }
        });
    }
}

async fn handle_client(
    mut socket: TcpStream,
    router: ShardRouter,
) -> std::io::Result<()> {
    let _ = socket.set_nodelay(true);
    
    let mut buf = vec![0u8; 131072];
    let mut filled = 0;
    let mut cursor = 0;
    
    loop {
        let n = socket.read(&mut buf[filled..]).await?;
        if n == 0 {
            break;
        }
        filled += n;
        
        // Parse and execute commands
        while cursor < filled {
            match parse_resp(&buf[cursor..filled]) {
                Some((cmd, consumed)) => {
                    let resp = execute_command(cmd, &router).await;
                    let mut resp_buf = Vec::with_capacity(256);
                    resp.serialize(&mut resp_buf);
                    socket.write_all(&resp_buf).await?;
                    cursor += consumed;
                }
                None => break,
            }
        }
        
        // Shift buffer
        if cursor > 0 {
            let remaining = filled - cursor;
            if remaining > 0 {
                buf.copy_within(cursor..filled, 0);
            }
            filled = remaining;
            cursor = 0;
        }
    }
    
    Ok(())
}

async fn execute_command(cmd: Command, router: &ShardRouter) -> RespValue {
    match cmd {
        Command::Ping => {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let _ = router.get_shard_by_id(0).send(ShardCmd::Ping { reply: tx }).await;
            rx.await.unwrap_or_else(|_| RespValue::error("ERR shard error"))
        }
        
        Command::Echo { message } => RespValue::BulkString(Some(message)),
        
        Command::Set { key, value, .. } => {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let _ = router.get_shard(&key).send(ShardCmd::Set { 
                key, value, reply: tx 
            }).await;
            rx.await.unwrap_or_else(|_| RespValue::error("ERR shard error"))
        }
        
        Command::Get { key } => {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let _ = router.get_shard(&key).send(ShardCmd::Get { 
                key, reply: tx 
            }).await;
            rx.await.unwrap_or_else(|_| RespValue::error("ERR shard error"))
        }
        
        Command::Del { keys } => {
            let mut total = 0i64;
            for key in keys {
                let (tx, rx) = tokio::sync::oneshot::channel();
                let _ = router.get_shard(&key).send(ShardCmd::Del { 
                    key, reply: tx 
                }).await;
                if let Ok(RespValue::Integer(n)) = rx.await {
                    total += n;
                }
            }
            RespValue::Integer(total)
        }
        
        Command::DbSize => {
            // Sum across all shards
            let mut total = 0i64;
            for i in 0..router.num_shards {
                let (tx, rx) = tokio::sync::oneshot::channel();
                let _ = router.get_shard_by_id(i).send(ShardCmd::DbSize { reply: tx }).await;
                if let Ok(RespValue::Integer(n)) = rx.await {
                    total += n;
                }
            }
            RespValue::Integer(total)
        }
        
        Command::Info { .. } => {
            let info = format!(
                "# Server\r\nredis_version:7.0.0\r\nfenicdb_version:0.1.0\r\n\
                 # Architecture\r\nshards:{}\r\n",
                router.num_shards
            );
            RespValue::BulkString(Some(info.into_bytes()))
        }
        
        Command::Command => RespValue::Array(vec![]),
        
        _ => RespValue::error("ERR unknown command"),
    }
}
