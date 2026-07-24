//! True DragonflyDB-Style Architecture (Sync I/O Edition)
//! 
//! - Direct thread-local storage (no channels, no locks)
//! - Connection affinity (each connection stays on its thread)
//! - SO_REUSEPORT for multi-listener
//! - Synchronous I/O per thread for zero async overhead

use std::collections::HashMap;
use std::thread;
use std::net::{TcpListener, TcpStream, SocketAddr};
use std::io::{Read, Write, BufReader, BufWriter};

// Use modules from main crate
use fenicdb::resp::{RespValue, Command, parse_resp};

/// Number of worker threads (one per CPU core)
fn get_num_workers() -> usize {
    std::env::var("FENICDB_WORKERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(num_cpus::get)
}

/// Thread-local storage for a single worker
struct ThreadLocalStorage {
    data: HashMap<Vec<u8>, Vec<u8>>,
}

impl ThreadLocalStorage {
    fn new() -> Self {
        Self {
            data: HashMap::with_capacity(100_000),
        }
    }
    
    #[inline(always)]
    fn set(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.data.insert(key, value);
    }
    
    #[inline(always)]
    fn get(&self, key: &[u8]) -> Option<&Vec<u8>> {
        self.data.get(key)
    }
    
    #[inline(always)]
    fn del(&mut self, key: &[u8]) -> bool {
        self.data.remove(key).is_some()
    }
    
    #[inline(always)]
    fn len(&self) -> usize {
        self.data.len()
    }
}

/// Create a TCP listener with SO_REUSEPORT
fn create_reuseport_listener(addr: SocketAddr) -> std::io::Result<TcpListener> {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    
    socket.set_reuse_port(true)?;
    socket.set_reuse_address(true)?;
    socket.set_tcp_nodelay(true)?;
    
    socket.bind(&addr.into())?;
    socket.listen(4096)?;
    
    Ok(TcpListener::from(socket))
}

/// Worker thread - owns its storage and listener
fn worker_thread(worker_id: usize, addr: SocketAddr) {
    // Thread-local storage - zero contention!
    let mut storage = ThreadLocalStorage::new();
    
    // Bind with SO_REUSEPORT to share port across workers
    let listener = match create_reuseport_listener(addr) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("[WORKER {}] Failed to bind: {}", worker_id, e);
            return;
        }
    };
    
    println!("[WORKER {}] Listening on {} (SO_REUSEPORT)", worker_id, addr);
    
    // Accept loop - connections stay on THIS thread (connection affinity)
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                // Handle connection inline on this thread (no spawning!)
                if let Err(e) = handle_connection(&mut storage, stream) {
                    // Connection closed or error, continue
                    let _ = e;
                }
            }
            Err(e) => {
                eprintln!("[WORKER {}] Accept error: {}", worker_id, e);
            }
        }
    }
}

/// Handle a single connection with thread-local storage - SYNCHRONOUS
fn handle_connection(
    storage: &mut ThreadLocalStorage,
    mut stream: TcpStream,
) -> std::io::Result<()> {
    stream.set_nodelay(true)?;
    
    let mut buf = vec![0u8; 65536];
    let mut filled = 0;
    let mut cursor = 0;
    let mut resp_buf = Vec::with_capacity(65536);
    
    loop {
        // Read synchronously
        let n = stream.read(&mut buf[filled..])?;
        if n == 0 {
            break; // Connection closed
        }
        filled += n;
        
        // Parse and execute commands - all inline, no channels!
        while cursor < filled {
            match parse_resp(&buf[cursor..filled]) {
                Some((cmd, consumed)) => {
                    let resp = execute_command_inline(storage, cmd);
                    resp.serialize(&mut resp_buf);
                    cursor += consumed;
                }
                None => break,
            }
        }
        
        // Write all responses at once
        if !resp_buf.is_empty() {
            stream.write_all(&resp_buf)?;
            resp_buf.clear();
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

/// Execute command directly on thread-local storage - zero overhead!
#[inline(always)]
fn execute_command_inline(storage: &mut ThreadLocalStorage, cmd: Command) -> RespValue {
    match cmd {
        Command::Ping => RespValue::pong(),
        Command::Echo { message } => RespValue::BulkString(Some(message)),
        
        Command::Set { key, value, .. } => {
            storage.set(key, value);
            RespValue::ok()
        }
        
        Command::Get { key } => {
            storage.get(&key)
                .map(|v| RespValue::BulkString(Some(v.clone())))
                .unwrap_or_else(RespValue::null)
        }
        
        Command::Del { keys } => {
            let count = keys.iter().filter(|k| storage.del(k)).count();
            RespValue::Integer(count as i64)
        }
        
        Command::DbSize => RespValue::Integer(storage.len() as i64),
        
        Command::FlushAll | Command::FlushDb => {
            storage.data.clear();
            RespValue::ok()
        }
        
        Command::Info { .. } => {
            let info = format!(
                "# Server\r\nredis_version:7.0.0\r\nfenicdb_version:0.1.0\r\n\
                 # Architecture\r\nthread_local:true\r\nconnection_affinity:true\r\n"
            );
            RespValue::BulkString(Some(info.into_bytes()))
        }
        
        Command::Command => RespValue::Array(vec![]),
        
        _ => RespValue::error("ERR unknown command"),
    }
}

fn main() {
    println!(r#"
  ______          _       _____  ____  
 |  ____|        (_)     |  __ \|  _ \ 
 | |__ ___ _ __   _  ___ | |  | | |_) |
 |  __/ _ \ '_ \ | |/ __|| |  | |  _ < 
 | | |  __/ | | || | (__ | |__| | |_) |
 |_|  \___|_| |_||_|\___||_____/|____/ 
                                       
      Thread-Local Edition
      True DragonflyDB-style Architecture
    "#);
    
    let port: u16 = std::env::var("FENICDB_PORT")
        .ok().and_then(|s| s.parse().ok()).unwrap_or(6379);
    let num_workers = get_num_workers();
    let addr: SocketAddr = format!("0.0.0.0:{}", port).parse().unwrap();
    
    println!("[INFO] Starting {} worker threads", num_workers);
    println!("[INFO] Each worker has thread-local storage (zero contention)");
    println!("[INFO] Connection affinity enabled (connections stay on their thread)");
    println!("[INFO] SO_REUSEPORT enabled (all workers share port {})", port);
    
    // Spawn worker threads
    let mut handles = Vec::with_capacity(num_workers);
    for worker_id in 0..num_workers {
        let addr = addr.clone();
        let handle = thread::spawn(move || {
            worker_thread(worker_id, addr);
        });
        handles.push(handle);
    }
    
    // Wait for all workers
    for handle in handles {
        let _ = handle.join();
    }
}
