//! True DragonflyDB-Style Architecture
//! 
//! - Direct thread-local storage (no channels, no locks)
//! - Connection affinity (each connection stays on its thread)
//! - SO_REUSEPORT for multi-listener
//! - io_uring async I/O (via tokio-uring)

use std::collections::HashMap;
use std::thread;
use std::net::SocketAddr;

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
    ttls: HashMap<Vec<u8>, u64>,
}

impl ThreadLocalStorage {
    fn new() -> Self {
        Self {
            data: HashMap::with_capacity(100_000),
            ttls: HashMap::new(),
        }
    }
    
    #[inline(always)]
    fn set(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.data.insert(key, value);
    }
    
    #[inline(always)]
    fn get(&self, key: &[u8]) -> Option<&Vec<u8>> {
        // Check TTL
        if let Some(&expire) = self.ttls.get(key) {
            if Self::now_ms() > expire {
                return None;
            }
        }
        self.data.get(key)
    }
    
    #[inline(always)]
    fn del(&mut self, key: &[u8]) -> bool {
        self.ttls.remove(key);
        self.data.remove(key).is_some()
    }
    
    #[inline(always)]
    fn len(&self) -> usize {
        self.data.len()
    }
    
    #[inline(always)]
    fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }
}

/// Worker thread that owns its storage and listener
fn worker_thread(worker_id: usize, addr: SocketAddr) {
    // Build single-threaded tokio-uring runtime for this thread
    tokio_uring::start(async move {
        // Thread-local storage - zero contention!
        let mut storage = ThreadLocalStorage::new();
        
        println!("[WORKER {}] Started with io_uring + thread-local storage", worker_id);
        
        // Bind with SO_REUSEPORT to share port across workers
        let listener = match create_reuseport_listener(addr).await {
            Ok(l) => l,
            Err(e) => {
                eprintln!("[WORKER {}] Failed to bind: {}", worker_id, e);
                return;
            }
        };
        
        println!("[WORKER {}] Listening on {} (SO_REUSEPORT)", worker_id, addr);
        
        // Accept loop - connections stay on THIS thread (connection affinity)
        loop {
            match listener.accept().await {
                Ok((stream, _client_addr)) => {
                    // Handle connection inline on this thread (no spawning!)
                    // This ensures connection affinity - the connection never leaves this thread
                    if let Err(e) = handle_connection(&mut storage, stream).await {
                        eprintln!("[WORKER {}] Connection error: {}", worker_id, e);
                    }
                }
                Err(e) => {
                    eprintln!("[WORKER {}] Accept error: {}", worker_id, e);
                }
            }
        }
    });
}

/// Create a TCP listener with SO_REUSEPORT
async fn create_reuseport_listener(addr: SocketAddr) -> std::io::Result<tokio_uring::net::TcpListener> {
    use std::os::unix::io::{AsRawFd, FromRawFd};
    
    // Create socket with SO_REUSEPORT
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    
    socket.set_reuse_port(true)?;
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.set_tcp_nodelay(true)?;
    
    socket.bind(&addr.into())?;
    socket.listen(4096)?;
    
    // Convert to tokio-uring TcpListener
    let std_listener = std::net::TcpListener::from(socket);
    let listener = unsafe {
        tokio_uring::net::TcpListener::from_raw_fd(std_listener.as_raw_fd())
    };
    std::mem::forget(std_listener); // Don't close the fd
    
    Ok(listener)
}

/// Handle a single connection with thread-local storage
async fn handle_connection(
    storage: &mut ThreadLocalStorage,
    stream: tokio_uring::net::TcpStream,
) -> std::io::Result<()> {
    const BUF_SIZE: usize = 65536;
    let mut buf = vec![0u8; BUF_SIZE];
    let mut data = Vec::with_capacity(BUF_SIZE);
    
    loop {
        // Read using io_uring
        let read_buf = std::mem::replace(&mut buf, Vec::new());
        let (result, returned_buf) = stream.read(read_buf).await;
        buf = returned_buf;
        
        match result {
            Ok(0) => break, // Connection closed
            Ok(n) => {
                // Append new data to our working buffer
                data.extend_from_slice(&buf[..n]);
            }
            Err(e) => return Err(e),
        }
        
        // Parse and execute as many commands as we can
        let mut cursor = 0;
        while cursor < data.len() {
            match parse_resp(&data[cursor..]) {
                Some((cmd, consumed)) => {
                    let resp = execute_command_inline(storage, cmd);
                    let mut resp_buf = Vec::with_capacity(256);
                    resp.serialize(&mut resp_buf);
                    
                    // Write response using io_uring
                    let (result, _) = stream.write(resp_buf).submit().await;
                    if let Err(e) = result {
                        return Err(e);
                    }
                    
                    cursor += consumed;
                }
                None => break, // Need more data
            }
        }
        
        // Remove processed data
        if cursor > 0 {
            data.drain(..cursor);
        }
        
        // Ensure buf is ready for next read
        if buf.len() < BUF_SIZE {
            buf.resize(BUF_SIZE, 0);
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
        
        Command::Incr { key } => {
            let current = storage.get(&key)
                .and_then(|v| String::from_utf8_lossy(v).parse::<i64>().ok())
                .unwrap_or(0);
            let new_val = current + 1;
            storage.set(key, new_val.to_string().into_bytes());
            RespValue::Integer(new_val)
        }
        
        Command::DbSize => RespValue::Integer(storage.len() as i64),
        
        Command::Info { .. } => {
            let info = format!(
                "# Server\r\nredis_version:7.0.0\r\nfenicdb_version:0.1.0\r\n\
                 # Architecture\r\nio_uring:true\r\nthread_local_storage:true\r\n"
            );
            RespValue::BulkString(Some(info.into_bytes()))
        }
        
        Command::Command | Command::CommandDocs => RespValue::Array(vec![]),
        
        // CONFIG GET - needed for redis-benchmark
        Command::Config { subcommand } => {
            if subcommand == "GET" {
                // Return empty array for any CONFIG GET
                RespValue::Array(vec![])
            } else {
                RespValue::ok()
            }
        }
        
        // CLIENT - needed for some tools
        Command::Client { .. } => RespValue::ok(),
        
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
                                       
      io_uring Edition
    "#);
    
    let port: u16 = std::env::var("FENICDB_PORT")
        .ok().and_then(|s| s.parse().ok()).unwrap_or(6379);
    let num_workers = get_num_workers();
    let addr: SocketAddr = format!("0.0.0.0:{}", port).parse().unwrap();
    
    println!("[INFO] Starting {} worker threads with io_uring", num_workers);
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
