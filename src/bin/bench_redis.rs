//! Unified Redis Protocol Benchmark
//! 
//! Tests FenicDB and DragonflyDB using identical RESP protocol for fair comparison.
//! Run inside Docker container: cargo run --release --bin bench_redis -- [fenicdb|dragonfly|both]

use glommio::{LocalExecutorPoolBuilder, Placement, PoolPlacement, net::TcpStream};
use futures_lite::{AsyncReadExt, AsyncWriteExt};
use std::time::Instant;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const ITERATIONS: usize = 25_000; // ~400M ops (approx 70s runtime)
const PIPELINE_SIZE: usize = 100;  // Commands per pipeline batch
const CLIENTS_PER_CORE: usize = 10;

fn get_fenicdb_target() -> Target {
    let host = std::env::var("FENICDB_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    Target {
        name: "FenicDB",
        host: Box::leak(host.into_boxed_str()),
        port: 6379,
    }
}

fn get_dragonfly_target() -> Target {
    let host = std::env::var("DRAGONFLY_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port = std::env::var("DRAGONFLY_PORT").ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(6380);  // Default to 6380 to match docker-compose
    Target {
        name: "DragonflyDB",
        host: Box::leak(host.into_boxed_str()),
        port,
    }
}

#[derive(Clone, Copy, Debug)]
struct Target {
    name: &'static str,
    host: &'static str,
    port: u16,
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mode = args.get(1).map(|s| s.as_str()).unwrap_or("fenicdb");
    
    let targets: Vec<Target> = match mode {
        "fenicdb" => vec![get_fenicdb_target()],
        "dragonfly" => vec![get_dragonfly_target()],
        "both" => vec![get_fenicdb_target(), get_dragonfly_target()],
        _ => {
            println!("Usage: bench_redis [fenicdb|dragonfly|both]");
            return;
        }
    };

    for target in targets {
        println!("\n{}", "=".repeat(60));
        println!("Benchmarking: {}", target.name);
        println!("Endpoint: {}:{}", target.host, target.port);
        println!("{}", "=".repeat(60));
        run_benchmark(target);
    }
}

fn run_benchmark(target: Target) {
    let cores = num_cpus::get().min(8); // Cap at 8 for stability
    let total_ops = (cores * CLIENTS_PER_CORE * ITERATIONS * PIPELINE_SIZE * 2) as u64;
    
    println!("Cores: {}, Clients/Core: {}, Iterations: {}, Pipeline: {}", 
             cores, CLIENTS_PER_CORE, ITERATIONS, PIPELINE_SIZE);
    println!("Total operations (SET + GET): {}", total_ops);

    // Build RESP commands
    // SET key:N value -> *3\r\n$3\r\nSET\r\n$5\r\nkey:N\r\n$5\r\nvalue\r\n
    // GET key:N       -> *2\r\n$3\r\nGET\r\n$5\r\nkey:N\r\n
    
    let ops_counter = Arc::new(AtomicU64::new(0));
    let errors_counter = Arc::new(AtomicU64::new(0));
    let latencies = Arc::new(std::sync::Mutex::new(Vec::with_capacity(ITERATIONS * CLIENTS_PER_CORE * cores)));
    
    let ops = ops_counter.clone();
    let errs = errors_counter.clone();
    let lats = latencies.clone();
    
    let addr = format!("{}:{}", target.host, target.port);
    let start = Instant::now();

    let builder = LocalExecutorPoolBuilder::new(PoolPlacement::MaxSpread(cores, None));
    
    builder.on_all_shards(move || {
        let addr = addr.clone();
        let ops = ops.clone();
        let errs = errs.clone();
        let lats = lats.clone();
        
        async move {
            let mut handles = Vec::new();
            
            for client_id in 0..CLIENTS_PER_CORE {
                let addr = addr.clone();
                let ops = ops.clone();
                let errs = errs.clone();
                let lats = lats.clone();
                
                handles.push(glommio::spawn_local(async move {
                    // Connect with retry
                    let mut stream = match TcpStream::connect(&addr).await {
                        Ok(s) => s,
                        Err(e) => {
                            eprintln!("Client {} connect failed: {}", client_id, e);
                            errs.fetch_add(1, Ordering::Relaxed);
                            return;
                        }
                    };
                    let _ = stream.set_nodelay(true);
                    
                    // Pre-build pipeline batch
                    let key = format!("bench:{}", client_id);
                    let value = "x".repeat(64); // 64 byte value
                    
                    let set_cmd = format!(
                        "*3\r\n$3\r\nSET\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                        key.len(), key, value.len(), value
                    );
                    let get_cmd = format!(
                        "*2\r\n$3\r\nGET\r\n${}\r\n{}\r\n",
                        key.len(), key
                    );
                    
                    // Build full pipeline: (SET + GET) * PIPELINE_SIZE
                    let mut pipeline = String::with_capacity(
                        (set_cmd.len() + get_cmd.len()) * PIPELINE_SIZE
                    );
                    for _ in 0..PIPELINE_SIZE {
                        pipeline.push_str(&set_cmd);
                        pipeline.push_str(&get_cmd);
                    }
                    let pipeline_bytes = pipeline.as_bytes();
                    
                    let mut read_buf = vec![0u8; 16384]; // 16KB read buffer
                    let mut local_ops = 0u64;
                    let mut client_latencies = Vec::with_capacity(ITERATIONS);
                    
                    for _ in 0..ITERATIONS {
                        let batch_start = Instant::now();
                        
                        // Write pipeline
                        if let Err(_) = stream.write_all(pipeline_bytes).await {
                            errs.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                        
                        // Read responses
                        let expected_bytes = PIPELINE_SIZE * 76;
                        let mut total_read = 0;
                        
                        while total_read < expected_bytes {
                            match stream.read(&mut read_buf[total_read..]).await {
                                Ok(0) => break, // EOF
                                Ok(n) => total_read += n,
                                Err(_) => {
                                    errs.fetch_add(1, Ordering::Relaxed);
                                    break;
                                }
                            }
                        }
                        
                        let batch_duration = batch_start.elapsed().as_nanos() as u64;
                        // Amortize latency per op (approximate)
                        client_latencies.push(batch_duration / (PIPELINE_SIZE as u64 * 2)); // *2 because SET+GET
                        
                        local_ops += (PIPELINE_SIZE * 2) as u64;
                    }
                    
                    ops.fetch_add(local_ops, Ordering::Relaxed);
                    
                    // Push latencies to global list
                    if let Ok(mut g_lats) = lats.lock() {
                        g_lats.extend(client_latencies);
                    }
                }));
            }
            
            for h in handles {
                h.await;
            }
        }
    }).unwrap().join_all();

    let duration = start.elapsed();
    let completed_ops = ops_counter.load(Ordering::Relaxed);
    let errors = errors_counter.load(Ordering::Relaxed);
    let ops_per_sec = completed_ops as f64 / duration.as_secs_f64();

    println!("\n--- {} Results ---", target.name);
    println!("Duration: {:.3}s", duration.as_secs_f64());
    println!("Completed Ops: {}", completed_ops);
    println!("Errors: {}", errors);
    println!("Throughput: {:.2} ops/sec", ops_per_sec);
    
    println!("           = {:.2}M ops/sec", ops_per_sec / 1_000_000.0);
    
    eprintln!("DEBUG: Attempting to lock statistics...");
    match latencies.lock() {
        Ok(mut all_latencies) => {
            eprintln!("DEBUG: Latency samples collected: {}", all_latencies.len());
            if !all_latencies.is_empty() {
                all_latencies.sort_unstable();
                let len = all_latencies.len();
                let p50 = all_latencies[(len as f64 * 0.50) as usize];
                let p95 = all_latencies[(len as f64 * 0.95) as usize];
                let p99 = all_latencies[(len as f64 * 0.99) as usize];
                let max = all_latencies.last().unwrap();
                
                println!("\nLatency Distribution (Amortized per Op):");
                println!("  p50:  {:>4} ns", p50);
                println!("  p95:  {:>4} ns", p95);
                println!("  p99:  {:>4} ns", p99);
                println!("  Max:  {:>4} ns", max);
            } else {
                eprintln!("WARNING: No latency samples captured!");
            }
        },
        Err(e) => eprintln!("ERROR: Failed to lock latency mutex: {}", e),
    };
}
