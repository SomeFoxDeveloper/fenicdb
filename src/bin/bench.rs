use glommio::{LocalExecutorPoolBuilder, Placement, PoolPlacement, net::TcpStream};
use futures_lite::{AsyncReadExt, AsyncWriteExt};
use std::time::Instant;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

// Optimizations:
// 1. Reduced Payload: 8 bytes (Junk)
// 2. Pipelining: Batch 16 ops per loop iteration
const ITERATIONS: usize = 1_000;
const BATCH_SIZE: usize = 16;
const CLIENTS_PER_CORE: usize = 50; 
const OP_SET: u8 = 0x02;
const OP_GET: u8 = 0x01;
const KEY_HASH: u64 = 0xDEADBEEF;

fn main() {
    let cores = num_cpus::get();
    let total_reqs = (cores * CLIENTS_PER_CORE * ITERATIONS * BATCH_SIZE * 2) as u64; // SET+GET * BATCH
    println!("Starting Pipelined Benchmark on {} cores.", cores);
    println!("Clients/Core: {}", CLIENTS_PER_CORE);
    println!("Batch Size: {}", BATCH_SIZE);
    println!("Total Ops to perform: {}", total_reqs);

    let start = Instant::now();

    let builder = LocalExecutorPoolBuilder::new(PoolPlacement::MaxSpread(cores, None));
    
    // We reuse the server's builder pattern but for client load gen
    builder.on_all_shards(move || async move {
        let mut handles = Vec::new();
        
        for _ in 0..CLIENTS_PER_CORE {
            handles.push(glommio::spawn_local(async move {
                let mut stream = TcpStream::connect("127.0.0.1:6379").await.expect("Connect failed");
                stream.set_nodelay(true).ok(); // Critical for pipelining? Actually TCP_CORK might be better but NODELAY is safe.
                
                let mut buf = [0u8; 4096]; // Larger read buffer for batched responses
                let junk = vec![0xABu8; 8]; // 8 bytes payload (Small!)
                
                // Pre-calc SINGLE packets
                // SET: Op(1) + Hash(8) + Len(4) + Res(4) + Data(8) = 25 bytes
                let mut set_pkt = Vec::with_capacity(25);
                set_pkt.push(OP_SET);
                set_pkt.extend_from_slice(&KEY_HASH.to_le_bytes());
                set_pkt.extend_from_slice(&(junk.len() as u32).to_le_bytes());
                set_pkt.extend_from_slice(&0u32.to_le_bytes());
                set_pkt.extend_from_slice(&junk);

                // GET: Op(1) + Hash(8) = 9 bytes
                let mut get_pkt = Vec::with_capacity(9);
                get_pkt.push(OP_GET);
                get_pkt.extend_from_slice(&KEY_HASH.to_le_bytes());
                
                // Pre-calc PIPELINE BATCH
                // We'll write (SET + GET) * BATCH_SIZE in one go
                // Total bytes = (25 + 9) * 16 = 34 * 16 = 544 bytes
                let mut pipeline_batch = Vec::with_capacity((25 + 9) * BATCH_SIZE);
                for _ in 0..BATCH_SIZE {
                    pipeline_batch.extend_from_slice(&set_pkt);
                    pipeline_batch.extend_from_slice(&get_pkt);
                }

                for _ in 0..ITERATIONS {
                    // 1. FLUSH BATCH (Write 544 bytes)
                    stream.write_all(&pipeline_batch).await.unwrap();

                    // 2. READ RESPONSES (Batch)
                    // We expect BATCH_SIZE pairs of (SET_ACK, GET_RESP)
                    // SET_ACK (1 byte)
                    // GET_RESP (1 + 4 + 8 = 13 bytes)
                    // Total read expectation = (1 + 13) * 16 = 14 * 16 = 224 bytes
                    
                    // We just read 224 bytes explicitly
                    stream.read_exact(&mut buf[0..(14 * BATCH_SIZE)]).await.unwrap();
                }
            }));
        }
        
        for h in handles {
            h.await;
        }
    }).unwrap().join_all();

    let duration = start.elapsed();
    let ops_sec = total_reqs as f64 / duration.as_secs_f64();

    println!("Done!");
    println!("Time: {:.4}s", duration.as_secs_f64());
    println!("Throughput: {:.2} ops/sec", ops_sec);
}
