//! fenicdb-sentinel — standalone HA monitor process.
//!
//! Speaks the `SENTINEL <subcommand> ...` subset of the Redis protocol on its own port
//! (default 26379). Backed by the `fenicdb::sentinel` module's in-memory state machine.

use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use fenicdb::sentinel;

#[derive(Clone, Debug)]
struct ServerConfig {
    port: u16,
    announce_ip: Option<String>,
    announce_port: Option<u16>,
    down_after_ms: u64,
    failover_timeout_ms: u64,
    parallel_syncs: u32,
}

#[derive(Debug)]
struct MasterArg {
    name: String,
    ip: String,
    port: u16,
    quorum: u32,
}

#[tokio::main]
async fn main() -> ExitCode {
    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Info)
        .try_init()
        .ok();

    let (config, masters) = match parse_args() {
        Ok(v) => v,
        Err(e) => {
            eprintln!("fenicdb-sentinel: {}", e);
            return ExitCode::from(2);
        }
    };

    if masters.is_empty() {
        eprintln!(
            "fenicdb-sentinel: at least one --monitor <name> <ip> <port> <quorum> required.\n\
             Run with --help for usage."
        );
        return ExitCode::from(2);
    }

    // Make the sentinel's `state()` singleton observe our chosen port.
    std::env::set_var("SENTINEL_PORT", config.port.to_string());

    log::info!(
        "fenicdb-sentinel starting: port={} masters={} down_after={}ms failover_timeout={}ms parallel_syncs={}",
        config.port,
        masters.len(),
        config.down_after_ms,
        config.failover_timeout_ms,
        config.parallel_syncs,
    );

    for m in &masters {
        match sentinel::add_master(
            m.name.clone(),
            &m.ip,
            m.port,
            m.quorum,
            config.down_after_ms,
            config.failover_timeout_ms,
            config.parallel_syncs,
        ) {
            Ok(()) => log::info!(
                "monitor: {} -> {}:{} quorum={}",
                m.name, m.ip, m.port, m.quorum
            ),
            Err(e) => {
                eprintln!("fenicdb-sentinel: failed to register master {}: {}", m.name, e);
                return ExitCode::from(2);
            }
        }
    }

    // Background: the monitor / failover loop.
    tokio::spawn(async { sentinel::run_monitor_loop().await });

    // Graceful shutdown via Ctrl-C.
    let shutdown = Arc::new(AtomicBool::new(false));
    {
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            log::info!("Ctrl-C received, draining...");
            shutdown.store(true, Ordering::SeqCst);
        });
    }

    // Bind sentinel control port.
    let listener = match TcpListener::bind(("0.0.0.0", config.port)).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("fenicdb-sentinel: bind 0.0.0.0:{} failed: {}", config.port, e);
            return ExitCode::from(1);
        }
    };
    log::info!("listening on 0.0.0.0:{}", config.port);

    loop {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }
        let accept = tokio::select! {
            r = listener.accept() => r,
            _ = tokio::time::sleep(std::time::Duration::from_millis(500)) => continue,
        };
        match accept {
            Ok((sock, peer)) => {
                tokio::spawn(async move {
                    if let Err(e) = serve_client(sock).await {
                        log::debug!("client {} error: {}", peer, e);
                    }
                });
            }
            Err(e) => {
                log::warn!("accept error: {}", e);
            }
        }
    }

    log::info!("shutdown complete");
    ExitCode::SUCCESS
}

// ============================================================================
// CLI parsing — no clap dependency
// ============================================================================

fn parse_args() -> Result<(ServerConfig, Vec<MasterArg>), String> {
    let mut config = ServerConfig {
        port: 26379,
        announce_ip: None,
        announce_port: None,
        down_after_ms: 30_000,
        failover_timeout_ms: 180_000,
        parallel_syncs: 1,
    };
    let mut masters: Vec<MasterArg> = Vec::new();

    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < argv.len() {
        match argv[i].as_str() {
            "-h" | "--help" => {
                print_help();
                std::process::exit(0);
            }
            "-V" | "--version" => {
                println!("fenicdb-sentinel {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            "--port" => {
                i += 1;
                config.port = argv
                    .get(i)
                    .ok_or("expected value after --port")?
                    .parse()
                    .map_err(|_| "invalid --port".to_string())?;
            }
            "--announce-ip" => {
                i += 1;
                config.announce_ip = Some(argv.get(i).ok_or("expected value after --announce-ip")?.clone());
            }
            "--announce-port" => {
                i += 1;
                config.announce_port = Some(
                    argv.get(i)
                        .ok_or("expected value after --announce-port")?
                        .parse()
                        .map_err(|_| "invalid --announce-port".to_string())?,
                );
            }
            "--down-after" => {
                i += 1;
                config.down_after_ms = argv
                    .get(i)
                    .ok_or("expected value after --down-after")?
                    .parse()
                    .map_err(|_| "invalid --down-after".to_string())?;
            }
            "--failover-timeout" => {
                i += 1;
                config.failover_timeout_ms = argv
                    .get(i)
                    .ok_or("expected value after --failover-timeout")?
                    .parse()
                    .map_err(|_| "invalid --failover-timeout".to_string())?;
            }
            "--parallel-syncs" => {
                i += 1;
                config.parallel_syncs = argv
                    .get(i)
                    .ok_or("expected value after --parallel-syncs")?
                    .parse()
                    .map_err(|_| "invalid --parallel-syncs".to_string())?;
            }
            "--monitor" => {
                // --monitor <name> <ip> <port> <quorum>
                let name = argv.get(i + 1).ok_or("--monitor needs <name>")?.clone();
                let ip = argv.get(i + 2).ok_or("--monitor needs <ip>")?.clone();
                let port: u16 = argv
                    .get(i + 3)
                    .ok_or("--monitor needs <port>")?
                    .parse()
                    .map_err(|_| "invalid <port> in --monitor".to_string())?;
                let quorum: u32 = argv
                    .get(i + 4)
                    .ok_or("--monitor needs <quorum>")?
                    .parse()
                    .map_err(|_| "invalid <quorum> in --monitor".to_string())?;
                masters.push(MasterArg { name, ip, port, quorum });
                i += 4;
            }
            other => {
                return Err(format!("unknown argument: {}", other));
            }
        }
        i += 1;
    }
    Ok((config, masters))
}

fn print_help() {
    println!(
        "fenicdb-sentinel {} — HA monitor for fenicdb / Redis-compatible servers\n\n\
         Usage:\n\
           fenicdb-sentinel [OPTIONS] --monitor <name> <ip> <port> <quorum> ...\n\n\
         Options:\n  \
           --port <N>                 Sentinel control port (default 26379)\n  \
           --monitor <n> <ip> <p> <q> Monitor a master (repeatable, >=1 required)\n  \
           --down-after <ms>          SDOWN threshold (default 30000)\n  \
           --failover-timeout <ms>    Failover step timeout (default 180000)\n  \
           --parallel-syncs <N>       Replicas to reconfigure in parallel (default 1)\n  \
           --announce-ip <ip>         Announced IP for NATed setups\n  \
           --announce-port <port>     Announced port for NATed setups\n  \
           -h, --help                 Show this message\n  \
           -V, --version              Print version\n",
        env!("CARGO_PKG_VERSION")
    );
}

// ============================================================================
// Per-client RESP loop
// ============================================================================

async fn serve_client(mut sock: TcpStream) -> std::io::Result<()> {
    let _ = sock.set_nodelay(true);
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    loop {
        let n = sock.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        while let Some((parts, used)) = parse_one_frame(&buf) {
            let response = handle(&parts);
            sock.write_all(&response).await?;
            buf.drain(..used);
        }
        if buf.len() > 1 << 20 {
            // 1 MB protocol cap — discard before we OOM on garbage.
            buf.clear();
        }
    }
    Ok(())
}

fn parse_one_frame(buf: &[u8]) -> Option<(Vec<Vec<u8>>, usize)> {
    if buf.is_empty() {
        return None;
    }
    if buf[0] != b'*' {
        // Inline command — single whitespace-split line ending in \r\n.
        let pos = buf.windows(2).position(|w| w == b"\r\n")?;
        let line = std::str::from_utf8(&buf[..pos]).ok()?;
        let parts: Vec<Vec<u8>> = line
            .split_whitespace()
            .map(|s| s.as_bytes().to_vec())
            .collect();
        return Some((parts, pos + 2));
    }
    // Array.
    let crlf = buf.windows(2).position(|w| w == b"\r\n")?;
    let count: i64 = std::str::from_utf8(&buf[1..crlf]).ok()?.parse().ok()?;
    if count < 0 {
        return Some((Vec::new(), crlf + 2));
    }
    let mut pos = crlf + 2;
    let mut parts = Vec::with_capacity(count as usize);
    for _ in 0..count {
        if pos >= buf.len() || buf[pos] != b'$' {
            return None;
        }
        let len_end = buf[pos..].windows(2).position(|w| w == b"\r\n")? + pos;
        let len: i64 = std::str::from_utf8(&buf[pos + 1..len_end]).ok()?.parse().ok()?;
        if len < 0 {
            parts.push(Vec::new());
            pos = len_end + 2;
            continue;
        }
        let body_start = len_end + 2;
        let body_end = body_start + len as usize;
        if body_end + 2 > buf.len() {
            return None;
        }
        parts.push(buf[body_start..body_end].to_vec());
        pos = body_end + 2;
    }
    Some((parts, pos))
}

// ============================================================================
// RESP encoders
// ============================================================================

fn simple_string(out: &mut Vec<u8>, s: &str) {
    out.push(b'+');
    out.extend_from_slice(s.as_bytes());
    out.extend_from_slice(b"\r\n");
}

fn error(out: &mut Vec<u8>, s: &str) {
    out.push(b'-');
    out.extend_from_slice(s.as_bytes());
    out.extend_from_slice(b"\r\n");
}

fn integer(out: &mut Vec<u8>, n: i64) {
    out.push(b':');
    out.extend_from_slice(n.to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
}

fn bulk(out: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    out.push(b'$');
    out.extend_from_slice(bytes.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(bytes);
    out.extend_from_slice(b"\r\n");
}

fn null_bulk(out: &mut Vec<u8>) {
    out.extend_from_slice(b"$-1\r\n");
}

fn array_header(out: &mut Vec<u8>, n: usize) {
    out.push(b'*');
    out.extend_from_slice(n.to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
}

fn kv_array(out: &mut Vec<u8>, fields: &[(String, String)]) {
    array_header(out, fields.len() * 2);
    for (k, v) in fields {
        bulk(out, k);
        bulk(out, v);
    }
}

// ============================================================================
// Command dispatch
// ============================================================================

fn handle(parts: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    if parts.is_empty() {
        error(&mut out, "ERR empty command");
        return out;
    }
    let cmd = std::str::from_utf8(&parts[0]).unwrap_or("").to_ascii_uppercase();
    match cmd.as_str() {
        "PING" => {
            if parts.len() == 1 {
                simple_string(&mut out, "PONG");
            } else {
                bulk(&mut out, std::str::from_utf8(&parts[1]).unwrap_or(""));
            }
        }
        "QUIT" => simple_string(&mut out, "OK"),
        "SENTINEL" => {
            if parts.len() < 2 {
                error(&mut out, "ERR wrong number of arguments for 'sentinel'");
                return out;
            }
            let sub = std::str::from_utf8(&parts[1]).unwrap_or("").to_ascii_uppercase();
            handle_sentinel(&sub, &parts[2..], &mut out);
        }
        other => {
            error(&mut out, &format!("ERR unknown command '{}'", other));
        }
    }
    out
}

fn handle_sentinel(sub: &str, args: &[Vec<u8>], out: &mut Vec<u8>) {
    match sub {
        "PING" => simple_string(out, "PONG"),
        "MASTERS" => {
            let all = sentinel::masters_summary();
            array_header(out, all.len());
            for m in all {
                kv_array(out, &m);
            }
        }
        "MASTER" => {
            let Some(name) = args.first().and_then(|a| std::str::from_utf8(a).ok()) else {
                error(out, "ERR wrong number of arguments");
                return;
            };
            match sentinel::master_summary(name) {
                Some(m) => kv_array(out, &m),
                None => error(out, "ERR No such master with that name"),
            }
        }
        "REPLICAS" | "SLAVES" => {
            let Some(name) = args.first().and_then(|a| std::str::from_utf8(a).ok()) else {
                error(out, "ERR wrong number of arguments");
                return;
            };
            let all = sentinel::replicas_summary(name);
            array_header(out, all.len());
            for r in all {
                kv_array(out, &r);
            }
        }
        "SENTINELS" => {
            let Some(name) = args.first().and_then(|a| std::str::from_utf8(a).ok()) else {
                error(out, "ERR wrong number of arguments");
                return;
            };
            let all = sentinel::peer_sentinels_summary(name);
            array_header(out, all.len());
            for p in all {
                kv_array(out, &p);
            }
        }
        "GET-MASTER-ADDR-BY-NAME" => {
            let Some(name) = args.first().and_then(|a| std::str::from_utf8(a).ok()) else {
                error(out, "ERR wrong number of arguments");
                return;
            };
            match sentinel::get_master_addr(name) {
                Some((ip, port)) => {
                    array_header(out, 2);
                    bulk(out, &ip);
                    bulk(out, &port.to_string());
                }
                None => null_bulk(out),
            }
        }
        "CKQUORUM" => {
            let Some(name) = args.first().and_then(|a| std::str::from_utf8(a).ok()) else {
                error(out, "ERR wrong number of arguments");
                return;
            };
            match sentinel::ckquorum(name) {
                Ok(msg) => simple_string(out, &msg),
                Err(msg) => error(out, &msg),
            }
        }
        "FAILOVER" => {
            let Some(name) = args.first().and_then(|a| std::str::from_utf8(a).ok()) else {
                error(out, "ERR wrong number of arguments");
                return;
            };
            match sentinel::force_failover(name) {
                Ok(()) => simple_string(out, "OK"),
                Err(msg) => error(out, &msg),
            }
        }
        "MONITOR" => {
            // SENTINEL MONITOR <name> <ip> <port> <quorum>
            if args.len() < 4 {
                error(out, "ERR wrong number of arguments for 'sentinel|monitor'");
                return;
            }
            let name = std::str::from_utf8(&args[0]).unwrap_or("").to_string();
            let ip = std::str::from_utf8(&args[1]).unwrap_or("").to_string();
            let port: u16 = std::str::from_utf8(&args[2])
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let quorum: u32 = std::str::from_utf8(&args[3])
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            if port == 0 || quorum == 0 || name.is_empty() {
                error(out, "ERR invalid MONITOR arguments");
                return;
            }
            // Reuse current global defaults for the timeouts.
            match sentinel::add_master(name, &ip, port, quorum, 30_000, 180_000, 1) {
                Ok(()) => simple_string(out, "OK"),
                Err(msg) => error(out, &msg),
            }
        }
        "REMOVE" => {
            let Some(name) = args.first().and_then(|a| std::str::from_utf8(a).ok()) else {
                error(out, "ERR wrong number of arguments");
                return;
            };
            if sentinel::remove_master(name) {
                simple_string(out, "OK");
            } else {
                error(out, "ERR No such master with that name");
            }
        }
        "SET" => {
            // SENTINEL SET <name> <option> <value> [option value ...]
            if args.len() < 3 || (args.len() - 1) % 2 != 0 {
                error(out, "ERR wrong number of arguments for 'sentinel|set'");
                return;
            }
            let name = std::str::from_utf8(&args[0]).unwrap_or("").to_string();
            let mut i = 1;
            while i + 1 < args.len() {
                let key = std::str::from_utf8(&args[i]).unwrap_or("").to_string();
                let val = std::str::from_utf8(&args[i + 1]).unwrap_or("").to_string();
                if let Err(msg) = sentinel::set_master_option(&name, &key, &val) {
                    error(out, &msg);
                    return;
                }
                i += 2;
            }
            simple_string(out, "OK");
        }
        "IS-MASTER-DOWN-BY-ADDR" => {
            // SENTINEL IS-MASTER-DOWN-BY-ADDR <ip> <port> <epoch> <runid>
            if args.len() < 4 {
                error(out, "ERR wrong number of arguments");
                return;
            }
            let ip = std::str::from_utf8(&args[0]).unwrap_or("");
            let port: u16 = std::str::from_utf8(&args[1])
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let epoch: u64 = std::str::from_utf8(&args[2])
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let runid = std::str::from_utf8(&args[3]).unwrap_or("*");
            let (down, leader, leader_epoch) =
                sentinel::is_master_down_by_addr(ip, port, epoch, runid);
            array_header(out, 3);
            integer(out, if down { 1 } else { 0 });
            bulk(out, &leader);
            integer(out, leader_epoch as i64);
        }
        "RESET" => {
            // SENTINEL RESET <pattern>  — not implemented; clear in-flight failover for matching masters.
            integer(out, 0);
        }
        "FLUSHCONFIG" => {
            // No on-disk config in this build.
            simple_string(out, "OK");
        }
        "HELP" => {
            let lines = [
                "SENTINEL MASTERS",
                "SENTINEL MASTER <name>",
                "SENTINEL REPLICAS <name>",
                "SENTINEL SENTINELS <name>",
                "SENTINEL GET-MASTER-ADDR-BY-NAME <name>",
                "SENTINEL CKQUORUM <name>",
                "SENTINEL FAILOVER <name>",
                "SENTINEL MONITOR <name> <ip> <port> <quorum>",
                "SENTINEL REMOVE <name>",
                "SENTINEL SET <name> <option> <value> [...]",
                "SENTINEL IS-MASTER-DOWN-BY-ADDR <ip> <port> <epoch> <runid>",
                "SENTINEL RESET <pattern>",
                "SENTINEL FLUSHCONFIG",
            ];
            array_header(out, lines.len());
            for l in lines {
                bulk(out, l);
            }
        }
        other => {
            error(out, &format!("ERR unknown SENTINEL subcommand '{}'", other));
        }
    }
}
