//! fenicdb-cli — minimal RESP client.
//!
//! Modes:
//! * `fenicdb-cli`                              → interactive REPL
//! * `fenicdb-cli SET foo bar`                  → one-shot command, prints response, exits
//! * `fenicdb-cli -h host -p port`              → custom server
//! * `fenicdb-cli -a password`                  → auto-AUTH on connect
//! * `echo "GET foo" | fenicdb-cli`             → pipe mode
//!
//! Intentionally dependency-free — speaks RESP2 directly over std::net::TcpStream so the
//! binary builds in a few hundred ms and adds no extra crates to Cargo.lock.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::ExitCode;
use std::time::Duration;

const DEFAULT_HOST: &str = "127.0.0.1";
const DEFAULT_PORT: u16 = 6379;

struct Args {
    host: String,
    port: u16,
    auth: Option<String>,
    user: Option<String>,
    one_shot: Vec<String>,
    no_raw: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut host = DEFAULT_HOST.to_string();
    let mut port = DEFAULT_PORT;
    let mut auth = None;
    let mut user = None;
    let mut no_raw = false;
    let mut rest = Vec::new();

    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < argv.len() {
        match argv[i].as_str() {
            "-h" | "--host" => {
                i += 1;
                host = argv.get(i).ok_or("expected value after -h")?.clone();
            }
            "-p" | "--port" => {
                i += 1;
                port = argv.get(i).ok_or("expected value after -p")?
                    .parse().map_err(|_| "invalid port".to_string())?;
            }
            "-a" | "--auth" => {
                i += 1;
                auth = Some(argv.get(i).ok_or("expected value after -a")?.clone());
            }
            "--user" => {
                i += 1;
                user = Some(argv.get(i).ok_or("expected value after --user")?.clone());
            }
            "--no-raw" => no_raw = true,
            "--help" | "-?" => {
                print_help();
                std::process::exit(0);
            }
            "--version" | "-V" => {
                println!("fenicdb-cli {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            other if other.starts_with('-') => {
                return Err(format!("unknown flag: {}", other));
            }
            _ => rest.push(argv[i].clone()),
        }
        i += 1;
    }

    Ok(Args { host, port, auth, user, one_shot: rest, no_raw })
}

fn print_help() {
    println!("fenicdb-cli {} — minimal RESP client for fenicdb", env!("CARGO_PKG_VERSION"));
    println!();
    println!("Usage:");
    println!("  fenicdb-cli [-h host] [-p port] [-a password] [--user name] [command args...]");
    println!();
    println!("Modes:");
    println!("  interactive   no command args → REPL");
    println!("  one-shot      args present    → runs once and exits");
    println!("  pipe          stdin not a tty → reads commands line by line");
    println!();
    println!("Flags:");
    println!("  -h, --host HOST     server host (default 127.0.0.1)");
    println!("  -p, --port PORT     server port (default 6379)");
    println!("  -a, --auth PASS     AUTH on connect");
    println!("      --user NAME     AUTH username (ACL)");
    println!("      --no-raw        pretty-print arrays/lists even in one-shot mode");
    println!("  -V, --version       print version");
    println!("  --help              this message");
}

fn main() -> ExitCode {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("fenicdb-cli: {}", e);
            return ExitCode::from(2);
        }
    };

    let addr = format!("{}:{}", args.host, args.port);
    let mut stream = match TcpStream::connect(&addr) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("fenicdb-cli: could not connect to {} — {}", addr, e);
            return ExitCode::from(1);
        }
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_nodelay(true);

    let mut reader = BufReader::new(stream.try_clone().expect("clone stream"));

    // Optional AUTH before anything else.
    if let Some(pass) = &args.auth {
        let mut cmd = vec!["AUTH".to_string()];
        if let Some(u) = &args.user { cmd.push(u.clone()); }
        cmd.push(pass.clone());
        if let Err(e) = send_command(&mut stream, &cmd) {
            eprintln!("fenicdb-cli: AUTH write failed — {}", e);
            return ExitCode::from(1);
        }
        match read_response(&mut reader) {
            Ok(RespVal::Simple(s)) if s == "OK" => {}
            Ok(other) => {
                eprintln!("fenicdb-cli: AUTH failed — {}", format_response(&other, true));
                return ExitCode::from(1);
            }
            Err(e) => {
                eprintln!("fenicdb-cli: AUTH read failed — {}", e);
                return ExitCode::from(1);
            }
        }
    }

    // One-shot mode: a command was on argv.
    if !args.one_shot.is_empty() {
        if let Err(e) = send_command(&mut stream, &args.one_shot) {
            eprintln!("fenicdb-cli: write failed — {}", e);
            return ExitCode::from(1);
        }
        return match read_response(&mut reader) {
            Ok(v) => {
                println!("{}", format_response(&v, !args.no_raw));
                if matches!(v, RespVal::Error(_)) { ExitCode::from(1) } else { ExitCode::SUCCESS }
            }
            Err(e) => { eprintln!("fenicdb-cli: read failed — {}", e); ExitCode::from(1) }
        };
    }

    // Interactive / pipe loop.
    let stdin = io::stdin();
    let mut lock = stdin.lock();
    let interactive = atty_stdin();
    let prompt = format!("{}:{}> ", args.host, args.port);

    let mut line = String::new();
    loop {
        if interactive {
            print!("{}", prompt);
            let _ = io::stdout().flush();
        }
        line.clear();
        match lock.read_line(&mut line) {
            Ok(0) => break,  // EOF
            Ok(_) => {}
            Err(e) => { eprintln!("fenicdb-cli: stdin: {}", e); return ExitCode::from(1); }
        }

        let trimmed = line.trim();
        if trimmed.is_empty() { continue; }
        if trimmed.eq_ignore_ascii_case("exit") || trimmed.eq_ignore_ascii_case("quit") {
            break;
        }

        let parts = tokenize(trimmed);
        if parts.is_empty() { continue; }

        if let Err(e) = send_command(&mut stream, &parts) {
            eprintln!("(write error: {})", e);
            return ExitCode::from(1);
        }
        match read_response(&mut reader) {
            Ok(v) => println!("{}", format_response(&v, true)),
            Err(e) => {
                eprintln!("(read error: {})", e);
                return ExitCode::from(1);
            }
        }
    }
    ExitCode::SUCCESS
}

/// Best-effort tty detection without pulling in the `atty` crate.
fn atty_stdin() -> bool {
    use std::os::fd::AsRawFd;
    // SAFETY: stdin's fd is always valid; isatty has no side effects.
    unsafe { libc_isatty(io::stdin().as_raw_fd()) != 0 }
}

#[link(name = "c")]
extern "C" {
    #[link_name = "isatty"]
    fn libc_isatty(fd: i32) -> i32;
}

/// Tokenize a command line, respecting "double" and 'single' quotes.
fn tokenize(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_dq = false;
    let mut in_sq = false;
    let mut esc = false;
    for ch in s.chars() {
        if esc {
            cur.push(ch);
            esc = false;
            continue;
        }
        match ch {
            '\\' if in_dq => esc = true,
            '"' if !in_sq => {
                in_dq = !in_dq;
            }
            '\'' if !in_dq => {
                in_sq = !in_sq;
            }
            c if c.is_whitespace() && !in_dq && !in_sq => {
                if !cur.is_empty() {
                    out.push(std::mem::take(&mut cur));
                }
            }
            c => cur.push(c),
        }
    }
    if !cur.is_empty() { out.push(cur); }
    out
}

/// Encode `parts` as a RESP array of bulk strings and send.
fn send_command(w: &mut TcpStream, parts: &[String]) -> io::Result<()> {
    let mut buf = Vec::with_capacity(64);
    buf.extend_from_slice(b"*");
    buf.extend_from_slice(parts.len().to_string().as_bytes());
    buf.extend_from_slice(b"\r\n");
    for p in parts {
        buf.extend_from_slice(b"$");
        buf.extend_from_slice(p.len().to_string().as_bytes());
        buf.extend_from_slice(b"\r\n");
        buf.extend_from_slice(p.as_bytes());
        buf.extend_from_slice(b"\r\n");
    }
    w.write_all(&buf)
}

#[derive(Debug)]
enum RespVal {
    Simple(String),
    Error(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<RespVal>>),
}

fn read_response<R: BufRead>(r: &mut R) -> io::Result<RespVal> {
    let mut header = String::new();
    if r.read_line(&mut header)? == 0 {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "server closed"));
    }
    let header = header.trim_end_matches(['\r', '\n']);
    if header.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "empty frame"));
    }
    let (tag, rest) = header.split_at(1);
    match tag {
        "+" => Ok(RespVal::Simple(rest.to_string())),
        "-" => Ok(RespVal::Error(rest.to_string())),
        ":" => Ok(RespVal::Int(rest.parse().unwrap_or(0))),
        "$" => {
            let len: i64 = rest.parse().unwrap_or(-1);
            if len < 0 { return Ok(RespVal::Bulk(None)); }
            let mut buf = vec![0u8; len as usize];
            r.read_exact(&mut buf)?;
            let mut crlf = [0u8; 2];
            r.read_exact(&mut crlf)?;
            Ok(RespVal::Bulk(Some(buf)))
        }
        "*" => {
            let n: i64 = rest.parse().unwrap_or(-1);
            if n < 0 { return Ok(RespVal::Array(None)); }
            let mut items = Vec::with_capacity(n.max(0) as usize);
            for _ in 0..n { items.push(read_response(r)?); }
            Ok(RespVal::Array(Some(items)))
        }
        // RESP3 tags we don't fully support — degrade to a printable form so the
        // user at least sees the payload.
        "%" | "~" | "#" | "," | "_" | ">" => Ok(RespVal::Simple(format!("[RESP3:{}{}]", tag, rest))),
        _ => Ok(RespVal::Simple(header.to_string())),
    }
}

/// Render a response for human display. `pretty` adds redis-cli style indices for arrays.
fn format_response(v: &RespVal, pretty: bool) -> String {
    match v {
        RespVal::Simple(s) => s.clone(),
        RespVal::Error(e) => format!("(error) {}", e),
        RespVal::Int(i) => format!("(integer) {}", i),
        RespVal::Bulk(None) => "(nil)".to_string(),
        RespVal::Bulk(Some(b)) => {
            // Show as quoted string if it's valid UTF-8, else as hex.
            match std::str::from_utf8(b) {
                Ok(s) => format!("\"{}\"", s),
                Err(_) => format!("({} bytes binary)", b.len()),
            }
        }
        RespVal::Array(None) => "(nil)".to_string(),
        RespVal::Array(Some(items)) if items.is_empty() => "(empty array)".to_string(),
        RespVal::Array(Some(items)) if !pretty => {
            items.iter()
                .map(|i| format_response(i, false))
                .collect::<Vec<_>>()
                .join("\n")
        }
        RespVal::Array(Some(items)) => {
            let width = items.len().to_string().len();
            items.iter().enumerate()
                .map(|(i, v)| {
                    let body = format_response(v, true);
                    // Indent multi-line array elements.
                    let body = body.replace('\n', "\n   ");
                    format!("{:>w$}) {}", i + 1, body, w = width)
                })
                .collect::<Vec<_>>()
                .join("\n")
        }
    }
}
