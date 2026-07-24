# FenicDB

A small learning project: a simple in-memory key/value store written in **Rust**, inspired by Redis.

This is a practice / learning codebase — not a production database.

## What it does

- Basic Redis-style commands (for example `SET` / `GET`)
- Simple save-to-disk support
- Optional TLS
- Small status / dashboard page for testing

## Requirements

- Rust (stable)
- Linux is the main target (Windows may work for building, Linux is recommended for running)

## Quick start

```bash
cargo build --release
./target/release/fenicdb
```

Then connect with `redis-cli` (default port `6379`):

```bash
redis-cli
SET hello world
GET hello
```

## Config

Most settings are environment variables. See `docs/USAGE.md` and `docs/configuration.md` for details.

Example:

```bash
FENICDB_PORT=6379 FENICDB_THREADS=1 ./target/release/fenicdb
```

## Project layout

- `src/` — main code
- `docs/` — usage and setup notes
- `docker/` — Docker files
- `tests/` — test scripts

## Notes

- Some docs mention advanced features that are still being learned / worked on
- Do not commit `.env`, certs, or local binaries

## License

Check the repository for license details.
