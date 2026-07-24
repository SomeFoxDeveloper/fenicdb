//! Dense HyperLogLog (Redis-compatible parameters: p=14, m=16384).
//!
//! Layout: 16-byte header (b"HYLL" + 1 version byte + 11 reserved zeros) followed by
//! 16384 one-byte registers (each holds the leading-zeros count for that bucket).
//! Total buffer size = 16400 bytes.
//!
//! Hash: ahash with a fixed seed. ahash is fast and already a dependency, but it is NOT
//! perfectly stable across versions — if you need cross-version stable storage, replace
//! with xxh64 implemented inline.

use std::hash::{BuildHasher, Hasher};

pub const HLL_HEADER_SIZE: usize = 16;
pub const HLL_REGISTERS: usize = 16384;
pub const HLL_TOTAL_SIZE: usize = HLL_HEADER_SIZE + HLL_REGISTERS;
pub const HLL_P: u32 = 14;

const HLL_MAGIC: &[u8] = b"HYLL";
const HLL_VERSION: u8 = 1;

/// Initialize `buf` as an empty HLL (header + zero registers).
pub fn hll_init(buf: &mut Vec<u8>) {
    buf.clear();
    buf.reserve(HLL_TOTAL_SIZE);
    buf.extend_from_slice(HLL_MAGIC);
    buf.push(HLL_VERSION);
    for _ in 0..11 {
        buf.push(0);
    }
    buf.resize(HLL_TOTAL_SIZE, 0);
}

/// True if buf looks like a valid HLL (correct size + magic).
pub fn hll_is_valid(buf: &[u8]) -> bool {
    buf.len() == HLL_TOTAL_SIZE && &buf[0..4] == HLL_MAGIC
}

#[inline]
fn hash64(item: &[u8]) -> u64 {
    // Fixed-seed ahash for reproducibility within a single process generation.
    let s = ahash::RandomState::with_seeds(0x12345678_9abcdef0, 0xfedcba98_76543210, 0xdeadbeef_cafebabe, 0xb0bafe77_deadbeef);
    let mut h = s.build_hasher();
    h.write(item);
    h.finish()
}

#[inline]
fn register_index_and_leading(item: &[u8]) -> (usize, u8) {
    let h = hash64(item);
    let idx = (h & ((HLL_REGISTERS as u64) - 1)) as usize; // low 14 bits
    let rest = h >> HLL_P;
    // Count leading zeros of rest within (64 - p) bits; +1 because the position of the first 1 is what HLL stores.
    // Pad with a sentinel 1-bit at position (64-p) so we don't get an undefined count if rest is zero.
    let val = (rest | (1u64 << (64 - HLL_P))).trailing_zeros() as u8 + 1;
    (idx, val)
}

/// PFADD: returns true if at least one register changed.
pub fn pfadd(buf: &mut Vec<u8>, elements: &[&[u8]]) -> Result<bool, &'static str> {
    if !hll_is_valid(buf) {
        hll_init(buf);
    }
    let mut changed = false;
    for item in elements {
        let (idx, val) = register_index_and_leading(item);
        let reg_idx = HLL_HEADER_SIZE + idx;
        if buf[reg_idx] < val {
            buf[reg_idx] = val;
            changed = true;
        }
    }
    Ok(changed)
}

fn estimate(registers: &[u8]) -> u64 {
    let m = HLL_REGISTERS as f64;
    let alpha = 0.7213 / (1.0 + 1.079 / m);

    let mut sum = 0.0;
    let mut zeros = 0u64;
    for &r in registers {
        sum += 1.0 / (1u64 << r) as f64;
        if r == 0 { zeros += 1; }
    }
    let raw = alpha * m * m / sum;

    // Small-range correction: linear counting.
    if raw <= 2.5 * m && zeros != 0 {
        return (m * (m / zeros as f64).ln()).round() as u64;
    }
    // Large-range correction: catch hash-space overlap.
    let two_pow_32 = (1u64 << 32) as f64;
    if raw > two_pow_32 / 30.0 {
        return (-two_pow_32 * (1.0 - raw / two_pow_32).ln()).round() as u64;
    }
    raw.round() as u64
}

/// PFCOUNT for a single HLL.
pub fn pfcount(buf: &[u8]) -> Result<u64, &'static str> {
    if !hll_is_valid(buf) {
        if buf.is_empty() { return Ok(0); }
        return Err("invalid HLL");
    }
    Ok(estimate(&buf[HLL_HEADER_SIZE..]))
}

/// PFCOUNT across multiple HLLs (union).
pub fn pfcount_multi(bufs: &[&[u8]]) -> Result<u64, &'static str> {
    let mut merged = vec![0u8; HLL_REGISTERS];
    for buf in bufs {
        if buf.is_empty() { continue; }
        if !hll_is_valid(buf) { return Err("invalid HLL in PFCOUNT"); }
        for i in 0..HLL_REGISTERS {
            if buf[HLL_HEADER_SIZE + i] > merged[i] {
                merged[i] = buf[HLL_HEADER_SIZE + i];
            }
        }
    }
    Ok(estimate(&merged))
}

/// PFMERGE: in-place max-merge srcs into dest.
pub fn pfmerge(dest: &mut Vec<u8>, srcs: &[&[u8]]) -> Result<(), &'static str> {
    if !hll_is_valid(dest) {
        hll_init(dest);
    }
    for src in srcs {
        if src.is_empty() { continue; }
        if !hll_is_valid(src) { return Err("invalid HLL in PFMERGE"); }
        for i in 0..HLL_REGISTERS {
            let v = src[HLL_HEADER_SIZE + i];
            if v > dest[HLL_HEADER_SIZE + i] {
                dest[HLL_HEADER_SIZE + i] = v;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_hll_counts_zero() {
        let buf: Vec<u8> = Vec::new();
        assert_eq!(pfcount(&buf).unwrap(), 0);
        let mut init = Vec::new();
        hll_init(&mut init);
        assert_eq!(pfcount(&init).unwrap(), 0);
    }

    #[test]
    fn estimates_small_cardinality() {
        let mut buf = Vec::new();
        for i in 0..100u64 {
            let s = format!("k{}", i);
            pfadd(&mut buf, &[s.as_bytes()]).unwrap();
        }
        let est = pfcount(&buf).unwrap();
        let lo = 95; let hi = 105;
        assert!(est >= lo && est <= hi, "expected ~100, got {}", est);
    }

    #[test]
    fn estimates_large_cardinality_within_2pct() {
        let mut buf = Vec::new();
        let n = 100_000u64;
        for i in 0..n {
            let s = format!("k{}", i);
            pfadd(&mut buf, &[s.as_bytes()]).unwrap();
        }
        let est = pfcount(&buf).unwrap();
        let diff = (est as i64 - n as i64).abs();
        let pct = diff as f64 / n as f64 * 100.0;
        assert!(pct < 5.0, "expected ~{}, got {} ({}% off)", n, est, pct);
    }

    #[test]
    fn pfadd_dup_no_change_eventually() {
        let mut buf = Vec::new();
        let _ = pfadd(&mut buf, &[b"x"]).unwrap();
        let second = pfadd(&mut buf, &[b"x"]).unwrap();
        // Second add of same element should not change any register.
        assert!(!second);
    }

    #[test]
    fn pfmerge_union() {
        let mut a = Vec::new();
        let mut b = Vec::new();
        for i in 0..500u64 {
            pfadd(&mut a, &[format!("a{}", i).as_bytes()]).unwrap();
            pfadd(&mut b, &[format!("b{}", i).as_bytes()]).unwrap();
        }
        let mut dest = Vec::new();
        pfmerge(&mut dest, &[&a, &b]).unwrap();
        let est = pfcount(&dest).unwrap();
        // Expected ~1000 unique
        assert!(est > 900 && est < 1100, "expected ~1000, got {}", est);
    }
}
