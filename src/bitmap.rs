//! Redis-compatible bitmap operations on byte buffers.
//!
//! All ops treat the buffer as a big-endian bit stream — bit 0 is the MSB of byte 0.
//! Pure functions; the caller fetches/creates the StorageEntry::String and passes the inner Vec.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitOp {
    And,
    Or,
    Xor,
    Not,
}

/// Set the bit at `offset` to `value` (0 or 1). Grows `buf` with zero bytes if needed.
/// Returns the previous bit value.
pub fn setbit(buf: &mut Vec<u8>, offset: u64, value: u8) -> u8 {
    let byte_idx = (offset / 8) as usize;
    let bit_idx = 7 - (offset % 8) as u8; // MSB first
    if byte_idx >= buf.len() {
        buf.resize(byte_idx + 1, 0);
    }
    let prev = (buf[byte_idx] >> bit_idx) & 1;
    if value & 1 == 1 {
        buf[byte_idx] |= 1 << bit_idx;
    } else {
        buf[byte_idx] &= !(1 << bit_idx);
    }
    prev
}

/// Get the bit at `offset`. Returns 0 if past end-of-buffer.
pub fn getbit(buf: &[u8], offset: u64) -> u8 {
    let byte_idx = (offset / 8) as usize;
    if byte_idx >= buf.len() {
        return 0;
    }
    let bit_idx = 7 - (offset % 8) as u8;
    (buf[byte_idx] >> bit_idx) & 1
}

/// Resolve a Redis-style range index (negative = from end) into [0, len) clamped.
/// Returns (start, end_inclusive) as raw byte indices, or None for empty result.
fn resolve_byte_range(len: usize, start: i64, end: i64) -> Option<(usize, usize)> {
    if len == 0 { return None; }
    let s = if start < 0 { (len as i64 + start).max(0) as usize } else { (start as usize).min(len.saturating_sub(1)) };
    let e = if end < 0 { (len as i64 + end).max(0) as usize } else { (end as usize).min(len.saturating_sub(1)) };
    if s > e { return None; }
    Some((s, e))
}

fn resolve_bit_range(len_bytes: usize, start: i64, end: i64) -> Option<(u64, u64)> {
    let total_bits = (len_bytes as u64) * 8;
    if total_bits == 0 { return None; }
    let s = if start < 0 { (total_bits as i64 + start).max(0) as u64 } else { (start as u64).min(total_bits - 1) };
    let e = if end < 0 { (total_bits as i64 + end).max(0) as u64 } else { (end as u64).min(total_bits - 1) };
    if s > e { return None; }
    Some((s, e))
}

/// Count set bits. If start/end are both None, counts the whole buffer.
/// `bit_range=true` interprets indices as bit positions instead of byte positions.
pub fn bitcount(buf: &[u8], start: Option<i64>, end: Option<i64>, bit_range: bool) -> i64 {
    if buf.is_empty() { return 0; }
    let (start, end) = match (start, end) {
        (None, None) => return buf.iter().map(|b| b.count_ones() as i64).sum(),
        (Some(s), Some(e)) => (s, e),
        (Some(s), None) => (s, (buf.len() as i64) - 1),
        (None, Some(e)) => (0, e),
    };
    if bit_range {
        let Some((sb, eb)) = resolve_bit_range(buf.len(), start, end) else { return 0; };
        let mut count = 0i64;
        for bit in sb..=eb {
            count += getbit(buf, bit) as i64;
        }
        count
    } else {
        let Some((s, e)) = resolve_byte_range(buf.len(), start, end) else { return 0; };
        buf[s..=e].iter().map(|b| b.count_ones() as i64).sum()
    }
}

/// Apply a BitOp across sources. AND/OR/XOR pad shorter sources with zeros to max length.
/// NOT requires exactly one source.
pub fn bitop(op: BitOp, srcs: &[&[u8]]) -> Result<Vec<u8>, &'static str> {
    match op {
        BitOp::Not => {
            if srcs.len() != 1 {
                return Err("BITOP NOT requires exactly one source");
            }
            Ok(srcs[0].iter().map(|b| !b).collect())
        }
        _ => {
            if srcs.is_empty() {
                return Err("BITOP requires at least one source");
            }
            let max_len = srcs.iter().map(|s| s.len()).max().unwrap_or(0);
            let init: u8 = if matches!(op, BitOp::And) { 0xFF } else { 0x00 };
            let mut out = vec![init; max_len];
            // For the first source, take it as-is (AND with 0xFF == self, OR with 0 == self).
            for (i, src) in srcs.iter().enumerate() {
                if i == 0 {
                    out[..src.len()].copy_from_slice(src);
                    // Pad with zeros if shorter (already zero, except for AND which used 0xFF init).
                    if matches!(op, BitOp::And) {
                        for j in src.len()..max_len {
                            out[j] = 0; // AND with zero-padded shorter input zeros the rest.
                        }
                    }
                    continue;
                }
                for j in 0..max_len {
                    let b = if j < src.len() { src[j] } else { 0 };
                    out[j] = match op {
                        BitOp::And => out[j] & b,
                        BitOp::Or => out[j] | b,
                        BitOp::Xor => out[j] ^ b,
                        BitOp::Not => unreachable!(),
                    };
                }
            }
            Ok(out)
        }
    }
}

/// Find first bit equal to `bit` (0 or 1). `start` and `end` are byte indices.
/// Redis quirk: if searching for 0 and the whole range is all-1s AND no explicit `end` given,
/// returns the bit position just past the end (i.e. the implicit-zero clear bit). If `end`
/// was explicitly given and the range is all-1s, returns -1.
pub fn bitpos(buf: &[u8], bit: u8, start: Option<i64>, end: Option<i64>) -> i64 {
    if buf.is_empty() {
        return if bit == 0 { 0 } else { -1 };
    }
    let explicit_end = end.is_some();
    let s_i64 = start.unwrap_or(0);
    let e_i64 = end.unwrap_or(buf.len() as i64 - 1);
    let Some((s, e)) = resolve_byte_range(buf.len(), s_i64, e_i64) else { return -1; };

    for byte_idx in s..=e {
        let byte = buf[byte_idx];
        let target_match = if bit == 1 { byte != 0 } else { byte != 0xFF };
        if target_match {
            for k in 0..8u32 {
                let mask = 1u8 << (7 - k);
                let actual = if byte & mask != 0 { 1 } else { 0 };
                if actual == bit {
                    return (byte_idx as i64) * 8 + k as i64;
                }
            }
        }
    }
    // Range exhausted without finding the target bit.
    if bit == 0 && !explicit_end {
        // All-1s with no explicit end → first implicit 0 is just past the buffer.
        ((e + 1) as i64) * 8
    } else {
        -1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setbit_grows_and_returns_prior() {
        let mut buf = vec![];
        assert_eq!(setbit(&mut buf, 7, 1), 0);
        assert_eq!(buf, vec![0b0000_0001]);
        assert_eq!(setbit(&mut buf, 7, 1), 1);
        assert_eq!(setbit(&mut buf, 7, 0), 1);
        assert_eq!(buf[0], 0);
        // Grow
        assert_eq!(setbit(&mut buf, 15, 1), 0);
        assert_eq!(buf.len(), 2);
        assert_eq!(buf[1], 1);
        // Bit 0 is MSB
        assert_eq!(setbit(&mut buf, 0, 1), 0);
        assert_eq!(buf[0], 0b1000_0000);
    }

    #[test]
    fn getbit_past_end_is_zero() {
        let buf = vec![0xFF];
        assert_eq!(getbit(&buf, 7), 1);
        assert_eq!(getbit(&buf, 8), 0);
        assert_eq!(getbit(&buf, 100), 0);
    }

    #[test]
    fn bitcount_basic_and_ranges() {
        let buf = vec![0xFF, 0xF0, 0x00];
        assert_eq!(bitcount(&buf, None, None, false), 12); // 8 + 4 + 0
        assert_eq!(bitcount(&buf, Some(0), Some(0), false), 8);
        assert_eq!(bitcount(&buf, Some(1), Some(1), false), 4);
        assert_eq!(bitcount(&buf, Some(-1), Some(-1), false), 0);
        // Bit range
        assert_eq!(bitcount(&buf, Some(0), Some(7), true), 8);
        assert_eq!(bitcount(&buf, Some(8), Some(11), true), 4);
    }

    #[test]
    fn bitop_and_or_xor() {
        let a = vec![0xF0];
        let b = vec![0x0F];
        let ra: Vec<&[u8]> = vec![&a, &b];
        assert_eq!(bitop(BitOp::And, &ra).unwrap(), vec![0x00]);
        assert_eq!(bitop(BitOp::Or, &ra).unwrap(), vec![0xFF]);
        assert_eq!(bitop(BitOp::Xor, &ra).unwrap(), vec![0xFF]);
        // Different lengths
        let c = vec![0xFF, 0xFF];
        let rc: Vec<&[u8]> = vec![&c, &a];
        assert_eq!(bitop(BitOp::And, &rc).unwrap(), vec![0xF0, 0x00]);
        assert_eq!(bitop(BitOp::Or, &rc).unwrap(), vec![0xFF, 0xFF]);
        assert_eq!(bitop(BitOp::Xor, &rc).unwrap(), vec![0x0F, 0xFF]);
    }

    #[test]
    fn bitop_not() {
        let a = vec![0xF0, 0x0F];
        let ra: Vec<&[u8]> = vec![&a];
        assert_eq!(bitop(BitOp::Not, &ra).unwrap(), vec![0x0F, 0xF0]);
    }

    #[test]
    fn bitpos_finds_first_one_and_zero() {
        let buf = vec![0x00, 0xF0];
        assert_eq!(bitpos(&buf, 1, None, None), 8); // first 1 at bit 8
        assert_eq!(bitpos(&buf, 0, None, None), 0);
        // All-1s, no explicit end → first implicit zero
        let buf2 = vec![0xFF];
        assert_eq!(bitpos(&buf2, 0, None, None), 8);
        // All-1s, explicit end → -1
        assert_eq!(bitpos(&buf2, 0, Some(0), Some(0)), -1);
    }
}
