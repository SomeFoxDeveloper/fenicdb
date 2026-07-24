//! Optional compression for FenicDB values
//! Uses LZ4 compression which is optimized for speed
//! Supports adaptive compression that scales with storage usage

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};

/// Compression statistics
static BYTES_ORIGINAL: AtomicU64 = AtomicU64::new(0);
static BYTES_COMPRESSED: AtomicU64 = AtomicU64::new(0);
static COMPRESSION_COUNT: AtomicU64 = AtomicU64::new(0);
static DECOMPRESSION_COUNT: AtomicU64 = AtomicU64::new(0);
static COMPRESSION_TIME_NS: AtomicU64 = AtomicU64::new(0);
static DECOMPRESSION_TIME_NS: AtomicU64 = AtomicU64::new(0);

/// Adaptive compression level (1-9, auto-adjusted)
static ADAPTIVE_LEVEL: AtomicU8 = AtomicU8::new(1);

/// Compression stats struct for easier API
#[derive(Clone, Debug)]
pub struct CompressionStats {
    pub bytes_original: u64,
    pub bytes_compressed: u64,
    pub bytes_saved: u64,
    pub compression_count: u64,
    pub decompression_count: u64,
    pub ratio: f64,
    pub avg_compress_time_us: f64,
    pub avg_decompress_time_us: f64,
    pub total_compress_time_us: u64,
    pub total_decompress_time_us: u64,
    pub adaptive_level: u8,
}

/// Get compression statistics
pub fn get_compression_stats() -> (u64, u64, u64, u64, f64) {
    let original = BYTES_ORIGINAL.load(Ordering::Relaxed);
    let compressed = BYTES_COMPRESSED.load(Ordering::Relaxed);
    let comp_count = COMPRESSION_COUNT.load(Ordering::Relaxed);
    let decomp_count = DECOMPRESSION_COUNT.load(Ordering::Relaxed);
    let ratio = if compressed > 0 { 
        (1.0 - (compressed as f64 / original as f64)) * 100.0 
    } else { 
        0.0 
    };
    (original, compressed, comp_count, decomp_count, ratio)
}

/// Get full compression stats including timing
pub fn get_full_compression_stats() -> CompressionStats {
    let original = BYTES_ORIGINAL.load(Ordering::Relaxed);
    let compressed = BYTES_COMPRESSED.load(Ordering::Relaxed);
    let comp_count = COMPRESSION_COUNT.load(Ordering::Relaxed);
    let decomp_count = DECOMPRESSION_COUNT.load(Ordering::Relaxed);
    let comp_time_ns = COMPRESSION_TIME_NS.load(Ordering::Relaxed);
    let decomp_time_ns = DECOMPRESSION_TIME_NS.load(Ordering::Relaxed);
    
    let ratio = if compressed > 0 && original > 0 { 
        (1.0 - (compressed as f64 / original as f64)) * 100.0 
    } else { 
        0.0 
    };
    
    let avg_compress_us = if comp_count > 0 { 
        (comp_time_ns as f64 / comp_count as f64) / 1000.0 
    } else { 
        0.0 
    };
    
    let avg_decompress_us = if decomp_count > 0 { 
        (decomp_time_ns as f64 / decomp_count as f64) / 1000.0 
    } else { 
        0.0 
    };
    
    CompressionStats {
        bytes_original: original,
        bytes_compressed: compressed,
        bytes_saved: if original > compressed { original - compressed } else { 0 },
        compression_count: comp_count,
        decompression_count: decomp_count,
        ratio,
        avg_compress_time_us: avg_compress_us,
        avg_decompress_time_us: avg_decompress_us,
        total_compress_time_us: comp_time_ns / 1000,
        total_decompress_time_us: decomp_time_ns / 1000,
        adaptive_level: ADAPTIVE_LEVEL.load(Ordering::Relaxed),
    }
}

/// Record compression stats with timing
fn record_compression(original_size: usize, compressed_size: usize, time_ns: u64) {
    BYTES_ORIGINAL.fetch_add(original_size as u64, Ordering::Relaxed);
    BYTES_COMPRESSED.fetch_add(compressed_size as u64, Ordering::Relaxed);
    COMPRESSION_COUNT.fetch_add(1, Ordering::Relaxed);
    COMPRESSION_TIME_NS.fetch_add(time_ns, Ordering::Relaxed);
}

/// Record decompression with timing
fn record_decompression(time_ns: u64) {
    DECOMPRESSION_COUNT.fetch_add(1, Ordering::Relaxed);
    DECOMPRESSION_TIME_NS.fetch_add(time_ns, Ordering::Relaxed);
}

/// Check if compression is enabled via environment
pub fn is_compression_enabled() -> bool {
    std::env::var("FENICDB_COMPRESSION").map(|v| v == "1" || v.to_lowercase() == "true").unwrap_or(false)
        || is_adaptive_memory_enabled()
        || is_storage_compactor_enabled()
}

/// Check if adaptive MEMORY compression is enabled (RAM-based)
pub fn is_adaptive_memory_enabled() -> bool {
    std::env::var("FENICDB_ADAPTIVE_MEMORY").map(|v| v == "1" || v.to_lowercase() == "true").unwrap_or(false)
}

/// Check if storage compactor is enabled (disk-based)
pub fn is_storage_compactor_enabled() -> bool {
    std::env::var("FENICDB_STORAGE_COMPACTOR").map(|v| v == "1" || v.to_lowercase() == "true").unwrap_or(false)
}

/// Backwards compatibility alias
pub fn is_adaptive_compression_enabled() -> bool {
    is_adaptive_memory_enabled() || is_storage_compactor_enabled()
}

/// Get minimum size for compression (don't compress small values)
pub fn get_min_compress_size() -> usize {
    std::env::var("FENICDB_COMPRESSION_MIN_SIZE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(256)  // Default: only compress values >= 256 bytes
}

/// Get current compression level (1-9)
/// In adaptive mode, this is automatically adjusted based on storage usage
pub fn get_compression_level() -> u8 {
    if is_adaptive_memory_enabled() || is_storage_compactor_enabled() {
        ADAPTIVE_LEVEL.load(Ordering::Relaxed)
    } else {
        std::env::var("FENICDB_COMPRESSION_LEVEL")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(1)  // Default: fastest compression
    }
}

/// Set the adaptive compression level (called by storage monitor)
pub fn set_adaptive_level(level: u8) {
    let clamped = level.clamp(1, 9);
    let old = ADAPTIVE_LEVEL.swap(clamped, Ordering::Relaxed);
    if old != clamped {
        log::info!("ðŸ—œï¸ Compression level adjusted: {} -> {} ({})", 
            old, clamped, 
            if is_storage_compactor_enabled() { "Storage Compactor" } else { "Memory Adaptive" });
    }
}

/// Get the current adaptive compression level
pub fn get_adaptive_level() -> u8 {
    ADAPTIVE_LEVEL.load(Ordering::Relaxed)
}

/// Adaptive compression thresholds
/// Maps usage percentage to compression level:
/// - 0-50%:  Level 1 (fastest, minimal compression)
/// - 50-60%: Level 2
/// - 60-70%: Level 3
/// - 70-75%: Level 4
/// - 75-80%: Level 5
/// - 80-85%: Level 6
/// - 85-90%: Level 7
/// - 90-95%: Level 8
/// - 95%+:   Level 9 (maximum compression)
pub fn calculate_adaptive_level(usage_percent: f64) -> u8 {
    if usage_percent >= 95.0 { 9 }      // max compression
    else if usage_percent >= 90.0 { 8 }
    else if usage_percent >= 85.0 { 7 }
    else if usage_percent >= 80.0 { 6 }
    else if usage_percent >= 75.0 { 5 }
    else if usage_percent >= 70.0 { 4 }
    else if usage_percent >= 60.0 { 3 }
    else if usage_percent >= 50.0 { 2 }
    else { 1 }
}

/// Update compression based on MEMORY usage
pub fn update_memory_compression() {
    if !is_adaptive_memory_enabled() { return; }
    let usage = get_memory_usage_percent();
    let new_level = calculate_adaptive_level(usage);
    set_adaptive_level(new_level);
}

/// Update compression based on disk usage (storage compactor)
pub fn update_storage_compactor() {
    if !is_storage_compactor_enabled() { return; }
    let usage = get_disk_usage_percent();
    let new_level = calculate_adaptive_level(usage);
    set_adaptive_level(new_level);
}

/// Legacy function for backwards compatibility
pub fn update_adaptive_compression(usage_percent: f64) {
    if !is_adaptive_compression_enabled() { return; }
    let new_level = calculate_adaptive_level(usage_percent);
    set_adaptive_level(new_level);
}

/// Get MEMORY usage percentage
pub fn get_memory_usage_percent() -> f64 {
    if let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo") {
        let mut total: u64 = 0;
        let mut available: u64 = 0;
        for line in meminfo.lines() {
            if line.starts_with("MemTotal:") {
                total = line.split_whitespace().nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
            } else if line.starts_with("MemAvailable:") {
                available = line.split_whitespace().nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
            }
        }
        if total > 0 {
            return ((total - available) as f64 / total as f64) * 100.0;
        }
    }
    0.0
}

/// Get DISK usage percentage for the data directory
pub fn get_disk_usage_percent() -> f64 {
    let data_dir = std::env::var("FENICDB_DATA_DIR").unwrap_or_else(|_| "./data".to_string());
    
    // Use statvfs to get disk usage
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::mem::MaybeUninit;
        
        if let Ok(path) = CString::new(data_dir.as_bytes()) {
            unsafe {
                let mut stat: MaybeUninit<libc::statvfs> = MaybeUninit::uninit();
                if libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) == 0 {
                    let stat = stat.assume_init();
                    let total = stat.f_blocks as f64 * stat.f_frsize as f64;
                    let available = stat.f_bavail as f64 * stat.f_frsize as f64;
                    if total > 0.0 {
                        return ((total - available) / total) * 100.0;
                    }
                }
            }
        }
    }
    
    // Fallback: try parsing df output
    if let Ok(output) = std::process::Command::new("df")
        .args(["--output=pcent", &data_dir])
        .output()
    {
        if let Ok(stdout) = String::from_utf8(output.stdout) {
            for line in stdout.lines().skip(1) {
                if let Some(pct) = line.trim().strip_suffix('%') {
                    if let Ok(usage) = pct.trim().parse::<f64>() {
                        return usage;
                    }
                }
            }
        }
    }
    
    0.0
}

/// Legacy alias
pub fn get_storage_usage_percent() -> f64 {
    if is_storage_compactor_enabled() {
        get_disk_usage_percent()
    } else {
        get_memory_usage_percent()
    }
}

/// Magic bytes to identify compressed data
const COMPRESSION_MAGIC: [u8; 2] = [0xFE, 0x4C];  // "FE" + "L" for FenicDB LZ4

/// Compress data if compression is enabled and data is large enough
#[inline]
pub fn maybe_compress(data: &[u8]) -> Vec<u8> {
    if !is_compression_enabled() || data.len() < get_min_compress_size() {
        return data.to_vec();
    }
    
    let start = std::time::Instant::now();
    let result = compress_inner(data);
    let elapsed_ns = start.elapsed().as_nanos() as u64;
    
    // Record stats if compression happened
    if result.len() < data.len() {
        record_compression(data.len(), result.len(), elapsed_ns);
    }
    result
}

/// Decompress data if it was compressed
#[inline]
pub fn maybe_decompress(data: &[u8]) -> Vec<u8> {
    if data.len() >= 2 && data[0] == COMPRESSION_MAGIC[0] && data[1] == COMPRESSION_MAGIC[1] {
        let start = std::time::Instant::now();
        let result = decompress_inner(data);
        let elapsed_ns = start.elapsed().as_nanos() as u64;
        record_decompression(elapsed_ns);
        result
    } else {
        data.to_vec()
    }
}

/// Compress using LZ4
fn compress_inner(data: &[u8]) -> Vec<u8> {
    // Use LZ4 block compression
    // Format: [MAGIC][ORIGINAL_LEN:u32][COMPRESSED_DATA]
    match lz4::block::compress(data, None, false) {
        Ok(compressed_data) => {
            let mut result = Vec::with_capacity(compressed_data.len() + 6);
            result.extend_from_slice(&COMPRESSION_MAGIC);
            result.extend_from_slice(&(data.len() as u32).to_le_bytes());
            result.extend_from_slice(&compressed_data);
            
            // Only return compressed if it's actually smaller (including overhead)
            if result.len() < data.len() {
                result
            } else {
                data.to_vec()
            }
        }
        Err(_) => data.to_vec(), // Fallback to uncompressed on error
    }
}

/// Decompress LZ4 data
fn decompress_inner(data: &[u8]) -> Vec<u8> {
    if data.len() < 6 {
        return data.to_vec();
    }
    
    // Skip magic, read original length
    let original_len = u32::from_le_bytes([data[2], data[3], data[4], data[5]]) as usize;
    let compressed_slice = &data[6..];
    
    match lz4::block::decompress(compressed_slice, Some(original_len as i32)) {
        Ok(decompressed) => decompressed,
        Err(_) => data.to_vec(), // Return original if decompression fails
    }
}

/// Compressor instance for per-connection use
pub struct Compressor {
    enabled: bool,
    min_size: usize,
}

impl Compressor {
    pub fn new() -> Self {
        Self {
            enabled: is_compression_enabled(),
            min_size: get_min_compress_size(),
        }
    }
    
    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }
    
    #[inline]
    pub fn compress(&self, data: &[u8]) -> Vec<u8> {
        if !self.enabled || data.len() < self.min_size {
            return data.to_vec();
        }
        maybe_compress(data)
    }
    
    #[inline]
    pub fn decompress(&self, data: &[u8]) -> Vec<u8> {
        maybe_decompress(data)
    }
}

impl Default for Compressor {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_compress_decompress() {
        let data = b"AAAAAAAAAAAAAAAAAAAAAHELLO WORLDDDDDDDDDDDDDDDDDDDDD".to_vec();
        let compressed = compress_inner(&data);
        println!("Original: {} bytes, Compressed: {} bytes", data.len(), compressed.len());
        
        let decompressed = decompress_inner(&compressed);
        assert_eq!(data, decompressed);
    }
    
    #[test]
    fn test_small_data_not_compressed() {
        let compressor = Compressor { enabled: true, min_size: 256 };
        let small_data = b"hello".to_vec();
        let result = compressor.compress(&small_data);
        assert_eq!(result, small_data);  // Should not compress small data
    }
}

