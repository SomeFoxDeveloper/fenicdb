//! Rate Limiter for brute force protection
//! 
//! SECURITY FEATURES:
//! - SQLite persistence (survives restart)
//! - Exponential backoff (5s → 30s → 2min → 5min → 30min)
//! - Per-IP tracking with automatic cleanup

use std::collections::HashMap;
use std::net::IpAddr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use log::{info, warn};

/// Exponential backoff durations (in seconds)
const BACKOFF_LEVELS: [u64; 5] = [5, 30, 120, 300, 1800];  // 5s, 30s, 2min, 5min, 30min

/// Rate limiter configuration
pub struct RateLimiter {
    /// Max failed attempts before lockout
    max_attempts: u32,
    /// Window for counting attempts
    window_duration: Duration,
    /// Track attempts per IP: (attempts, first_attempt_time, lockout_level, locked_until)
    attempts: HashMap<IpAddr, AttemptInfo>,
    /// Is rate limiting enabled?
    enabled: bool,
    /// SQLite connection for persistence
    db_path: String,
}

/// Information about failed attempts for an IP
#[derive(Debug, Clone)]
struct AttemptInfo {
    /// Number of failed attempts in current window
    attempts: u32,
    /// When the first attempt in this window occurred
    first_attempt: Instant,
    /// Current backoff level (0-4)
    backoff_level: usize,
    /// When the lockout ends (None = not locked)
    locked_until: Option<Instant>,
    /// Timestamp for persistence
    locked_until_unix: Option<u64>,
}

impl AttemptInfo {
    fn new() -> Self {
        Self {
            attempts: 0,
            first_attempt: Instant::now(),
            backoff_level: 0,
            locked_until: None,
            locked_until_unix: None,
        }
    }
}

impl RateLimiter {
    /// Create from environment variables:
    /// - FENICDB_RATE_LIMIT_ENABLED: true/false (default: true)
    /// - FENICDB_RATE_LIMIT_MAX_ATTEMPTS: number (default: 5)
    /// - FENICDB_RATE_LIMIT_WINDOW_SECS: seconds (default: 60)
    pub fn new() -> Self {
        let enabled = std::env::var("FENICDB_RATE_LIMIT_ENABLED")
            .map(|v| v != "0" && v.to_lowercase() != "false")
            .unwrap_or(true);
        
        let max_attempts = std::env::var("FENICDB_RATE_LIMIT_MAX_ATTEMPTS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(5);
        
        let window_secs = std::env::var("FENICDB_RATE_LIMIT_WINDOW_SECS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(60);
        
        let db_path = std::env::var("FENICDB_RATE_LIMIT_DB")
            .unwrap_or_else(|_| "./data/ratelimit.db".to_string());
        
        let mut limiter = Self {
            max_attempts,
            window_duration: Duration::from_secs(window_secs),
            attempts: HashMap::new(),
            enabled,
            db_path,
        };
        
        if enabled {
            info!("Rate limiting: {} attempts per {}s, exponential backoff", 
                max_attempts, window_secs);
            limiter.load_persistent_state();
        } else {
            info!("Rate limiting: DISABLED");
        }
        
        limiter
    }
    
    /// Load persistent lockout state from SQLite
    fn load_persistent_state(&mut self) {
        // Create data directory if needed
        if let Some(parent) = std::path::Path::new(&self.db_path).parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        
        let conn = match rusqlite::Connection::open(&self.db_path) {
            Ok(c) => c,
            Err(e) => {
                warn!("Rate limiter: Could not open DB: {}", e);
                return;
            }
        };
        
        // Create table if not exists
        if let Err(e) = conn.execute(
            "CREATE TABLE IF NOT EXISTS lockouts (
                ip TEXT PRIMARY KEY,
                backoff_level INTEGER NOT NULL,
                locked_until INTEGER NOT NULL
            )",
            [],
        ) {
            warn!("Rate limiter: Could not create table: {}", e);
            return;
        }
        
        // Load active lockouts
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        
        let mut stmt = match conn.prepare("SELECT ip, backoff_level, locked_until FROM lockouts WHERE locked_until > ?") {
            Ok(s) => s,
            Err(_) => return,
        };
        
        let rows = match stmt.query_map([now as i64], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)? as usize,
                row.get::<_, i64>(2)? as u64,
            ))
        }) {
            Ok(r) => r,
            Err(_) => return,
        };
        
        let mut loaded = 0;
        for row in rows.flatten() {
            if let Ok(ip) = row.0.parse::<IpAddr>() {
                let remaining_secs = row.2.saturating_sub(now);
                if remaining_secs > 0 {
                    let info = AttemptInfo {
                        attempts: self.max_attempts,
                        first_attempt: Instant::now(),
                        backoff_level: row.1,
                        locked_until: Some(Instant::now() + Duration::from_secs(remaining_secs)),
                        locked_until_unix: Some(row.2),
                    };
                    self.attempts.insert(ip, info);
                    loaded += 1;
                }
            }
        }
        
        if loaded > 0 {
            info!("Rate limiter: Loaded {} persistent lockouts", loaded);
        }
        
        // Clean up expired entries
        let _ = conn.execute("DELETE FROM lockouts WHERE locked_until <= ?", [now as i64]);
    }
    
    /// Persist a lockout to SQLite
    fn persist_lockout(&self, ip: &IpAddr, info: &AttemptInfo) {
        if let Some(locked_until_unix) = info.locked_until_unix {
            let conn = match rusqlite::Connection::open(&self.db_path) {
                Ok(c) => c,
                Err(_) => return,
            };
            
            let _ = conn.execute(
                "INSERT OR REPLACE INTO lockouts (ip, backoff_level, locked_until) VALUES (?, ?, ?)",
                rusqlite::params![ip.to_string(), info.backoff_level as i64, locked_until_unix as i64],
            );
        }
    }
    
    /// Remove a lockout from persistence
    fn remove_persistent_lockout(&self, ip: &IpAddr) {
        let conn = match rusqlite::Connection::open(&self.db_path) {
            Ok(c) => c,
            Err(_) => return,
        };
        
        let _ = conn.execute("DELETE FROM lockouts WHERE ip = ?", [ip.to_string()]);
    }
    
    /// Check if an IP is currently locked out
    pub fn is_locked(&self, ip: &IpAddr) -> bool {
        if !self.enabled { return false; }
        
        if let Some(info) = self.attempts.get(ip) {
            if let Some(locked_until) = info.locked_until {
                return Instant::now() < locked_until;
            }
        }
        false
    }
    
    /// Record a failed auth attempt. Returns true if now locked out.
    /// Uses exponential backoff for repeated failures.
    pub fn record_failure(&mut self, ip: IpAddr) -> bool {
        if !self.enabled { return false; }
        
        let now = Instant::now();
        let now_unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        
        let entry = self.attempts.entry(ip).or_insert_with(AttemptInfo::new);
        
        // Reset if window expired and not locked
        if now.duration_since(entry.first_attempt) > self.window_duration && entry.locked_until.is_none() {
            entry.attempts = 0;
            entry.first_attempt = now;
        }
        
        entry.attempts += 1;
        
        if entry.attempts >= self.max_attempts {
            // Calculate lockout duration with exponential backoff
            let lockout_secs = BACKOFF_LEVELS[entry.backoff_level.min(BACKOFF_LEVELS.len() - 1)];
            let lockout_duration = Duration::from_secs(lockout_secs);
            
            entry.locked_until = Some(now + lockout_duration);
            entry.locked_until_unix = Some(now_unix + lockout_secs);
            
            // Increase backoff level for next time
            let new_backoff_level = if entry.backoff_level < BACKOFF_LEVELS.len() - 1 {
                entry.backoff_level += 1;
                entry.backoff_level
            } else {
                entry.backoff_level
            };
            
            // Clone data for persistence (to avoid borrow conflict)
            let persist_info = entry.clone();
            
            warn!("Rate limit: {} locked for {}s (level {})", 
                ip, lockout_secs, new_backoff_level);
            
            // Persist to SQLite (after entry borrow is done)
            self.persist_lockout(&ip, &persist_info);
            
            return true;
        }
        
        false
    }
    
    /// Record a successful auth (resets counter but keeps backoff level)
    pub fn record_success(&mut self, ip: &IpAddr) {
        if let Some(info) = self.attempts.get_mut(ip) {
            info.attempts = 0;
            info.locked_until = None;
            info.locked_until_unix = None;
            // Keep backoff_level so repeated offenders still get longer lockouts
        }
        self.remove_persistent_lockout(ip);
    }
    
    /// Get remaining lockout time in seconds
    pub fn lockout_remaining(&self, ip: &IpAddr) -> Option<u64> {
        if let Some(info) = self.attempts.get(ip) {
            if let Some(locked_until) = info.locked_until {
                let now = Instant::now();
                if now < locked_until {
                    return Some((locked_until - now).as_secs());
                }
            }
        }
        None
    }
    
    /// Get current backoff level for an IP (0-4)
    pub fn get_backoff_level(&self, ip: &IpAddr) -> usize {
        self.attempts.get(ip).map(|i| i.backoff_level).unwrap_or(0)
    }
    
    /// Get config for INFO command
    pub fn config_string(&self) -> String {
        if self.enabled {
            format!("{}/{} (exp backoff)", self.max_attempts, self.window_duration.as_secs())
        } else {
            "off".into()
        }
    }
    
    /// Clean up expired entries (call periodically)
    pub fn cleanup(&mut self) {
        let now = Instant::now();
        self.attempts.retain(|_, info| {
            // Keep if locked or has recent activity
            info.locked_until.map(|l| now < l).unwrap_or(false) ||
            now.duration_since(info.first_attempt) < Duration::from_secs(3600)
        });
    }
}

impl Default for RateLimiter {
    fn default() -> Self { Self::new() }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_exponential_backoff() {
        // Use unique paths to avoid test conflicts
        let test_db = "/tmp/test_ratelimit_backoff.db";
        let _ = std::fs::remove_file(test_db); // Clean before test
        
        std::env::set_var("FENICDB_RATE_LIMIT_ENABLED", "true");
        std::env::set_var("FENICDB_RATE_LIMIT_MAX_ATTEMPTS", "3");
        std::env::set_var("FENICDB_RATE_LIMIT_DB", test_db);
        
        let mut limiter = RateLimiter::new();
        let ip: IpAddr = "192.168.99.99".parse().unwrap(); // Unique IP
        
        // First lockout should be 5 seconds
        assert!(!limiter.record_failure(ip), "1st failure shouldn't lock");
        assert!(!limiter.record_failure(ip), "2nd failure shouldn't lock");
        assert!(limiter.record_failure(ip), "3rd failure should lock"); // triggers lockout
        
        assert!(limiter.is_locked(&ip));
        assert_eq!(limiter.get_backoff_level(&ip), 1); // Increased for next time
        
        // Clean up test
        let _ = std::fs::remove_file(test_db);
    }
    
    #[test]
    fn test_success_resets_attempts() {
        std::env::set_var("FENICDB_RATE_LIMIT_ENABLED", "true");
        std::env::set_var("FENICDB_RATE_LIMIT_MAX_ATTEMPTS", "5");
        std::env::set_var("FENICDB_RATE_LIMIT_DB", "/tmp/test_ratelimit2.db");
        
        let mut limiter = RateLimiter::new();
        let ip: IpAddr = "10.0.0.1".parse().unwrap();
        
        limiter.record_failure(ip);
        limiter.record_failure(ip);
        limiter.record_success(&ip);
        
        // Should be back to 0 attempts
        assert!(!limiter.is_locked(&ip));
        
        // Clean up test
        let _ = std::fs::remove_file("/tmp/test_ratelimit2.db");
    }
}
