//! Audit logging for security events
//! 
//! SECURITY FEATURES:
//! - HMAC-SHA256 signing for tamper detection
//! - Chain signatures (each entry includes prev hash)
//! - Configurable via FENICDB_AUDIT_LOG and FENICDB_AUDIT_SIGNING_KEY

use std::net::IpAddr;
use std::sync::RwLock;
use std::time::SystemTime;
use log::{info, warn};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use zeroize::Zeroize;

type HmacSha256 = Hmac<Sha256>;

/// Security event types
#[derive(Debug, Clone)]
pub enum SecurityEvent {
    AuthSuccess { ip: IpAddr, user: String },
    AuthFailure { ip: IpAddr, user: Option<String>, reason: String },
    RateLimited { ip: IpAddr, attempts: u32 },
    ConnectionRejected { ip: IpAddr, reason: String },
    AclChange { user: String, action: String, target: String },
    TlsHandshakeFailed { ip: IpAddr, error: String },
}

/// Signed audit entry
#[derive(Debug, Clone)]
pub struct SignedAuditEntry {
    pub timestamp: u64,
    pub event_type: String,
    pub severity: String,
    pub ip: Option<String>,
    pub user: Option<String>,
    pub details: String,
    pub prev_hash: String,
    pub signature: String,
}

impl SignedAuditEntry {
    /// Create canonical string for signing
    fn canonical_string(&self) -> String {
        format!(
            "{}|{}|{}|{}|{}|{}|{}",
            self.timestamp,
            self.event_type,
            self.severity,
            self.ip.as_deref().unwrap_or("-"),
            self.user.as_deref().unwrap_or("-"),
            self.details,
            self.prev_hash
        )
    }
    
    /// Verify the signature
    pub fn verify(&self, key: &[u8]) -> bool {
        let mut mac = match HmacSha256::new_from_slice(key) {
            Ok(m) => m,
            Err(_) => return false,
        };
        mac.update(self.canonical_string().as_bytes());
        
        // Decode hex signature
        let sig_bytes = match hex::decode(&self.signature) {
            Ok(b) => b,
            Err(_) => return false,
        };
        
        mac.verify_slice(&sig_bytes).is_ok()
    }
}

/// Audit logger with tamper-proof signing
/// 
/// Configuration:
/// - FENICDB_AUDIT_LOG: true/false (default: true)
/// - FENICDB_AUDIT_SIGNING_KEY: HMAC key for signing (recommended)
pub struct AuditLog {
    enabled: bool,
    signing_key: Option<Vec<u8>>,
    prev_hash: RwLock<String>,
}

impl AuditLog {
    pub fn new() -> Self {
        let enabled = std::env::var("FENICDB_AUDIT_LOG")
            .map(|v| v != "0" && v.to_lowercase() != "false")
            .unwrap_or(true);
        
        let signing_key = std::env::var("FENICDB_AUDIT_SIGNING_KEY")
            .ok()
            .map(|k| k.into_bytes());
        
        if enabled {
            if signing_key.is_some() {
                info!("Audit logging enabled with HMAC signing");
            } else {
                warn!("Audit logging enabled WITHOUT signing (set FENICDB_AUDIT_SIGNING_KEY)");
            }
        }
        
        Self { 
            enabled,
            signing_key,
            prev_hash: RwLock::new("genesis".to_string()),
        }
    }
    
    /// Check if audit logging is enabled
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }
    
    /// Check if signing is enabled
    pub fn is_signing_enabled(&self) -> bool {
        self.signing_key.is_some()
    }
    
    /// Sign a message and return hex signature
    fn sign(&self, message: &str) -> String {
        match &self.signing_key {
            Some(key) => {
                let mut mac = HmacSha256::new_from_slice(key)
                    .expect("HMAC can take key of any size");
                mac.update(message.as_bytes());
                let result = mac.finalize();
                hex::encode(result.into_bytes())
            }
            None => "unsigned".to_string(),
        }
    }
    
    /// Compute hash of an entry (for chaining)
    fn compute_hash(entry: &SignedAuditEntry) -> String {
        use sha2::Digest;
        let mut hasher = Sha256::new();
        hasher.update(entry.canonical_string().as_bytes());
        hasher.update(&entry.signature);
        hex::encode(hasher.finalize())
    }
    
    /// Log a security event with signature
    pub fn log(&self, event: SecurityEvent) {
        if !self.enabled { return; }
        
        let timestamp = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        
        // Extract fields
        let (event_type, severity, ip, user, details) = match &event {
            SecurityEvent::AuthSuccess { ip, user } => {
                ("AUTH_SUCCESS", "INFO", Some(ip.to_string()), Some(user.clone()), "Authentication successful".to_string())
            }
            SecurityEvent::AuthFailure { ip, user, reason } => {
                ("AUTH_FAILURE", "WARN", Some(ip.to_string()), user.clone(), reason.clone())
            }
            SecurityEvent::RateLimited { ip, attempts } => {
                ("RATE_LIMITED", "WARN", Some(ip.to_string()), None, format!("Rate limited after {} attempts", attempts))
            }
            SecurityEvent::ConnectionRejected { ip, reason } => {
                ("CONNECTION_REJECTED", "WARN", Some(ip.to_string()), None, reason.clone())
            }
            SecurityEvent::AclChange { user, action, target } => {
                ("ACL_CHANGE", "INFO", None, Some(user.clone()), format!("{} on {}", action, target))
            }
            SecurityEvent::TlsHandshakeFailed { ip, error } => {
                ("TLS_HANDSHAKE_FAILED", "ERROR", Some(ip.to_string()), None, error.clone())
            }
        };
        
        // Get previous hash for chaining
        let prev_hash = {
            let guard = self.prev_hash.read().unwrap();
            guard.clone()
        };
        
        // Create entry (signature will be computed)
        let mut entry = SignedAuditEntry {
            timestamp,
            event_type: event_type.to_string(),
            severity: severity.to_string(),
            ip: ip.clone(),
            user: user.clone(),
            details: details.clone(),
            prev_hash,
            signature: String::new(),
        };
        
        // Sign the entry
        entry.signature = self.sign(&entry.canonical_string());
        
        // Update chain hash
        {
            let mut guard = self.prev_hash.write().unwrap();
            *guard = Self::compute_hash(&entry);
        }
        
        // Persist to SQLite
        crate::stats::log_security_event(
            event_type,
            severity,
            ip.as_deref(),
            user.as_deref(),
            &details
        );
        
        // Log to stdout with signature
        let sig_short = if entry.signature.len() > 16 {
            format!("{}...", &entry.signature[..16])
        } else {
            entry.signature.clone()
        };
        
        match event {
            SecurityEvent::AuthSuccess { ip, user } => {
                info!("[AUDIT:{}:{}] AUTH_SUCCESS ip={} user={}", timestamp, sig_short, ip, user);
            }
            SecurityEvent::AuthFailure { ip, user, reason } => {
                warn!("[AUDIT:{}:{}] AUTH_FAILURE ip={} user={} reason={}", 
                    timestamp, sig_short, ip, user.unwrap_or_else(|| "none".into()), reason);
            }
            SecurityEvent::RateLimited { ip, attempts } => {
                warn!("[AUDIT:{}:{}] RATE_LIMITED ip={} attempts={}", timestamp, sig_short, ip, attempts);
            }
            SecurityEvent::ConnectionRejected { ip, reason } => {
                warn!("[AUDIT:{}:{}] CONNECTION_REJECTED ip={} reason={}", timestamp, sig_short, ip, reason);
            }
            SecurityEvent::AclChange { user, action, target } => {
                info!("[AUDIT:{}:{}] ACL_CHANGE user={} action={} target={}", 
                    timestamp, sig_short, user, action, target);
            }
            SecurityEvent::TlsHandshakeFailed { ip, error } => {
                warn!("[AUDIT:{}:{}] TLS_HANDSHAKE_FAILED ip={} error={}", timestamp, sig_short, ip, error);
            }
        }
    }
    
    /// Verify a chain of audit entries
    pub fn verify_chain(&self, entries: &[SignedAuditEntry]) -> Result<(), String> {
        let key = match &self.signing_key {
            Some(k) => k,
            None => return Err("No signing key configured".to_string()),
        };
        
        let mut expected_prev = "genesis".to_string();
        
        for (i, entry) in entries.iter().enumerate() {
            // Verify signature
            if !entry.verify(key) {
                return Err(format!("Entry {} has invalid signature", i));
            }
            
            // Verify chain
            if entry.prev_hash != expected_prev {
                return Err(format!("Entry {} has broken chain (expected prev_hash={})", i, expected_prev));
            }
            
            expected_prev = Self::compute_hash(entry);
        }
        
        Ok(())
    }
}

impl Drop for AuditLog {
    fn drop(&mut self) {
        // Zeroize the signing key
        if let Some(ref mut key) = self.signing_key {
            key.zeroize();
        }
    }
}

impl Default for AuditLog {
    fn default() -> Self { Self::new() }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_audit_entry_signing() {
        std::env::set_var("FENICDB_AUDIT_SIGNING_KEY", "test_secret_key_123");
        let audit = AuditLog::new();
        
        assert!(audit.is_signing_enabled());
        
        let sig = audit.sign("test message");
        assert_ne!(sig, "unsigned");
        assert_eq!(sig.len(), 64); // SHA256 hex = 64 chars
        
        std::env::remove_var("FENICDB_AUDIT_SIGNING_KEY");
    }
    
    #[test]
    fn test_entry_verification() {
        let key = b"test_key";
        
        let mut entry = SignedAuditEntry {
            timestamp: 1234567890,
            event_type: "TEST".to_string(),
            severity: "INFO".to_string(),
            ip: Some("127.0.0.1".to_string()),
            user: Some("admin".to_string()),
            details: "test details".to_string(),
            prev_hash: "genesis".to_string(),
            signature: String::new(),
        };
        
        // Sign it
        let mut mac = HmacSha256::new_from_slice(key).unwrap();
        mac.update(entry.canonical_string().as_bytes());
        entry.signature = hex::encode(mac.finalize().into_bytes());
        
        // Verify
        assert!(entry.verify(key));
        
        // Tamper and verify fails
        entry.details = "tampered".to_string();
        assert!(!entry.verify(key));
    }
}
