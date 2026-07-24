//! Access Control List (ACL) module for FenicDB
//! Provides user authentication and command authorization
//! 
//! SECURITY: Uses Argon2id for password hashing (OWASP recommended)
//!           Uses constant-time comparison to prevent timing attacks

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier};
use argon2::password_hash::SaltString;

/// Command categories for fine-grained ACL (Redis-style)
/// Use with +@category or -@category rules
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CommandCategory {
    /// Read operations: GET, EXISTS, KEYS, etc.
    Read,
    /// Write operations: SET, DEL, etc.
    Write,
    /// Admin operations: CONFIG, ACL, FLUSHDB, etc.
    Admin,
    /// Dangerous operations: FLUSHALL, DEBUG, SHUTDOWN
    Dangerous,
    /// Slow operations: KEYS *, SMEMBERS on large sets
    Slow,
    /// Connection management: AUTH, QUIT, CLIENT
    Connection,
    /// All commands
    All,
}

impl CommandCategory {
    /// Get the category for a command
    pub fn for_command(cmd: &str) -> Vec<CommandCategory> {
        match cmd {
            // Read commands
            "GET" | "EXISTS" | "TYPE" | "TTL" | "PTTL" | "DBSIZE" | "INFO" 
            | "LLEN" | "LRANGE" | "LINDEX" | "HGET" | "HGETALL" | "HKEYS" 
            | "HVALS" | "HLEN" | "HEXISTS" | "SCARD" | "SMEMBERS" | "SISMEMBER"
            | "ZCARD" | "ZSCORE" | "ZRANGE" | "ZRANK" => vec![CommandCategory::Read],
            
            // Write commands
            "SET" | "DEL" | "EXPIRE" | "PEXPIRE" | "PERSIST" 
            | "LPUSH" | "RPUSH" | "LPOP" | "RPOP" | "LSET"
            | "HSET" | "HDEL" | "SADD" | "SREM" 
            | "ZADD" | "ZREM" | "ZINCRBY" => vec![CommandCategory::Write],
            
            // Admin commands
            "CONFIG" | "ACL" | "BGREWRITEAOF" | "BGSAVE" | "SAVE" 
            | "REPLICAOF" | "SLAVEOF" | "CLUSTER" => vec![CommandCategory::Admin],
            
            // Dangerous commands
            "FLUSHDB" | "FLUSHALL" | "DEBUG" | "SHUTDOWN" 
            | "MODULE" | "SCRIPT" => vec![CommandCategory::Dangerous, CommandCategory::Admin],
            
            // Slow commands
            "KEYS" | "SCAN" | "SORT" => vec![CommandCategory::Slow, CommandCategory::Read],
            
            // Connection commands
            "AUTH" | "PING" | "ECHO" | "QUIT" | "SELECT" | "CLIENT" 
            | "COMMAND" => vec![CommandCategory::Connection],
            
            // Transaction commands
            "MULTI" | "EXEC" | "DISCARD" | "WATCH" | "UNWATCH" => vec![CommandCategory::Write],
            
            _ => vec![],
        }
    }
    
    /// Parse category from string (e.g., "@read", "@write")
    pub fn from_str(s: &str) -> Option<CommandCategory> {
        let s = s.trim_start_matches('@').to_lowercase();
        match s.as_str() {
            "read" => Some(CommandCategory::Read),
            "write" => Some(CommandCategory::Write),
            "admin" => Some(CommandCategory::Admin),
            "dangerous" => Some(CommandCategory::Dangerous),
            "slow" => Some(CommandCategory::Slow),
            "connection" => Some(CommandCategory::Connection),
            "all" => Some(CommandCategory::All),
            _ => None,
        }
    }
}

/// Permission levels for users
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Permission {
    /// Can only read: GET, EXISTS, KEYS, DBSIZE, INFO, PING
    Read,
    /// Can read and write: + SET, DEL
    Write,
    /// Full access: + FLUSHDB, FLUSHALL, CONFIG, ACL
    Admin,
}

impl Permission {
    /// Check if this permission allows a command (basic level check)
    pub fn allows(&self, cmd: &str) -> bool {
        match self {
            Permission::Read => matches!(
                cmd,
                "PING" | "ECHO" | "GET" | "EXISTS" | "KEYS" | "DBSIZE" | "INFO" 
                | "COMMAND" | "CLIENT" | "SELECT" | "QUIT" | "AUTH" | "ACL"
                | "TTL" | "PTTL" | "TYPE" | "LLEN" | "LRANGE" | "LINDEX"
                | "HGET" | "HGETALL" | "HKEYS" | "HVALS" | "HLEN" | "HEXISTS"
            ),
            Permission::Write => {
                Permission::Read.allows(cmd) || matches!(
                    cmd, 
                    "SET" | "DEL" | "MULTI" | "EXEC" | "DISCARD"
                    | "EXPIRE" | "PEXPIRE" | "PERSIST"
                    | "LPUSH" | "RPUSH" | "LPOP" | "RPOP"
                    | "HSET" | "HDEL"
                )
            }
            Permission::Admin => true,
        }
    }
    
    /// Get allowed categories for this permission level
    pub fn allowed_categories(&self) -> Vec<CommandCategory> {
        match self {
            Permission::Read => vec![CommandCategory::Read, CommandCategory::Connection],
            Permission::Write => vec![CommandCategory::Read, CommandCategory::Write, CommandCategory::Connection],
            Permission::Admin => vec![CommandCategory::All],
        }
    }
}

/// Key pattern for key-level ACL
#[derive(Debug, Clone)]
pub struct KeyPattern {
    pub pattern: String,
    pub is_prefix: bool,  // True for "prefix*" patterns
    pub is_suffix: bool,  // True for "*suffix" patterns
}

impl KeyPattern {
    pub fn new(pattern: &str) -> Self {
        let is_prefix = pattern.ends_with('*') && !pattern.starts_with('*');
        let is_suffix = pattern.starts_with('*') && !pattern.ends_with('*');
        Self {
            pattern: pattern.trim_matches('*').to_string(),
            is_prefix,
            is_suffix,
        }
    }
    
    /// Check if a key matches this pattern
    #[inline]
    pub fn matches(&self, key: &[u8]) -> bool {
        let key_str = std::str::from_utf8(key).unwrap_or("");
        if self.pattern == "*" || self.pattern.is_empty() {
            return true;  // Wildcard matches all
        }
        if self.is_prefix {
            key_str.starts_with(&self.pattern)
        } else if self.is_suffix {
            key_str.ends_with(&self.pattern)
        } else {
            key_str == self.pattern
        }
    }
}

/// A user in the ACL system
#[derive(Debug, Clone)]
pub struct User {
    pub name: String,
    /// Argon2id password hash (includes salt, algorithm params)
    pub password_hash: Option<String>,
    pub permission: Permission,
    pub enabled: bool,
    /// Key patterns this user can access (empty = all keys)
    pub key_patterns: Vec<KeyPattern>,
    /// Explicitly allowed commands (e.g., +SET, +GET)
    pub allowed_commands: HashSet<String>,
    /// Explicitly denied commands (e.g., -FLUSHDB, -DEBUG)
    pub denied_commands: HashSet<String>,
    /// Allowed command categories (e.g., +@read, +@write)
    pub allowed_categories: HashSet<CommandCategory>,
    /// Denied command categories (e.g., -@dangerous, -@slow)
    pub denied_categories: HashSet<CommandCategory>,
}

impl User {
    /// Create a new user with a password (hashed with Argon2id)
    pub fn new(name: &str, password: Option<&[u8]>, permission: Permission) -> Self {
        let password_hash = password.map(|p| {
            // Generate random salt
            let salt = SaltString::generate(&mut rand::thread_rng());
            // Hash with Argon2id (recommended by OWASP)
            Argon2::default()
                .hash_password(p, &salt)
                .expect("Failed to hash password")
                .to_string()
        });
        
        Self {
            name: name.to_string(),
            password_hash,
            permission,
            enabled: true,
            key_patterns: Vec::new(),
            allowed_commands: HashSet::new(),
            denied_commands: HashSet::new(),
            allowed_categories: HashSet::new(),
            denied_categories: HashSet::new(),
        }
    }
    
    /// Create user with pre-hashed password (for loading from storage)
    pub fn with_hash(name: &str, hash: Option<String>, permission: Permission) -> Self {
        Self {
            name: name.to_string(),
            password_hash: hash,
            permission,
            enabled: true,
            key_patterns: Vec::new(),
            allowed_commands: HashSet::new(),
            denied_commands: HashSet::new(),
            allowed_categories: HashSet::new(),
            denied_categories: HashSet::new(),
        }
    }
    
    /// Check if user can execute a specific command
    /// Priority order (highest to lowest):
    /// 1. Explicitly denied commands (-CMD)
    /// 2. Explicitly allowed commands (+CMD)
    /// 3. Denied categories (-@category)
    /// 4. Allowed categories (+@category)
    /// 5. Base permission level (Read/Write/Admin)
    pub fn can_execute_command(&self, cmd: &str) -> bool {
        let cmd_upper = cmd.to_uppercase();
        
        // 1. Check explicit deny first (highest priority)
        if self.denied_commands.contains(&cmd_upper) {
            return false;
        }
        
        // 2. Check explicit allow
        if self.allowed_commands.contains(&cmd_upper) {
            return true;
        }
        
        // Get command categories
        let cmd_categories = CommandCategory::for_command(&cmd_upper);
        
        // 3. Check denied categories
        for cat in &cmd_categories {
            if self.denied_categories.contains(cat) {
                return false;
            }
        }
        
        // 4. Check allowed categories
        if !self.allowed_categories.is_empty() {
            for cat in &cmd_categories {
                if self.allowed_categories.contains(cat) || self.allowed_categories.contains(&CommandCategory::All) {
                    return true;
                }
            }
            // If user has specific allowed categories but this command doesn't match
            return false;
        }
        
        // 5. Fall back to base permission level
        self.permission.allows(&cmd_upper)
    }
    
    /// Add an ACL rule (e.g., "+SET", "-FLUSHDB", "+@read", "-@dangerous")
    pub fn add_acl_rule(&mut self, rule: &str) {
        let rule = rule.trim();
        if rule.is_empty() {
            return;
        }
        
        let (is_allow, rest) = if rule.starts_with('+') {
            (true, &rule[1..])
        } else if rule.starts_with('-') {
            (false, &rule[1..])
        } else {
            return; // Invalid rule format
        };
        
        if rest.starts_with('@') {
            // Category rule
            if let Some(cat) = CommandCategory::from_str(rest) {
                if is_allow {
                    self.allowed_categories.insert(cat);
                    self.denied_categories.remove(&cat);
                } else {
                    self.denied_categories.insert(cat);
                    self.allowed_categories.remove(&cat);
                }
            }
        } else {
            // Command rule
            let cmd = rest.to_uppercase();
            if is_allow {
                self.allowed_commands.insert(cmd.clone());
                self.denied_commands.remove(&cmd);
            } else {
                self.denied_commands.insert(cmd.clone());
                self.allowed_commands.remove(&cmd);
            }
        }
    }
    
    /// Check if password matches using constant-time comparison
    /// SECURITY: Uses Argon2 verification which is timing-attack resistant
    pub fn verify_password(&self, password: &[u8]) -> bool {
        match &self.password_hash {
            None => true,  // No password required
            Some(hash_str) => {
                // Parse the stored hash
                let parsed_hash = match PasswordHash::new(hash_str) {
                    Ok(h) => h,
                    Err(_) => return false,
                };
                
                // Verify using Argon2 (constant-time internally)
                Argon2::default()
                    .verify_password(password, &parsed_hash)
                    .is_ok()
            }
        }
    }
    
    /// Check if user can access a key
    #[inline]
    pub fn can_access_key(&self, key: &[u8]) -> bool {
        if self.key_patterns.is_empty() {
            return true;  // No restrictions = access all
        }
        self.key_patterns.iter().any(|p| p.matches(key))
    }
    
    /// Add a key pattern
    pub fn add_key_pattern(&mut self, pattern: &str) {
        self.key_patterns.push(KeyPattern::new(pattern));
    }
}

/// ACL Manager handling all users, IP whitelist, connection limits, and command renaming
pub struct AclManager {
    users: HashMap<String, User>,
    /// Global password hash (for simple AUTH without username)
    global_password_hash: Option<String>,
    /// IP whitelist (empty = allow all)
    ip_whitelist: Vec<IpAddr>,
    /// CIDR ranges 
    cidr_whitelist: Vec<(IpAddr, u8)>,
    /// Maximum total connections (0 = unlimited)
    max_connections: usize,
    /// Maximum connections per IP (0 = unlimited)
    max_connections_per_ip: usize,
    /// Command rename/disable map (original -> renamed, empty = disabled)
    command_renames: HashMap<String, String>,
    /// Disabled commands
    disabled_commands: Vec<String>,
    /// Whether password is required (true if generated or set)
    password_required: bool,
}

impl AclManager {
    pub fn new() -> Self {
        let mut manager = Self {
            users: HashMap::new(),
            global_password_hash: None,
            ip_whitelist: Vec::new(),
            cidr_whitelist: Vec::new(),
            max_connections: 50,  // Default limit to prevent crashes
            max_connections_per_ip: 10, // Limit per IP to prevent single client abuse
            command_renames: HashMap::new(),
            disabled_commands: Vec::new(),
            password_required: false,
        };
        
        // Create default admin user (no password initially - will be set from env)
        manager.users.insert(
            "default".to_string(),
            User::with_hash("default", None, Permission::Admin),
        );
        
        manager
    }
    
    /// Initialize from environment variables
    /// SECURITY: If no password is set, generates a random one and logs it
    pub fn from_env() -> Self {
        let mut manager = Self::new();
        
        // Check for password from environment or generate one
        let password = if let Ok(pwd) = std::env::var("FENICDB_PASSWORD") {
            if pwd.len() >= 12 {
                Some(pwd)
            } else {
                log::warn!("FENICDB_PASSWORD is too short (min 12 chars). Generating random password.");
                None
            }
        } else {
            None
        };
        
        // Set global password (from env or generated)
        let final_password = match password {
            Some(pwd) => {
                manager.password_required = true;
                pwd
            }
            None => {
                // Check if we should auto-generate password
                let require_auth = std::env::var("FENICDB_REQUIRE_AUTH")
                    .map(|v| v == "true" || v == "1")
                    .unwrap_or(false);
                
                if require_auth {
                    // Generate secure random password (18 alphanumeric chars)
                    use rand::Rng;
                    use rand::distributions::Alphanumeric;
                    let generated: String = rand::thread_rng()
                        .sample_iter(&Alphanumeric)
                        .take(18)
                        .map(char::from)
                        .collect();
                    log::warn!("═══════════════════════════════════════════════════════");
                    log::warn!("  SECURITY: No password set. Generated random password:");
                    log::warn!("  PASSWORD: {}", generated);
                    log::warn!("  Set FENICDB_PASSWORD env var to use your own password");
                    log::warn!("═══════════════════════════════════════════════════════");
                    manager.password_required = true;
                    generated
                } else {
                    // No auth required - maintain backwards compatibility
                    log::info!("Authentication disabled (set FENICDB_PASSWORD or FENICDB_REQUIRE_AUTH=true to enable)");
                    String::new()
                }
            }
        };
        
        if !final_password.is_empty() {
            // Hash the password with Argon2id
            let salt = SaltString::generate(&mut rand::thread_rng());
            let hash = Argon2::default()
                .hash_password(final_password.as_bytes(), &salt)
                .expect("Failed to hash password")
                .to_string();
            
            manager.global_password_hash = Some(hash.clone());
            
            // Update default user with password
            if let Some(user) = manager.users.get_mut("default") {
                user.password_hash = Some(hash);
            }
        }
        
        // Parse IP whitelist from env
        if let Ok(ips) = std::env::var("FENICDB_ALLOWED_IPS") {
            for ip_str in ips.split(',') {
                let ip_str = ip_str.trim();
                if ip_str.is_empty() {
                    continue;
                }
                
                // Check for CIDR notation
                if let Some(slash_pos) = ip_str.find('/') {
                    let (ip_part, mask_part) = ip_str.split_at(slash_pos);
                    if let Ok(ip) = ip_part.parse::<IpAddr>() {
                        if let Ok(mask) = mask_part[1..].parse::<u8>() {
                            manager.cidr_whitelist.push((ip, mask));
                        }
                    }
                } else if let Ok(ip) = ip_str.parse::<IpAddr>() {
                    manager.ip_whitelist.push(ip);
                }
            }
        }
        
        // Parse connection limits
        if let Ok(max) = std::env::var("FENICDB_MAX_CONNECTIONS") {
            manager.max_connections = max.parse().unwrap_or(0);
        }
        if let Ok(max) = std::env::var("FENICDB_MAX_CONNECTIONS_PER_IP") {
            manager.max_connections_per_ip = max.parse().unwrap_or(0);
        }
        
        // Parse command renames (format: "OLDCMD:NEWCMD,FLUSHALL:,FLUSHDB:CLEARDB")
        // Empty NEWCMD means disabled
        if let Ok(renames) = std::env::var("FENICDB_RENAME_COMMANDS") {
            for pair in renames.split(',') {
                let parts: Vec<&str> = pair.split(':').collect();
                if parts.len() == 2 {
                    let old_cmd = parts[0].trim().to_uppercase();
                    let new_cmd = parts[1].trim().to_uppercase();
                    if new_cmd.is_empty() {
                        manager.disabled_commands.push(old_cmd);
                    } else {
                        manager.command_renames.insert(old_cmd, new_cmd);
                    }
                }
            }
        }
        
        manager
    }
    
    /// Check if a password is required
    pub fn requires_auth(&self) -> bool {
        self.password_required || self.global_password_hash.is_some()
    }
    
    /// Authenticate with just a password (legacy AUTH)
    /// SECURITY: Uses Argon2 verification (constant-time)
    pub fn auth_password(&self, password: &[u8]) -> Option<&User> {
        if let Some(ref hash_str) = self.global_password_hash {
            let parsed_hash = match PasswordHash::new(hash_str) {
                Ok(h) => h,
                Err(_) => return None,
            };
            
            if Argon2::default().verify_password(password, &parsed_hash).is_ok() {
                return self.users.get("default");
            }
        }
        None
    }
    
    /// Authenticate with username and password
    pub fn auth_user(&self, username: &[u8], password: &[u8]) -> Option<&User> {
        let name = String::from_utf8_lossy(username);
        if let Some(user) = self.users.get(name.as_ref()) {
            if user.enabled && user.verify_password(password) {
                return Some(user);
            }
        }
        None
    }
    
    /// Check if an IP is allowed
    pub fn is_ip_allowed(&self, ip: &IpAddr) -> bool {
        // If no whitelist configured, allow all
        if self.ip_whitelist.is_empty() && self.cidr_whitelist.is_empty() {
            return true;
        }
        
        // Check exact IP match
        if self.ip_whitelist.contains(ip) {
            return true;
        }
        
        // Check CIDR ranges
        for (network, mask) in &self.cidr_whitelist {
            if Self::ip_in_cidr(ip, network, *mask) {
                return true;
            }
        }
        
        false
    }
    
    /// Check if an IP is in a CIDR range
    fn ip_in_cidr(ip: &IpAddr, network: &IpAddr, mask: u8) -> bool {
        match (ip, network) {
            (IpAddr::V4(ip), IpAddr::V4(net)) => {
                let ip_bits = u32::from_be_bytes(ip.octets());
                let net_bits = u32::from_be_bytes(net.octets());
                let mask_bits = !0u32 << (32 - mask);
                (ip_bits & mask_bits) == (net_bits & mask_bits)
            }
            (IpAddr::V6(ip), IpAddr::V6(net)) => {
                let ip_bits = u128::from_be_bytes(ip.octets());
                let net_bits = u128::from_be_bytes(net.octets());
                let mask_bits = !0u128 << (128 - mask);
                (ip_bits & mask_bits) == (net_bits & mask_bits)
            }
            _ => false,
        }
    }
    
    /// Add or update a user
    pub fn set_user(&mut self, name: &str, password: Option<&[u8]>, permission: Permission) {
        if password.is_some() {
            self.password_required = true;
        }
        self.users.insert(name.to_string(), User::new(name, password, permission));
    }
    
    /// Delete a user
    pub fn del_user(&mut self, name: &str) -> bool {
        if name == "default" {
            return false;  // Can't delete default user
        }
        self.users.remove(name).is_some()
    }
    
    /// List all users
    pub fn list_users(&self) -> Vec<String> {
        self.users.iter().map(|(name, user)| {
            format!("user {} on {:?} {}", 
                name, 
                user.permission,
                if user.password_hash.is_some() { "#password" } else { "nopass" }
            )
        }).collect()
    }
    
    /// Get a user by name
    pub fn get_user(&self, name: &str) -> Option<&User> {
        self.users.get(name)
    }
    
    // ========== Connection Limits ==========
    
    /// Get max total connections (0 = unlimited)
    #[inline]
    pub fn get_max_connections(&self) -> usize {
        self.max_connections
    }
    
    /// Get max connections per IP (0 = unlimited)
    #[inline]
    pub fn get_max_connections_per_ip(&self) -> usize {
        self.max_connections_per_ip
    }
    
    // ========== Command Renaming ==========
    
    /// Resolve a command name (handles renaming)
    /// Returns None if command is disabled
    #[inline]
    pub fn resolve_command(&self, cmd: &str) -> Option<String> {
        let upper = cmd.to_uppercase();
        
        // Check if disabled
        if self.disabled_commands.contains(&upper) {
            return None;
        }
        
        // Check if renamed
        if let Some(renamed) = self.command_renames.get(&upper) {
            Some(renamed.clone())
        } else {
            Some(upper)
        }
    }
    
    /// Check if a command is disabled
    #[inline]
    pub fn is_command_disabled(&self, cmd: &str) -> bool {
        self.disabled_commands.contains(&cmd.to_uppercase())
    }
    
    /// Add a user with key patterns
    pub fn set_user_with_keys(&mut self, name: &str, password: Option<&[u8]>, permission: Permission, key_patterns: Vec<&str>) {
        let mut user = User::new(name, password, permission);
        for pattern in key_patterns {
            user.add_key_pattern(pattern);
        }
        self.users.insert(name.to_string(), user);
    }
}

impl Default for AclManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_password_hashing() {
        let user = User::new("test", Some(b"MySecurePassword123!"), Permission::Read);
        assert!(user.password_hash.is_some());
        
        // Correct password should verify
        assert!(user.verify_password(b"MySecurePassword123!"));
        
        // Wrong password should not verify
        assert!(!user.verify_password(b"WrongPassword"));
    }
    
    #[test]
    fn test_no_password_user() {
        let user = User::new("test", None, Permission::Read);
        assert!(user.password_hash.is_none());
        
        // Any password should work when no password is set
        assert!(user.verify_password(b"anything"));
    }
    
    #[test]
    fn test_permission_levels() {
        assert!(Permission::Read.allows("GET"));
        assert!(Permission::Read.allows("PING"));
        assert!(!Permission::Read.allows("SET"));
        
        assert!(Permission::Write.allows("GET"));
        assert!(Permission::Write.allows("SET"));
        assert!(!Permission::Write.allows("FLUSHDB"));
        
        assert!(Permission::Admin.allows("FLUSHDB"));
        assert!(Permission::Admin.allows("CONFIG"));
    }
}
