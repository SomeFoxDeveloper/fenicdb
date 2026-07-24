//! Configuration file parser for FenicDB
//! Reads /etc/fenicdb/fenicdb.conf or ./fenicdb.conf

use serde::Deserialize;
use std::net::IpAddr;
use std::sync::OnceLock;

static CONFIG: OnceLock<Config> = OnceLock::new();

#[derive(Debug, Deserialize, Default, Clone)]
pub struct Config {
    #[serde(default)]
    pub security: SecurityConfig,
    
    #[serde(default)]
    pub server: ServerConfig,
}

#[derive(Debug, Deserialize, Default, Clone)]
pub struct SecurityConfig {
    /// IP addresses/CIDR ranges allowed to access dashboard (port 8081)
    /// Empty = allow all
    #[serde(default)]
    pub dashboard_allowed_ips: Vec<String>,
    
    /// IP addresses/CIDR ranges allowed to connect to database (port 6379)
    /// Empty = allow all
    #[serde(default)]
    pub db_allowed_ips: Vec<String>,
    
    /// Silent drop mode - if true, blocked IPs get no response (stealth mode)
    /// If false (default), blocked IPs get 403 Forbidden
    #[serde(default)]
    pub silent_drop_blocked: bool,
    
    /// Query timeout in milliseconds - reject queries taking longer than this
    /// 0 = no timeout (default), 1 = ultra-strict 1ms limit
    /// Prevents abuse with expensive/slow queries
    #[serde(default)]
    pub query_timeout_ms: u64,
}

#[derive(Debug, Deserialize, Default, Clone)]
pub struct ServerConfig {
    /// Port for Redis protocol (default: 6379)
    #[serde(default = "default_db_port")]
    pub db_port: u16,
    
    /// Port for dashboard (default: 8081)
    #[serde(default = "default_dashboard_port")]
    pub dashboard_port: u16,
    
    /// Bind address (default: 0.0.0.0)
    #[serde(default = "default_bind")]
    pub bind: String,
}

fn default_db_port() -> u16 { 6379 }
fn default_dashboard_port() -> u16 { 8081 }
fn default_bind() -> String { "0.0.0.0".to_string() }

impl Config {
    /// Load config from file. Tries /etc/fenicdb/fenicdb.conf first, then ./fenicdb.conf
    pub fn load() -> Self {
        let paths = [
            std::env::var("FENICDB_CONFIG").ok(),
            Some("/etc/fenicdb/fenicdb.conf".to_string()),
            Some("./fenicdb.conf".to_string()),
        ];
        
        for path in paths.iter().flatten() {
            if let Ok(content) = std::fs::read_to_string(path) {
                match toml::from_str::<Config>(&content) {
                    Ok(config) => {
                        log::info!("Loaded config from {}", path);
                        return config;
                    }
                    Err(e) => {
                        log::warn!("Failed to parse {}: {}", path, e);
                    }
                }
            }
        }
        
        log::info!("No config file found, using defaults");
        Config::default()
    }
}

/// Get the global config (lazy loaded)
pub fn get_config() -> &'static Config {
    CONFIG.get_or_init(Config::load)
}

/// Check if an IP is allowed for dashboard access
pub fn is_dashboard_ip_allowed(ip: &IpAddr) -> bool {
    let config = get_config();
    
    // Empty list = allow all
    if config.security.dashboard_allowed_ips.is_empty() {
        return true;
    }
    
    is_ip_in_list(ip, &config.security.dashboard_allowed_ips)
}

/// Check if an IP is allowed for database access
pub fn is_db_ip_allowed(ip: &IpAddr) -> bool {
    let config = get_config();
    
    // Empty list = allow all
    if config.security.db_allowed_ips.is_empty() {
        return true;
    }
    
    is_ip_in_list(ip, &config.security.db_allowed_ips)
}

/// Check if silent drop mode is enabled (stealth mode - no response to blocked IPs)
pub fn is_silent_drop_enabled() -> bool {
    get_config().security.silent_drop_blocked
}

/// Get query timeout in milliseconds (0 = no timeout)
/// Queries exceeding this will be rejected to prevent abuse
pub fn get_query_timeout_ms() -> u64 {
    // Check env var first, then config
    std::env::var("FENICDB_QUERY_TIMEOUT_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| get_config().security.query_timeout_ms)
}

/// Check if IP matches any entry in the allow list
fn is_ip_in_list(ip: &IpAddr, allow_list: &[String]) -> bool {
    for entry in allow_list {
        // Try parsing as CIDR network
        if let Ok(network) = entry.parse::<ipnetwork::IpNetwork>() {
            if network.contains(*ip) {
                return true;
            }
        }
        
        // Try parsing as single IP
        if let Ok(allowed_ip) = entry.parse::<IpAddr>() {
            if *ip == allowed_ip {
                return true;
            }
        }
    }
    
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::IpAddr;
    
    #[test]
    fn test_ip_in_list_exact() {
        let list = vec!["127.0.0.1".to_string(), "192.168.1.100".to_string()];
        let ip: IpAddr = "127.0.0.1".parse().unwrap();
        assert!(is_ip_in_list(&ip, &list));
        
        let ip2: IpAddr = "10.0.0.1".parse().unwrap();
        assert!(!is_ip_in_list(&ip2, &list));
    }
    
    #[test]
    fn test_ip_in_list_cidr() {
        let list = vec!["192.168.1.0/24".to_string()];
        let ip: IpAddr = "192.168.1.50".parse().unwrap();
        assert!(is_ip_in_list(&ip, &list));
        
        let ip2: IpAddr = "192.168.2.50".parse().unwrap();
        assert!(!is_ip_in_list(&ip2, &list));
    }
}
