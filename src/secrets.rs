//! Secrets Management Module
//! 
//! Provides a unified interface for retrieving secrets from:
//! - Environment variables (default)
//! - HashiCorp Vault (enterprise)
//! - AWS Secrets Manager (future)
//!
//! Configuration:
//! - FENICDB_SECRETS_BACKEND: "env" (default) or "vault"
//! - FENICDB_VAULT_ADDR: Vault server address
//! - FENICDB_VAULT_TOKEN: Vault authentication token
//! - FENICDB_VAULT_PATH: Path to secrets (default: "secret/data/fenicdb")

use std::collections::HashMap;
use log::{info, warn, error};
use zeroize::Zeroize;

/// A secret value that is automatically zeroed when dropped
#[derive(Clone)]
pub struct Secret {
    value: String,
}

impl Secret {
    pub fn new(value: String) -> Self {
        Self { value }
    }
    
    pub fn expose(&self) -> &str {
        &self.value
    }
    
    pub fn into_bytes(mut self) -> Vec<u8> {
        let bytes = std::mem::take(&mut self.value).into_bytes();
        bytes
    }
}

impl Drop for Secret {
    fn drop(&mut self) {
        self.value.zeroize();
    }
}

impl Zeroize for Secret {
    fn zeroize(&mut self) {
        self.value.zeroize();
    }
}

/// Secrets provider trait
pub trait SecretsProvider: Send + Sync {
    fn get_secret(&self, key: &str) -> Option<Secret>;
    fn provider_name(&self) -> &'static str;
}

/// Environment variable secrets provider (default)
pub struct EnvProvider;

impl SecretsProvider for EnvProvider {
    fn get_secret(&self, key: &str) -> Option<Secret> {
        std::env::var(key).ok().map(Secret::new)
    }
    
    fn provider_name(&self) -> &'static str {
        "env"
    }
}

/// HashiCorp Vault secrets provider
#[cfg(feature = "vault")]
pub struct VaultProvider {
    addr: String,
    token: String,
    path: String,
    cache: std::sync::RwLock<HashMap<String, String>>,
}

#[cfg(feature = "vault")]
impl VaultProvider {
    pub fn new() -> Option<Self> {
        let addr = std::env::var("FENICDB_VAULT_ADDR").ok()?;
        let token = std::env::var("FENICDB_VAULT_TOKEN").ok()?;
        let path = std::env::var("FENICDB_VAULT_PATH")
            .unwrap_or_else(|_| "secret/data/fenicdb".to_string());
        
        info!("Vault provider configured: {}", addr);
        
        Some(Self {
            addr,
            token,
            path,
            cache: std::sync::RwLock::new(HashMap::new()),
        })
    }
    
    /// Fetch secrets from Vault
    fn fetch_secrets(&self) -> Result<HashMap<String, String>, String> {
        let url = format!("{}/v1/{}", self.addr, self.path);
        
        // Use blocking HTTP client
        let client = match reqwest::blocking::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()
        {
            Ok(c) => c,
            Err(e) => return Err(format!("Failed to create HTTP client: {}", e)),
        };
        
        let response = client
            .get(&url)
            .header("X-Vault-Token", &self.token)
            .send()
            .map_err(|e| format!("Vault request failed: {}", e))?;
        
        if !response.status().is_success() {
            return Err(format!("Vault returned status: {}", response.status()));
        }
        
        // Parse Vault KV v2 response
        let json: serde_json::Value = response
            .json()
            .map_err(|e| format!("Failed to parse Vault response: {}", e))?;
        
        let data = json
            .get("data")
            .and_then(|d| d.get("data"))
            .and_then(|d| d.as_object())
            .ok_or_else(|| "Invalid Vault response structure".to_string())?;
        
        let mut secrets = HashMap::new();
        for (k, v) in data {
            if let Some(s) = v.as_str() {
                secrets.insert(k.clone(), s.to_string());
            }
        }
        
        Ok(secrets)
    }
    
    /// Refresh cache from Vault
    pub fn refresh_cache(&self) -> bool {
        match self.fetch_secrets() {
            Ok(secrets) => {
                let mut cache = self.cache.write().unwrap();
                *cache = secrets;
                info!("Vault secrets cache refreshed");
                true
            }
            Err(e) => {
                error!("Failed to refresh Vault cache: {}", e);
                false
            }
        }
    }
}

#[cfg(feature = "vault")]
impl SecretsProvider for VaultProvider {
    fn get_secret(&self, key: &str) -> Option<Secret> {
        // Check cache first
        {
            let cache = self.cache.read().unwrap();
            if let Some(value) = cache.get(key) {
                return Some(Secret::new(value.clone()));
            }
        }
        
        // Try to refresh and check again
        self.refresh_cache();
        
        let cache = self.cache.read().unwrap();
        cache.get(key).map(|v| Secret::new(v.clone()))
    }
    
    fn provider_name(&self) -> &'static str {
        "vault"
    }
}

/// Global secrets manager
pub struct SecretsManager {
    provider: Box<dyn SecretsProvider>,
}

impl SecretsManager {
    /// Create from environment configuration
    pub fn new() -> Self {
        let backend = std::env::var("FENICDB_SECRETS_BACKEND")
            .unwrap_or_else(|_| "env".to_string());
        
        #[cfg(feature = "vault")]
        let provider: Box<dyn SecretsProvider> = match backend.as_str() {
            "vault" => {
                match VaultProvider::new() {
                    Some(v) => {
                        v.refresh_cache();
                        Box::new(v)
                    }
                    None => {
                        warn!("Vault configuration incomplete, falling back to env");
                        Box::new(EnvProvider)
                    }
                }
            }
            _ => Box::new(EnvProvider),
        };
        
        #[cfg(not(feature = "vault"))]
        let provider: Box<dyn SecretsProvider> = {
            if backend == "vault" {
                warn!("Vault feature not enabled, using env provider");
            }
            Box::new(EnvProvider)
        };
        
        info!("Secrets manager using: {}", provider.provider_name());
        
        Self { provider }
    }
    
    /// Get a secret by key
    pub fn get(&self, key: &str) -> Option<Secret> {
        self.provider.get_secret(key)
    }
    
    /// Get a secret or return default
    pub fn get_or_default(&self, key: &str, default: &str) -> Secret {
        self.get(key).unwrap_or_else(|| Secret::new(default.to_string()))
    }
    
    /// Get provider name
    pub fn provider_name(&self) -> &'static str {
        self.provider.provider_name()
    }
}

impl Default for SecretsManager {
    fn default() -> Self { Self::new() }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_env_provider() {
        std::env::set_var("TEST_SECRET_KEY", "test_value_123");
        let provider = EnvProvider;
        let secret = provider.get_secret("TEST_SECRET_KEY").unwrap();
        assert_eq!(secret.expose(), "test_value_123");
        std::env::remove_var("TEST_SECRET_KEY");
    }
    
    #[test]
    fn test_secret_zeroize() {
        let mut secret = Secret::new("sensitive_data".to_string());
        secret.zeroize();
        assert_eq!(secret.expose(), "");
    }
    
    #[test]
    fn test_secrets_manager_default() {
        let manager = SecretsManager::new();
        assert_eq!(manager.provider_name(), "env");
    }
}
