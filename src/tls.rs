//! TLS support for FenicDB using rustls
//! Supports both server TLS and mutual TLS (mTLS) with client certificates

use std::fs::File;
use std::io::BufReader;
use std::sync::Arc;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::RootCertStore;
use futures_rustls::TlsAcceptor;
use log::{info, warn};

/// TLS configuration for the server
pub struct TlsConfig {
    pub acceptor: TlsAcceptor,
    pub mtls_enabled: bool,
}

impl TlsConfig {
    /// Load TLS config from environment variables
    pub fn from_env() -> Option<Self> {
        // Check if TLS is explicitly disabled
        if let Ok(enabled) = std::env::var("FENICDB_TLS_ENABLED") {
            if enabled.to_lowercase() == "false" || enabled == "0" {
                info!("TLS explicitly disabled via FENICDB_TLS_ENABLED");
                return None;
            }
        }

        let cert_path = std::env::var("FENICDB_TLS_CERT").ok()?;
        let key_path = std::env::var("FENICDB_TLS_KEY").ok()?;
        let ca_path = std::env::var("FENICDB_TLS_CA").ok(); // Optional for mTLS
        
        Self::load(&cert_path, &key_path, ca_path.as_deref())
    }
    
    /// Load TLS config from file paths
    /// If ca_path is provided, enables mTLS (client certificate verification)
    pub fn load(cert_path: &str, key_path: &str, ca_path: Option<&str>) -> Option<Self> {
        // Helper to try opening a file at path, or fallback to relative path
        let open_with_fallback = |path: &str, desc: &str| -> Option<File> {
            match File::open(path) {
                Ok(f) => Some(f),
                Err(_) => {
                    // Try stripping leading slash to make it relative
                    let relative_path = if path.starts_with('/') {
                        &path[1..]
                    } else {
                        path
                    };
                    
                    match File::open(relative_path) {
                        Ok(f) => {
                            info!("Found {} at fallback path: {}", desc, relative_path);
                            Some(f)
                        },
                        Err(e) => {
                            warn!("Failed to open {} at {} or {}: {}", desc, path, relative_path, e);
                            None
                        }
                    }
                }
            }
        };

        // Load server certificates
        let cert_file = open_with_fallback(cert_path, "TLS cert")?;
        let mut cert_reader = BufReader::new(cert_file);
        
        let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
            .filter_map(|r| r.ok())
            .collect();
        
        if certs.is_empty() {
            warn!("No certificates found in {}", cert_path);
            return None;
        }
        info!("Loaded {} server certificate(s)", certs.len());
        
        // Load private key
        let key_file = open_with_fallback(key_path, "TLS key")?;
        let mut key_reader = BufReader::new(key_file);
        
        let key: PrivateKeyDer<'static> = match rustls_pemfile::private_key(&mut key_reader) {
            Ok(Some(k)) => k,
            Ok(None) => {
                warn!("No private key found in {}", key_path);
                return None;
            }
            Err(e) => {
                warn!("Failed to parse private key: {}", e);
                return None;
            }
        };
        
        // Check for mTLS (client cert verification)
        let mtls_enabled = ca_path.is_some();
        
        let config = if let Some(ca_file_path) = ca_path {
            // mTLS mode: require client certificates
            let ca_file = open_with_fallback(ca_file_path, "CA cert")?;
            let mut reader = BufReader::new(ca_file);
            
            let ca_certs_vec: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
                .filter_map(|r| r.ok())
                .collect();
            
            if ca_certs_vec.is_empty() {
                warn!("No CA certificates found in {}", ca_file_path);
                return None;
            }

            let mut store = RootCertStore::empty();
            for cert in ca_certs_vec {
                if let Err(e) = store.add(cert) {
                    warn!("Failed to add CA cert: {}", e);
                }
            }
            info!("Loaded {} CA certificate(s) for client verification", store.len());
            
            let client_verifier = match WebPkiClientVerifier::builder(Arc::new(store)).build() {
                Ok(v) => v,
                Err(e) => {
                    warn!("Failed to create client verifier: {}", e);
                    return None;
                }
            };
            
            match rustls::ServerConfig::builder()
                .with_client_cert_verifier(client_verifier)
                .with_single_cert(certs, key)
            {
                Ok(c) => c,
                Err(e) => {
                    warn!("Failed to build mTLS config: {}", e);
                    return None;
                }
            }
        } else {
            // Standard TLS: no client cert required
            match rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(certs, key)
            {
                Ok(c) => c,
                Err(e) => {
                    warn!("Failed to build TLS config: {}", e);
                    return None;
                }
            }
        };
        
        let acceptor = TlsAcceptor::from(Arc::new(config));
        
        if mtls_enabled {
            info!("mTLS enabled - client certificates REQUIRED on port 6380");
        } else {
            info!("TLS enabled - listening on port 6380 for secure connections");
        }
        
        Some(Self { acceptor, mtls_enabled })
    }
}


