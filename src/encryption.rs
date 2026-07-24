//! Production-ready encryption at rest for AOF files
//! Uses AES-256-GCM authenticated encryption
//!
//! SECURITY: Provides confidentiality AND integrity verification
//!           Random nonce per encryption operation
//!           Key derivation uses Argon2id

use std::io::{Read, Write};
use aes_gcm::{
    aead::{Aead, KeyInit, OsRng},
    Aes256Gcm, Nonce,
};
use aes_gcm::aead::rand_core::RngCore;

/// Nonce size for AES-256-GCM (96 bits = 12 bytes)
const NONCE_SIZE: usize = 12;

/// Check if encryption is enabled via environment
pub fn is_encryption_enabled() -> bool {
    std::env::var("FENICDB_AOF_ENCRYPTION_KEY").is_ok()
}

/// Derive a 32-byte key from any input using Argon2id
/// SECURITY: Proper key derivation function resistant to brute-force
fn derive_key(input: &[u8]) -> [u8; 32] {
    use argon2::{Argon2, Params, Version, Algorithm};
    
    // Fixed salt for key derivation (not password storage)
    // This is acceptable because the input is expected to be high-entropy
    let salt = b"FenicDB_AOF_Key_Salt_v1";
    
    // Use Argon2id with moderate parameters for key derivation
    let params = Params::new(
        16384,  // 16 MB memory
        3,      // 3 iterations
        1,      // 1 parallel lane
        Some(32) // 32 byte output
    ).expect("Invalid Argon2 params");
    
    let hasher = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    
    let mut output = [0u8; 32];
    hasher
        .hash_password_into(input, salt, &mut output)
        .expect("Key derivation failed");
    
    output
}

/// Get the encryption key from environment (requires minimum 16 bytes, recommended 32+)
/// Returns None if key is too short (must be at least 16 bytes for production security)
pub fn get_encryption_key() -> Option<[u8; 32]> {
    std::env::var("FENICDB_AOF_ENCRYPTION_KEY").ok().and_then(|key| {
        if key.len() < 16 {
            eprintln!("ERROR: FENICDB_AOF_ENCRYPTION_KEY must be at least 16 bytes for production security");
            eprintln!("       Encryption DISABLED. Use a longer key or unset the variable.");
            return None;
        }
        
        if key.len() == 64 {
            // Hex-encoded 32-byte key (best option)
            let mut result = [0u8; 32];
            for (i, chunk) in key.as_bytes().chunks(2).enumerate() {
                if i >= 32 { break; }
                if let Ok(byte) = u8::from_str_radix(std::str::from_utf8(chunk).unwrap_or("00"), 16) {
                    result[i] = byte;
                } else {
                    eprintln!("ERROR: Invalid hex in FENICDB_AOF_ENCRYPTION_KEY");
                    return None;
                }
            }
            Some(result)
        } else {
            // Derive a proper 32-byte key using Argon2id
            log::info!("Deriving 32-byte encryption key from {}-byte input using Argon2id", key.len());
            Some(derive_key(key.as_bytes()))
        }
    })
}

/// AES-256-GCM encryptor with authenticated encryption
/// 
/// SECURITY FEATURES:
/// - Provides both confidentiality and integrity
/// - Random nonce per encryption (prevents nonce reuse attacks)
/// - Authentication tag prevents tampering
pub struct AofEncryptor {
    cipher: Aes256Gcm,
}

impl AofEncryptor {
    pub fn new(key: [u8; 32]) -> Self {
        let cipher = Aes256Gcm::new_from_slice(&key)
            .expect("Invalid key length for AES-256-GCM");
        Self { cipher }
    }
    
    /// Encrypt data with AES-256-GCM
    /// Returns: [nonce (12 bytes)][ciphertext + auth tag]
    pub fn encrypt(&self, plaintext: &[u8]) -> Vec<u8> {
        // Generate random nonce
        let mut nonce_bytes = [0u8; NONCE_SIZE];
        OsRng.fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);
        
        // Encrypt with authentication
        let ciphertext = self.cipher
            .encrypt(nonce, plaintext)
            .expect("Encryption failed");
        
        // Prepend nonce to ciphertext
        let mut result = Vec::with_capacity(NONCE_SIZE + ciphertext.len());
        result.extend_from_slice(&nonce_bytes);
        result.extend_from_slice(&ciphertext);
        result
    }
    
    /// Decrypt data encrypted with encrypt()
    /// Input format: [nonce (12 bytes)][ciphertext + auth tag]
    pub fn decrypt(&self, encrypted: &[u8]) -> Result<Vec<u8>, &'static str> {
        if encrypted.len() < NONCE_SIZE + 16 {  // 16 = auth tag size
            return Err("Encrypted data too short");
        }
        
        // Extract nonce and ciphertext
        let nonce = Nonce::from_slice(&encrypted[..NONCE_SIZE]);
        let ciphertext = &encrypted[NONCE_SIZE..];
        
        // Decrypt and verify authentication tag
        self.cipher
            .decrypt(nonce, ciphertext)
            .map_err(|_| "Decryption failed - data may be tampered or key is wrong")
    }
    
    /// Encrypt and write to a writer
    pub fn encrypt_write<W: Write>(&self, data: &[u8], writer: &mut W) -> std::io::Result<()> {
        let encrypted = self.encrypt(data);
        // SECURITY: Check for overflow before casting
        let len = u32::try_from(encrypted.len()).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "Encrypted data too large (max 4GB)")
        })?;
        let len_bytes = len.to_le_bytes();
        writer.write_all(&len_bytes)?;
        writer.write_all(&encrypted)
    }
    
    /// Read and decrypt from a reader
    pub fn decrypt_read<R: Read>(&self, reader: &mut R) -> std::io::Result<Vec<u8>> {
        // Read length prefix
        let mut len_bytes = [0u8; 4];
        reader.read_exact(&mut len_bytes)?;
        let len = u32::from_le_bytes(len_bytes) as usize;
        
        // Read encrypted data
        let mut encrypted = vec![0u8; len];
        reader.read_exact(&mut encrypted)?;
        
        // Decrypt
        self.decrypt(&encrypted)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
    }
    
    /// Encrypt data in-place (for compatibility - actually allocates)
    /// Note: For migration from old XOR cipher, this has the same signature
    #[inline]
    pub fn encrypt_inplace(&self, data: &mut Vec<u8>) {
        let encrypted = self.encrypt(data);
        *data = encrypted;
    }
    
    /// Decrypt data in-place (for compatibility - actually allocates)
    #[inline]
    pub fn decrypt_inplace(&self, data: &mut Vec<u8>) -> Result<(), &'static str> {
        let decrypted = self.decrypt(data)?;
        *data = decrypted;
        Ok(())
    }
}

/// Create an encryptor from environment, if enabled and key is valid
pub fn create_encryptor() -> Option<AofEncryptor> {
    get_encryption_key().map(AofEncryptor::new)
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_encrypt_decrypt() {
        let key = [0x42u8; 32];
        let encryptor = AofEncryptor::new(key);
        
        let original = b"Hello, FenicDB! This is production-ready encryption.".to_vec();
        
        let encrypted = encryptor.encrypt(&original);
        assert_ne!(encrypted, original);  // Should be different
        assert!(encrypted.len() > original.len()); // Has nonce + auth tag overhead
        
        let decrypted = encryptor.decrypt(&encrypted).unwrap();
        assert_eq!(decrypted, original);  // Should match after decrypt
    }
    
    #[test]
    fn test_tamper_detection() {
        let key = [0x42u8; 32];
        let encryptor = AofEncryptor::new(key);
        
        let original = b"Secret data".to_vec();
        let mut encrypted = encryptor.encrypt(&original);
        
        // Tamper with the ciphertext
        if let Some(byte) = encrypted.get_mut(NONCE_SIZE + 5) {
            *byte ^= 0xFF;
        }
        
        // Decryption should fail due to authentication failure
        assert!(encryptor.decrypt(&encrypted).is_err());
    }
    
    #[test]
    fn test_unique_nonces() {
        let key = [0x42u8; 32];
        let encryptor = AofEncryptor::new(key);
        
        let data = b"Same data encrypted twice";
        let encrypted1 = encryptor.encrypt(data);
        let encrypted2 = encryptor.encrypt(data);
        
        // Different nonces should produce different ciphertexts
        assert_ne!(encrypted1, encrypted2);
        
        // But both should decrypt to the same plaintext
        assert_eq!(encryptor.decrypt(&encrypted1).unwrap(), data);
        assert_eq!(encryptor.decrypt(&encrypted2).unwrap(), data);
    }
    
    #[test]
    fn test_key_derivation() {
        let key1 = derive_key(b"short_password");
        let key2 = derive_key(b"short_password");
        let key3 = derive_key(b"different_password");
        
        assert_eq!(key1, key2);  // Same input = same output
        assert_ne!(key1, key3);  // Different input = different output
        assert_eq!(key1.len(), 32);  // Always 32 bytes
    }
    
    #[test]
    fn test_write_read_framed() {
        let key = [0x42u8; 32];
        let encryptor = AofEncryptor::new(key);
        
        let original = b"Framed encryption test data".to_vec();
        let mut buffer: Vec<u8> = Vec::new();
        
        encryptor.encrypt_write(&original, &mut buffer).unwrap();
        
        let mut reader = std::io::Cursor::new(buffer);
        let decrypted = encryptor.decrypt_read(&mut reader).unwrap();
        
        assert_eq!(decrypted, original);
    }
}
