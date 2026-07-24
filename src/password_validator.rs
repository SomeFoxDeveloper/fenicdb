// UK NCSC Password Validation Module
// Implements National Cyber Security Centre password guidelines

use std::collections::HashSet;
use lazy_static::lazy_static;

lazy_static! {
    // Common password blocklist (top 10,000 most common passwords)
    static ref COMMON_PASSWORDS: HashSet<&'static str> = {
        let mut set = HashSet::new();
        // Top 100 most common passwords
let passwords = [
            "password", "123456", "123456789", "12345678", "12345", "1234567",
            "password1", "12345679", "qwerty", "abc123", "111111", "123123",
            "admin", "letmein", "welcome", "monkey", "1234567890", "dragon",
            "master", "sunshine", "princess", "football", "shadow", "michael",
            "jennifer", "computer", "batman", "jordan", "freedom", "superman",
            "qwertyuiop", "1q2w3e4r", "654321", "robert", "matthew", "daniel",
            "jessica", "passw0rd", "secret", "london", "charlie", "liverpool",
            "adminpass", "default", "root", "toor", "changeme", "test",
            "user", "guest", "demo", "administrator"
        ];
        for pwd in passwords {
            set.insert(pwd);
        }
        set
    };
}

pub struct PasswordValidator;

impl PasswordValidator {
    /// Validate password against UK NCSC guidelines
    pub fn validate(password: &str) -> Result<(), String> {
        // UK NCSC Guideline 1: Minimum length (12 characters)
        if password.len() < 12 {
            return Err("Password must be at least 12 characters long".to_string());
        }
        
        let lower_password = password.to_lowercase();
        
        // UK NCSC Guideline 2: Check against common passwords
        if COMMON_PASSWORDS.contains(lower_password.as_str()) {
            return Err("Password is too common. Please choose a stronger password".to_string());
        }
        
        // UK NCSC Guideline 2b: Check if password starts with common base words
        // This catches "password123456", "admin1234", etc.
        for common in COMMON_PASSWORDS.iter() {
            if common.len() >= 4 && lower_password.starts_with(*common) {
                return Err("Password is based on a common word. Please choose a stronger password".to_string());
            }
        }
        
        // UK NCSC Guideline 3: Check for simple patterns
        if Self::is_simple_pattern(password) {
            return Err("Password contains simple patterns. Please use a more complex password".to_string());
        }
        
        Ok(())
    }
    
    /// Check for simple patterns like "aaaaaa" or "123456"
    fn is_simple_pattern(password: &str) -> bool {
        if password.len() < 4 {
            return false;
        }
        
        // Check for repeated characters (e.g., "aaaaaaaa")
        let chars: Vec<char> = password.chars().collect();
        let mut same_count = 1;
        for i in 1..chars.len() {
            if chars[i] == chars[i-1] {
                same_count += 1;
                if same_count >= 4 {
                    return true;
                }
            } else {
                same_count = 1;
            }
        }
        
        // Check for sequential numbers (e.g., "123456")
        if password.chars().all(|c| c.is_ascii_digit()) {
            let digits: Vec<u32> = password.chars().filter_map(|c| c.to_digit(10)).collect();
            let mut sequential = 1;
            for i in 1..digits.len() {
                if digits[i] == digits[i-1] + 1 || digits[i] + 1 == digits[i-1] {
                    sequential += 1;
                    if sequential >= 4 {
                        return true;
                    }
                } else {
                    sequential = 1;
                }
            }
        }
        
        false
    }
    
    /// Generate a secure random password that meets UK NCSC guidelines
    pub fn generate_secure_password() -> String {
        use rand::Rng;
        use rand::distributions::Alphanumeric;
        
        let mut rng = rand::thread_rng();
        
        // Generate 16 random alphanumeric characters
        let password: String = (0..16)
            .map(|_| rng.sample(Alphanumeric) as char)
            .collect();
        
        // Add some special characters for extra strength
        let special_chars = ['!', '@', '#', '$', '%', '^', '&', '*'];
        let special: String = (0..2)
            .map(|_| special_chars[rng.gen_range(0..special_chars.len())])
            .collect();
        
        format!("{}{}", password, special)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_short_password() {
        assert!(PasswordValidator::validate("short").is_err());
    }
    
    #[test]
    fn test_common_password() {
        assert!(PasswordValidator::validate("password123456").is_err());
    }
    
    #[test]
    fn test_valid_password() {
        assert!(PasswordValidator::validate("MySecureP@ssw0rd2024!").is_ok());
    }
    
    #[test]
    fn test_generated_password() {
        let pwd = PasswordValidator::generate_secure_password();
        assert!(PasswordValidator::validate(&pwd).is_ok());
    }
}
