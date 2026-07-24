//! Cross-shard command execution for multi-core architecture
//! 
//! This module handles routing commands to the correct shard based on key hash,
//! and provides utilities for multi-key command handling.

use crate::resp::{RespValue, Command};
use crate::shard_router::ShardRouter;
use crate::storage::Storage;
use crate::aof::AofWriter;

/// Extract the primary key from a command for routing purposes
pub fn get_command_key(cmd: &Command) -> Option<&[u8]> {
    match cmd {
        // String commands
        Command::Get { key } => Some(key),
        Command::Set { key, .. } => Some(key),
        Command::SetEx { key, .. } => Some(key),
        Command::SetNx { key, .. } => Some(key),
        Command::GetSet { key, .. } => Some(key),
        Command::GetDel { key } => Some(key),
        Command::Append { key, .. } => Some(key),
        Command::Strlen { key } => Some(key),
        Command::GetRange { key, .. } => Some(key),
        Command::SetRange { key, .. } => Some(key),
        Command::Incr { key } => Some(key),
        Command::Decr { key } => Some(key),
        Command::IncrBy { key, .. } => Some(key),
        Command::DecrBy { key, .. } => Some(key),
        Command::IncrByFloat { key, .. } => Some(key),
        
        // List commands
        Command::LPush { key, .. } => Some(key),
        Command::RPush { key, .. } => Some(key),
        Command::LPop { key, .. } => Some(key),
        Command::RPop { key, .. } => Some(key),
        Command::LRange { key, .. } => Some(key),
        Command::LLen { key } => Some(key),
        Command::LIndex { key, .. } => Some(key),
        Command::LSet { key, .. } => Some(key),
        Command::LInsert { key, .. } => Some(key),
        Command::LRem { key, .. } => Some(key),
        
        // Hash commands
        Command::HSet { key, .. } => Some(key),
        Command::HGet { key, .. } => Some(key),
        Command::HDel { key, .. } => Some(key),
        Command::HGetAll { key } => Some(key),
        Command::HKeys { key } => Some(key),
        Command::HVals { key } => Some(key),
        Command::HLen { key } => Some(key),
        Command::HExists { key, .. } => Some(key),
        Command::HIncrBy { key, .. } => Some(key),
        Command::HIncrByFloat { key, .. } => Some(key),
        Command::HSetNx { key, .. } => Some(key),
        Command::HMSet { key, .. } => Some(key),
        Command::HMGet { key, .. } => Some(key),
        
        // Set commands
        Command::SAdd { key, .. } => Some(key),
        Command::SRem { key, .. } => Some(key),
        Command::SMembers { key } => Some(key),
        Command::SIsMember { key, .. } => Some(key),
        Command::SCard { key } => Some(key),
        Command::SPop { key, .. } => Some(key),
        Command::SRandMember { key, .. } => Some(key),
        
        // Sorted set commands
        Command::ZAdd { key, .. } => Some(key),
        Command::ZRange { key, .. } => Some(key),
        Command::ZRevRange { key, .. } => Some(key),
        Command::ZRank { key, .. } => Some(key),
        Command::ZScore { key, .. } => Some(key),
        Command::ZRem { key, .. } => Some(key),
        Command::ZCard { key } => Some(key),
        
        // TTL commands
        Command::Expire { key, .. } => Some(key),
        Command::PExpire { key, .. } => Some(key),
        Command::Ttl { key } => Some(key),
        Command::PTtl { key } => Some(key),
        Command::Persist { key } => Some(key),
        
        // Type command
        Command::Type { key } => Some(key),
        
        // Rename commands - use source key for routing
        Command::Rename { key, .. } => Some(key),
        Command::RenameNx { key, .. } => Some(key),
        
        // Commands without primary key (keyless or multi-key)
        _ => None,
    }
}

/// Check if a command operates on multiple keys
pub fn is_multi_key_command(cmd: &Command) -> bool {
    matches!(cmd, 
        Command::MGet { .. } |
        Command::MSet { .. } |
        Command::MSetNx { .. } |
        Command::Del { .. } |
        Command::Exists { .. } |
        Command::SUnion { .. } |
        Command::SInter { .. } |
        Command::SDiff { .. }
    )
}

/// Get all keys from a multi-key command
pub fn get_multi_keys(cmd: &Command) -> Vec<&[u8]> {
    match cmd {
        Command::MGet { keys } => keys.iter().map(|k| k.as_slice()).collect(),
        Command::MSet { pairs } => pairs.iter().map(|(k, _)| k.as_slice()).collect(),
        Command::MSetNx { pairs } => pairs.iter().map(|(k, _)| k.as_slice()).collect(),
        Command::Del { keys } => keys.iter().map(|k| k.as_slice()).collect(),
        Command::Exists { keys } => keys.iter().map(|k| k.as_slice()).collect(),
        Command::SUnion { keys } => keys.iter().map(|k| k.as_slice()).collect(),
        Command::SInter { keys } => keys.iter().map(|k| k.as_slice()).collect(),
        Command::SDiff { keys } => keys.iter().map(|k| k.as_slice()).collect(),
        _ => vec![],
    }
}

/// Check if command is keyless (doesn't need routing)
pub fn is_keyless_command(cmd: &Command) -> bool {
    matches!(cmd,
        Command::Ping |
        Command::Echo { .. } |
        Command::Info |
        Command::DbSize |
        Command::FlushDb |
        Command::FlushAll |
        Command::Time |
        Command::Command |
        Command::CommandDocs |
        Command::Client { .. } |
        Command::Config { .. } |
        Command::Select { .. } |
        Command::Quit |
        Command::Auth { .. } |
        Command::Multi |
        Command::Exec |
        Command::Discard |
        Command::Keys { .. } |
        Command::Scan { .. } |
        Command::Save |
        Command::BgSave |
        Command::LastSave |
        Command::BgRewriteAof |
        Command::AclList |
        Command::AclWhoami |
        Command::AclSetUser { .. } |
        Command::AclDelUser { .. } |
        Command::ClusterInfo |
        Command::ClusterNodes |
        Command::ClusterSlots |
        Command::Unknown(_)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_command_key() {
        // Test GET command
        let cmd = Command::Get { key: b"mykey".to_vec() };
        assert_eq!(get_command_key(&cmd), Some(b"mykey".as_slice()));
        
        // Test SET command
        let cmd = Command::Set { 
            key: b"testkey".to_vec(), 
            value: b"value".to_vec(),
            ex: None,
            px: None,
        };
        assert_eq!(get_command_key(&cmd), Some(b"testkey".as_slice()));
    }

    #[test]
    fn test_is_keyless_command() {
        assert!(is_keyless_command(&Command::Ping));
        assert!(is_keyless_command(&Command::Info));
        assert!(is_keyless_command(&Command::DbSize));
        
        let get_cmd = Command::Get { key: b"key".to_vec() };
        assert!(!is_keyless_command(&get_cmd));
    }

    #[test]
    fn test_is_multi_key_command() {
        let mget = Command::MGet { keys: vec![b"k1".to_vec(), b"k2".to_vec()] };
        assert!(is_multi_key_command(&mget));
        
        let get = Command::Get { key: b"key".to_vec() };
        assert!(!is_multi_key_command(&get));
    }
}
