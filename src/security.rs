use crate::protocol::*;
use std::slice;

pub struct ParanoidParser;

#[derive(Debug)]
pub enum ParseError {
    InsufficientData,
    InvalidMagic,
    InvalidOpCode,
    PayloadTooLarge,
}

impl ParanoidParser {
    /// Validates and parses a byte slice to a GetCommand
    pub fn parse_get(data: &[u8]) -> Result<GetCommand, ParseError> {
        if data.len() < GET_WIRE_SIZE {
            return Err(ParseError::InsufficientData);
        }
        // Safe manual parsing
        let hash = u64::from_le_bytes(data[0..8].try_into().unwrap());
        Ok(GetCommand { hash })
    }

    /// Validates and parses a byte slice to a SetCommand
    pub fn parse_set(data: &[u8]) -> Result<SetCommand, ParseError> {
        if data.len() < SET_WIRE_SIZE {
            return Err(ParseError::InsufficientData);
        }
        // Safe manual parsing
        let hash = u64::from_le_bytes(data[0..8].try_into().unwrap());
        let val_len = u32::from_le_bytes(data[8..12].try_into().unwrap());
        let reserved = u32::from_le_bytes(data[12..16].try_into().unwrap());
        
        Ok(SetCommand { hash, val_len, reserved })
    }
}
