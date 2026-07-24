use std::mem;

pub const MAGIC_BYTES: u32 = 0xFE11CDB;

// Wire sizes (Network bytes, ignoring memory padding)
pub const GET_WIRE_SIZE: usize = 8;        // hash(8)
pub const SET_WIRE_SIZE: usize = 16;       // hash(8) + len(4) + reserved(4)
pub const DELETE_WIRE_SIZE: usize = 8;     // hash(8)

#[repr(C, align(16))]
#[derive(Debug, Clone, Copy)]
pub struct GetCommand {
    pub hash: u64,
}

#[repr(C, align(16))]
#[derive(Debug, Clone, Copy)]
pub struct SetCommand {
    pub hash: u64,
    pub val_len: u32,
    pub reserved: u32,
}

#[repr(C, align(16))]
#[derive(Debug, Clone, Copy)]
pub struct DeleteCommand {
    pub hash: u64,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpCode {
    Get = 0x01,
    Set = 0x02,
    Delete = 0x03,
}
