//! CRC32C (Castagnoli) with LevelDB-style masking.
//!
//! The checksum itself is the `cpu` crate's: the fastest implementation the
//! processor has (SSE4.2 and PCLMULQDQ on x86_64, CRC32 and PMULL on
//! aarch64, tables elsewhere and under kani).

pub fn mask(crc: u32) -> u32 {
    crc.rotate_right(15).wrapping_add(0xa282_e8a8)
}

pub fn unmask(masked: u32) -> u32 {
    masked.wrapping_sub(0xa282_e8a8).rotate_left(15)
}

/// CRC32C of `data`.
pub fn crc32c(data: &[u8]) -> u32 {
    cpu::crc32c::extend(0, data)
}

/// Continue a finalized CRC32C `init` over more `data`
/// (`crc32c_extend(crc32c(a), b) == crc32c(a ++ b)`).
pub fn crc32c_extend(init: u32, data: &[u8]) -> u32 {
    cpu::crc32c::extend(init, data)
}

pub fn masked_crc(header: &[u8], payload: &[u8]) -> u32 {
    mask(crc32c_extend(crc32c(header), payload))
}
