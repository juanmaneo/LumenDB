//! LEB128 varints + length-prefixed strings (LevelDB coding.cc).

use crate::error::{Error, Result};

pub fn put_uvarint64(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

pub fn put_uvarint32(out: &mut Vec<u8>, v: u32) {
    put_uvarint64(out, u64::from(v));
}

pub const MAX_VARINT64_LEN: usize = 10;

pub fn decode_uvarint64(buf: &[u8]) -> Result<(u64, usize)> {
    let mut result: u64 = 0;
    let mut shift = 0u32;
    for (i, &b) in buf.iter().enumerate() {
        if shift >= 64 || (shift == 63 && b > 1) {
            return Err(Error::corruption("varint64 overflow or too long"));
        }
        result |= (u64::from(b & 0x7f)) << shift;
        if b & 0x80 == 0 {
            return Ok((result, i + 1));
        }
        shift += 7;
    }
    Err(Error::corruption("truncated varint64"))
}

pub fn get_uvarint64(buf: &[u8]) -> Result<u64> {
    let (v, n) = decode_uvarint64(buf)?;
    if n != buf.len() {
        return Err(Error::corruption("trailing bytes after varint64"));
    }
    Ok(v)
}

pub fn put_len_prefixed(out: &mut Vec<u8>, data: &[u8]) {
    put_uvarint64(out, data.len() as u64);
    out.extend_from_slice(data);
}

pub fn get_len_prefixed(buf: &[u8]) -> Result<(Vec<u8>, usize)> {
    let (len, n) = decode_uvarint64(buf)?;
    // Compare in u64 so no conversion can fail; `buf.len()` fits in u64 on every target.
    let available = (buf.len() - n) as u64;
    if len > available {
        return Err(Error::corruption("truncated length-prefixed string"));
    }
    // len <= available <= buf.len(), so the conversion back to usize is exact.
    let end = n + len as usize;
    Ok((buf[n..end].to_vec(), end))
}
