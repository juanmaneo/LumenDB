//! Bounds-checked decoding with a *sticky* error flag.
//!
//! Every accessor returns a neutral value (0 / empty slice) once the input is
//! exhausted and remembers the failure; the caller checks [`Decoder::finish`]
//! once at the end. Corrupt input therefore can never panic or read out of
//! bounds, and decoders stay branch-light (one error check per structure).

use crate::error::{Error, Result};
use crate::varint::decode_uvarint64;

pub struct Decoder<'a> {
    buf: &'a [u8],
    pos: usize,
    bad: bool,
}

impl<'a> Decoder<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Decoder {
            buf,
            pos: 0,
            bad: false,
        }
    }

    pub fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    /// True when all input was consumed without error.
    pub fn is_done(&self) -> bool {
        self.bad || self.pos == self.buf.len()
    }

    pub fn bytes(&mut self, n: usize) -> &'a [u8] {
        if self.bad || n > self.remaining() {
            self.bad = true;
            return &[];
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        s
    }

    pub fn u8(&mut self) -> u8 {
        self.bytes(1).first().copied().unwrap_or(0)
    }

    pub fn u64(&mut self) -> u64 {
        let s = self.bytes(8);
        let mut a = [0u8; 8];
        a[..s.len()].copy_from_slice(s);
        u64::from_le_bytes(a)
    }

    pub fn varint(&mut self) -> u64 {
        match decode_uvarint64(&self.buf[self.pos..]) {
            Ok((v, n)) if !self.bad => {
                self.pos += n;
                v
            }
            _ => {
                self.bad = true;
                0
            }
        }
    }

    /// Varint length followed by that many bytes.
    pub fn lp(&mut self) -> &'a [u8] {
        let encoded_len = self.varint();
        #[cfg(target_pointer_width = "64")]
        let length = encoded_len as usize;
        #[cfg(not(target_pointer_width = "64"))]
        let length = match usize::try_from(encoded_len) {
            Ok(length) => length,
            Err(_) => {
                self.bad = true;
                return &[];
            }
        };
        self.bytes(length)
    }

    /// `Ok(())` if nothing failed, else a corruption error naming `what`.
    pub fn finish(&self, what: &str) -> Result<()> {
        if self.bad {
            return Err(Error::corruption(format!("truncated or malformed {what}")));
        }
        Ok(())
    }
}
