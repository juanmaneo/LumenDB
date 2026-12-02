//! Classic libpcap format: zero-copy record walking plus a resynchronisation
//! heuristic ([`find_next_record`]) used to cut a file into record-aligned
//! chunks that threads parse independently.

use crate::error::{Error, Result};

pub const GLOBAL_HEADER_LEN: usize = 24;
pub const RECORD_HEADER_LEN: usize = 16;
pub const MAGIC_MICROS: u32 = 0xa1b2_c3d4;
pub const MAGIC_NANOS: u32 = 0xa1b2_3c4d;
/// Upper bound for a plausible captured length when the file's snaplen is 0.
pub const DEFAULT_SNAPLEN_LIMIT: u32 = 262_144;
/// Number of consecutive plausible records required to accept a resync point.
pub const CHAIN_DEPTH: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PcapHeader {
    pub big_endian: bool,
    pub nanos: bool,
    pub snaplen: u32,
    pub linktype: u32,
}

impl PcapHeader {
    fn u32_at(&self, b: &[u8], at: usize) -> u32 {
        let w = [b[at], b[at + 1], b[at + 2], b[at + 3]];
        if self.big_endian {
            u32::from_be_bytes(w)
        } else {
            u32::from_le_bytes(w)
        }
    }

    fn caplen_limit(&self) -> u32 {
        if self.snaplen == 0 {
            DEFAULT_SNAPLEN_LIMIT
        } else {
            self.snaplen
        }
    }
}

/// Return `(big_endian, nanos)` if `magic` (read little-endian) is a pcap magic.
pub fn classify_magic(magic: u32) -> Option<(bool, bool)> {
    match magic {
        MAGIC_MICROS => Some((false, false)),
        MAGIC_NANOS => Some((false, true)),
        m if m == MAGIC_MICROS.swap_bytes() => Some((true, false)),
        m if m == MAGIC_NANOS.swap_bytes() => Some((true, true)),
        _ => None,
    }
}

/// Parse the 24-byte global header.
pub fn parse_header(buf: &[u8]) -> Result<PcapHeader> {
    let h = buf.get(..GLOBAL_HEADER_LEN).ok_or(Error::Malformed {
        offset: 0,
        what: "pcap global header truncated",
    })?;
    let magic = u32::from_le_bytes([h[0], h[1], h[2], h[3]]);
    let (big_endian, nanos) = classify_magic(magic).ok_or(Error::BadMagic(magic))?;
    let mut hdr = PcapHeader {
        big_endian,
        nanos,
        snaplen: 0,
        linktype: 0,
    };
    hdr.snaplen = hdr.u32_at(h, 16);
    hdr.linktype = hdr.u32_at(h, 20) & 0xffff;
    Ok(hdr)
}

/// One captured packet, borrowing its bytes from the input buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record<'a> {
    pub ts_ns: u64,
    pub orig_len: u32,
    pub data: &'a [u8],
}

/// Outcome of decoding the record header at some offset.
#[derive(Debug, PartialEq, Eq)]
pub enum Next<'a> {
    /// A complete record and the offset of the following one.
    Record(Record<'a>, usize),
    /// Exactly at end of buffer.
    End,
    /// Header or data runs past the end of the buffer (torn tail).
    Torn,
}

/// Decode the record starting at `off`.
pub fn read_record<'a>(buf: &'a [u8], off: usize, hdr: &PcapHeader) -> Next<'a> {
    if off == buf.len() {
        return Next::End;
    }
    let Some(h) = buf.get(off..off + RECORD_HEADER_LEN) else {
        return Next::Torn;
    };
    let sec = u64::from(hdr.u32_at(h, 0));
    let frac = u64::from(hdr.u32_at(h, 4));
    let caplen = hdr.u32_at(h, 8) as usize;
    let orig_len = hdr.u32_at(h, 12);
    let start = off + RECORD_HEADER_LEN;
    match buf.get(start..start + caplen) {
        Some(data) => {
            let ts_ns = sec * 1_000_000_000 + if hdr.nanos { frac } else { frac * 1_000 };
            Next::Record(Record { ts_ns, orig_len, data }, start + caplen)
        }
        None => Next::Torn,
    }
}

fn plausible(buf: &[u8], off: usize, hdr: &PcapHeader) -> Option<usize> {
    let h = buf.get(off..off + RECORD_HEADER_LEN)?;
    let frac = hdr.u32_at(h, 4);
    let caplen = hdr.u32_at(h, 8);
    let orig = hdr.u32_at(h, 12);
    let frac_ok = frac < if hdr.nanos { 1_000_000_000 } else { 1_000_000 };
    let ok = frac_ok && caplen > 0 && caplen <= hdr.caplen_limit() && caplen <= orig;
    ok.then_some(off + RECORD_HEADER_LEN + caplen as usize)
}

/// True if `CHAIN_DEPTH` plausible, complete records start at `off` back to
/// back (a shorter chain is accepted only if it ends exactly at EOF). A
/// false positive is harmless: the reader verifies every chunk boundary and
/// falls back to a sequential parse, so results never depend on it.
pub fn chain_ok(buf: &[u8], mut off: usize, hdr: &PcapHeader) -> bool {
    for i in 0..CHAIN_DEPTH {
        if i > 0 && off == buf.len() {
            return true;
        }
        match plausible(buf, off, hdr) {
            Some(next) if next <= buf.len() => off = next,
            _ => return false,
        }
    }
    true
}

/// Find the first offset `>= from` where a record plausibly starts.
pub fn find_next_record(buf: &[u8], from: usize, hdr: &PcapHeader) -> Option<usize> {
    (from..buf.len()).find(|&off| chain_ok(buf, off, hdr))
}

/// Parse every record starting in `[start, end)`, calling `f(linktype,
/// ts_ns, orig_len, data)`. Returns the offset where parsing stopped and
/// whether it stopped on a torn record.
pub fn parse_range(
    buf: &[u8],
    hdr: &PcapHeader,
    start: usize,
    end: usize,
    f: &mut crate::packet::PacketSink<'_>,
) -> (usize, bool) {
    let mut off = start;
    while off < end {
        match read_record(buf, off, hdr) {
            Next::Record(r, next) => {
                f(hdr.linktype, r.ts_ns, r.orig_len, r.data);
                off = next;
            }
            Next::End => break,
            Next::Torn => return (off, true),
        }
    }
    (off, false)
}

/// Zero-copy iterator over the records of a whole pcap buffer.
pub struct Records<'a> {
    buf: &'a [u8],
    hdr: PcapHeader,
    off: usize,
    torn: bool,
}

impl<'a> Records<'a> {
    pub fn new(buf: &'a [u8]) -> Result<Self> {
        let hdr = parse_header(buf)?;
        Ok(Records {
            buf,
            hdr,
            off: GLOBAL_HEADER_LEN,
            torn: false,
        })
    }

    pub fn header(&self) -> &PcapHeader {
        &self.hdr
    }

    /// True once iteration stopped on an incomplete trailing record.
    pub fn torn(&self) -> bool {
        self.torn
    }

    pub fn offset(&self) -> usize {
        self.off
    }
}

impl<'a> Iterator for Records<'a> {
    type Item = Record<'a>;

    fn next(&mut self) -> Option<Record<'a>> {
        match read_record(self.buf, self.off, &self.hdr) {
            Next::Record(r, next) => {
                self.off = next;
                Some(r)
            }
            Next::End => None,
            Next::Torn => {
                self.torn = true;
                None
            }
        }
    }
}
