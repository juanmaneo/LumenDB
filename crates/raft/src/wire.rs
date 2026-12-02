//! Wire format of [`Message`]: what a transport puts on a stream.
//!
//! A message is one CRC-framed record, the same framing as flashkv's logs
//! (`masked crc32c(len ++ payload): u32le | len: u32le | payload`), so a bit
//! flipped in transit, a truncated stream and garbage are all detected, and
//! the receiver never has to trust a length before the data has arrived. The
//! payload, all integers little-endian:
//!
//! ```text
//! version u8 | type u8 | flags u8 (1: vote granted, 2: success)
//! from, to, term, last log index, last log term, commit index,
//! match index, leader last index, read context, snapshot offset,
//! snapshot total, Lamport clock: u64 each
//! entry count (varint), then per entry: index u64, term u64, kind u8, data (len-prefixed)
//! snapshot flag u8, then if 1: index u64, term u64, voters (len-prefixed), data (len-prefixed)
//! ```
//!
//! A snapshot travels in chunks (see [`Message::install_snapshot_chunk`]), so
//! a frame is as large as a chunk, unless a node is set not to chunk;
//! [`read_frame`] takes the largest size it accepts.

use crate::error::{Error, Result};
use crate::log::{decode_voters, encode_voters, EntryKind, LogEntry};
use crate::message::{Message, MsgType};
use crate::storage::Snapshot;
use flashkv::codec::Decoder;
use flashkv::crc::masked_crc;
use flashkv::log::{frame, HEADER};
use flashkv::varint::{put_len_prefixed, put_uvarint64};
use std::io::{self, Read};
use std::sync::Arc;

pub const VERSION: u8 = 2;

/// A frame size no sane cluster exceeds: 1 GiB.
pub const MAX_FRAME: usize = 1 << 30;

const VOTE_GRANTED: u8 = 1;
const SUCCESS: u8 = 2;

fn type_code(t: MsgType) -> u8 {
    match t {
        MsgType::RequestVote => 0,
        MsgType::RequestVoteReply => 1,
        MsgType::AppendEntries => 2,
        MsgType::AppendEntriesReply => 3,
        MsgType::PreVote => 4,
        MsgType::PreVoteReply => 5,
        MsgType::InstallSnapshot => 6,
        MsgType::InstallSnapshotReply => 7,
        MsgType::TimeoutNow => 8,
    }
}

fn type_of(code: u8) -> Option<MsgType> {
    Some(match code {
        0 => MsgType::RequestVote,
        1 => MsgType::RequestVoteReply,
        2 => MsgType::AppendEntries,
        3 => MsgType::AppendEntriesReply,
        4 => MsgType::PreVote,
        5 => MsgType::PreVoteReply,
        6 => MsgType::InstallSnapshot,
        7 => MsgType::InstallSnapshotReply,
        8 => MsgType::TimeoutNow,
        _ => return None,
    })
}

/// The framed bytes of `m`, ready to write to a stream.
pub fn encode(m: &Message) -> Vec<u8> {
    let mut p = vec![VERSION, type_code(m.msg_type)];
    p.push((u8::from(m.vote_granted) * VOTE_GRANTED) | (u8::from(m.success) * SUCCESS));
    for v in [
        m.from,
        m.to,
        m.term,
        m.last_log_index,
        m.last_log_term,
        m.commit_index,
        m.match_index,
        m.leader_last_index,
        m.read_ctx,
        m.snap_offset,
        m.snap_total,
        m.lc,
    ] {
        p.extend_from_slice(&v.to_le_bytes());
    }
    put_uvarint64(&mut p, m.entries.len() as u64);
    for e in &m.entries {
        p.extend_from_slice(&e.index.to_le_bytes());
        p.extend_from_slice(&e.term.to_le_bytes());
        p.push(e.kind as u8);
        put_len_prefixed(&mut p, &e.data);
    }
    p.push(u8::from(m.snapshot.is_some()));
    if let Some(s) = &m.snapshot {
        p.extend_from_slice(&s.index.to_le_bytes());
        p.extend_from_slice(&s.term.to_le_bytes());
        put_len_prefixed(&mut p, &encode_voters(&s.voters));
        put_len_prefixed(&mut p, &s.data);
    }
    let mut out = Vec::with_capacity(p.len() + HEADER);
    frame(&mut out, &p);
    out
}

/// The message in a frame's `payload`, as [`read_frame`] returns it. Never
/// panics, whatever the bytes.
pub fn decode(payload: &[u8]) -> Result<Message> {
    let bad = Error::BadMessage;
    let mut d = Decoder::new(payload);
    if d.u8() != VERSION {
        return Err(bad("unknown version"));
    }
    let msg_type = type_of(d.u8()).ok_or(bad("unknown message type"))?;
    let flags = d.u8();
    if flags & !(VOTE_GRANTED | SUCCESS) != 0 {
        return Err(bad("unknown flags"));
    }
    let mut fields = [0u64; 12];
    fields.iter_mut().for_each(|f| *f = d.u64());
    let [from, to, term, last_log_index, last_log_term, commit_index, match_index, leader_last_index, read_ctx, snap_offset, snap_total, lc] =
        fields;
    // Every entry takes at least 18 bytes: a corrupt count cannot spin.
    let count = d.varint().min(d.remaining() as u64);
    let mut entries = Vec::new();
    for _ in 0..count {
        let (index, entry_term) = (d.u64(), d.u64());
        let kind = match d.u8() {
            0 => EntryKind::Normal,
            1 => EntryKind::Config,
            _ => return Err(bad("unknown entry kind")),
        };
        entries.push(LogEntry {
            index,
            term: entry_term,
            kind,
            data: d.lp().to_vec(),
        });
    }
    let snapshot = match d.u8() {
        0 => None,
        1 => {
            let (index, snapshot_term) = (d.u64(), d.u64());
            let voter_bytes = d.lp();
            let snapshot_voters = match voter_bytes.is_empty() {
                true => Vec::new(),
                false => decode_voters(voter_bytes).ok_or(bad("snapshot voters"))?,
            };
            let data = d.lp().to_vec();
            Some(Arc::new(Snapshot {
                index,
                term: snapshot_term,
                voters: snapshot_voters,
                data,
            }))
        }
        _ => return Err(bad("unknown snapshot flag")),
    };
    d.finish("message").map_err(Error::Decode)?;
    if d.remaining() != 0 {
        return Err(bad("trailing bytes"));
    }
    Ok(Message {
        msg_type,
        from,
        to,
        term,
        last_log_index,
        last_log_term,
        entries,
        commit_index,
        vote_granted: flags & VOTE_GRANTED != 0,
        match_index,
        success: flags & SUCCESS != 0,
        leader_last_index,
        read_ctx,
        snapshot,
        snap_offset,
        snap_total,
        lc,
    })
}

/// Reads one frame from `r` and returns its payload: `Ok(None)` when the
/// stream ends between frames. An `Err` is an I/O error, a stream that ends
/// inside a frame, a frame longer than `max`, or a checksum mismatch; the
/// stream cannot be used after it. A lying length costs nothing: the payload
/// buffer grows only as data arrives.
pub fn read_frame(r: &mut dyn Read, max: usize) -> io::Result<Option<Vec<u8>>> {
    let mut head = [0u8; HEADER];
    let mut got = 0;
    while got < HEADER {
        match r.read(&mut head[got..])? {
            0 if got == 0 => return Ok(None),
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            n => got += n,
        }
    }
    let crc = u32::from_le_bytes([head[0], head[1], head[2], head[3]]);
    let len = u32::from_le_bytes([head[4], head[5], head[6], head[7]]) as usize;
    if len > max {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "frame too large"));
    }
    let mut payload = Vec::new();
    Read::take(r, len as u64).read_to_end(&mut payload)?;
    if payload.len() < len {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    if masked_crc(&head[4..], &payload) != crc {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "frame checksum mismatch"));
    }
    Ok(Some(payload))
}
