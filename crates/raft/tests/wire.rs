use flashkv::log::HEADER;
use lumen_raft::wire::{decode, encode, read_frame, MAX_FRAME, VERSION};
use lumen_raft::{Error, LogEntry, Message, MsgType, Snapshot};
use std::io::{self, Read};
use std::sync::Arc;

/// One message of every type, with every field in use somewhere.
fn samples() -> Vec<Message> {
    let snapshot = Arc::new(Snapshot {
        index: 9,
        term: 3,
        voters: vec![1, 2, 5],
        data: b"state".to_vec(),
    });
    let mut append = Message::append_entries(
        1,
        2,
        4,
        7,
        3,
        vec![
            LogEntry::new(8, 4, b"payload".to_vec()),
            LogEntry::config(9, 4, &[1, 2, 3]),
            LogEntry::new(10, 4, Vec::new()),
        ],
        8,
    );
    (append.leader_last_index, append.read_ctx, append.lc) = (10, 77, u64::MAX);
    let mut snap = Message::install_snapshot(1, 2, 4, snapshot, 9);
    snap.leader_last_index = 12;
    let mut reply = Message::append_entries_reply(2, 1, 4, true, 10);
    reply.read_ctx = 77;
    let mut empty_voters = Message::install_snapshot(1, 2, 4, Arc::new(Snapshot::default()), 0);
    empty_voters.lc = 5;
    let whole = Arc::new(Snapshot {
        index: 9,
        term: 3,
        voters: vec![1, 2, 5],
        data: b"state of it".to_vec(),
    });
    let chunk = Message::install_snapshot_chunk(1, 2, 4, &whole, (3, 8), 9);
    let progress = Message::install_snapshot_progress(2, 1, 4, 9, (8, 11));
    vec![
        Message::request_vote(1, 2, 5, 10, 4),
        Message::request_vote_reply(2, 1, 5, true),
        Message::request_vote_reply(2, 1, 5, false),
        append,
        reply,
        Message::append_entries_reply(2, 1, 4, false, 3),
        Message::pre_vote(1, 2, 6, 10, 4),
        Message::pre_vote_reply(2, 1, 6, true),
        snap,
        Message::install_snapshot_reply(2, 1, 4, true, 9),
        empty_voters,
        chunk,
        progress,
        Message::timeout_now(1, 2, 6),
    ]
}

/// The payload of an encoded message.
fn payload(m: &Message) -> Vec<u8> {
    let framed = encode(m);
    read_frame(&mut &framed[..], MAX_FRAME).unwrap().unwrap()
}

#[test]
fn every_message_roundtrips() {
    for m in samples() {
        assert_eq!(decode(&payload(&m)).unwrap(), m, "{m:?}");
    }

    let mut stream = Vec::new();
    for m in samples() {
        stream.extend(encode(&m));
    }
    let mut r = &stream[..];
    for m in samples() {
        assert_eq!(decode(&read_frame(&mut r, MAX_FRAME).unwrap().unwrap()).unwrap(), m);
    }
    assert_eq!(read_frame(&mut r, MAX_FRAME).unwrap(), None);
}

#[test]
fn any_prefix_of_a_message_is_an_error_not_a_panic() {
    for m in samples() {
        let p = payload(&m);
        let len = p.len();
        for n in 0..len {
            assert!(decode(&p[..n]).is_err(), "{n} of {len} bytes of {m:?}");
        }
        let mut long = p.clone();
        long.push(0);
        assert!(matches!(
            decode(&long),
            Err(Error::BadMessage("truncated or trailing bytes"))
        ));
    }
}

#[test]
fn malformed_payloads_are_named() {
    let good = payload(&samples()[3]);
    let with = |at: usize, v: u8| {
        let mut p = good.clone();
        p[at] = v;
        decode(&p)
    };
    assert!(matches!(
        with(0, VERSION + 1),
        Err(Error::BadMessage("unknown version"))
    ));
    assert!(
        matches!(with(0, 1), Err(Error::BadMessage("unknown version"))),
        "the old format"
    );
    assert!(matches!(with(1, 9), Err(Error::BadMessage("unknown message type"))));
    assert!(matches!(with(2, 4), Err(Error::BadMessage("unknown flags"))));
    // The first entry's kind byte follows the header, the entry count
    // (1 byte) and the entry's index and term.
    let kind = 3 + 12 * 8 + 1 + 16;
    assert_eq!(good[kind], 0);
    assert!(matches!(with(kind, 2), Err(Error::BadMessage("unknown entry kind"))));
    // The snapshot flag is the last byte of a message without one.
    let last = good.len() - 1;
    assert!(matches!(with(last, 2), Err(Error::BadMessage("unknown snapshot flag"))));
    // A snapshot with a voter list that is not one.
    let snap = payload(&samples()[8]);
    let voters_at = snap.len() - b"state".len() - 1 - 3 * 8 - 1;
    assert_eq!(snap[voters_at], 24, "length of the voter list");
    let mut p = snap.clone();
    p[voters_at + 1..voters_at + 9].copy_from_slice(&9u64.to_le_bytes());
    assert!(matches!(decode(&p), Err(Error::BadMessage("snapshot voters"))));
    // A count that promises more entries than there are bytes.
    let mut excessive_count = payload(&Message::request_vote(1, 2, 3, 4, 5));
    excessive_count[3 + 12 * 8] = 0x7f;
    assert!(decode(&excessive_count).is_err());
}

#[test]
fn a_bit_flip_anywhere_in_a_frame_is_detected() {
    for m in samples() {
        let framed = encode(&m);
        for bit in 0..framed.len() * 8 {
            let mut f = framed.clone();
            f[bit / 8] ^= 1 << (bit % 8);
            assert!(read_frame(&mut &f[..], MAX_FRAME).is_err(), "bit {bit} of {m:?}");
        }
    }
}

#[test]
fn frames_are_bounded_and_may_not_be_cut_short() {
    let framed = encode(&samples()[3]);
    let n = framed.len() - HEADER;
    // Too large for the limit: refused before the data is read.
    let err = read_frame(&mut &framed[..], n - 1).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(read_frame(&mut &framed[..], n).unwrap().is_some());
    // An empty stream is a clean end; any cut inside a frame is not.
    assert_eq!(read_frame(&mut &[][..], MAX_FRAME).unwrap(), None);
    for cut in 1..framed.len() {
        let truncated_error = read_frame(&mut &framed[..cut], MAX_FRAME).unwrap_err();
        assert_eq!(truncated_error.kind(), io::ErrorKind::UnexpectedEof, "cut at {cut}");
    }
    // A length that lies (4 GiB, and only a few bytes follow) costs nothing.
    let mut lie = framed.clone();
    lie[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(read_frame(&mut &lie[..], MAX_FRAME).is_err());

    struct Dribble<'a>(&'a [u8]);
    impl Read for Dribble<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.0.len().min(buf.len()).min(3);
            buf[..n].copy_from_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Ok(n)
        }
    }
    let got = read_frame(&mut Dribble(&framed), MAX_FRAME).unwrap().unwrap();
    assert_eq!(decode(&got).unwrap(), samples()[3]);

    struct Broken;
    impl Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("reset"))
        }
    }
    assert_eq!(read_frame(&mut Broken, MAX_FRAME).unwrap_err().to_string(), "reset");

    struct BreaksAfterHeader(Vec<u8>);
    impl Read for BreaksAfterHeader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.0.is_empty() {
                return Err(io::Error::other("reset"));
            }
            let n = self.0.len().min(buf.len());
            buf[..n].copy_from_slice(&self.0[..n]);
            self.0.drain(..n);
            Ok(n)
        }
    }
    let torn = BreaksAfterHeader(framed[..HEADER + 2].to_vec());
    assert_eq!(read_frame(&mut { torn }, MAX_FRAME).unwrap_err().to_string(), "reset");
}

#[test]
fn type_codes_roundtrip() {
    for (code, kind) in [
        (0, MsgType::RequestVote),
        (1, MsgType::RequestVoteReply),
        (2, MsgType::AppendEntries),
        (3, MsgType::AppendEntriesReply),
        (4, MsgType::PreVote),
        (5, MsgType::PreVoteReply),
        (6, MsgType::InstallSnapshot),
        (7, MsgType::InstallSnapshotReply),
        (8, MsgType::TimeoutNow),
    ] {
        let message = samples()
            .into_iter()
            .find(|sample| sample.msg_type == kind)
            .expect("fixture contains every message type");
        let encoded = payload(&message);
        assert_eq!(encoded[1], code, "stable wire code for {kind:?}");
        assert_eq!(decode(&encoded).expect("valid message").msg_type, kind);
    }
    let mut unknown = payload(&Message::request_vote(1, 2, 3, 4, 5));
    unknown[1] = 9;
    assert!(matches!(
        decode(&unknown),
        Err(Error::BadMessage("unknown message type"))
    ));
}
