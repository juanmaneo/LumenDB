#![allow(clippy::unwrap_used)] // Integration tests use unwrap as assertions.

use lumen_flashkv::env::Env;
use lumen_flashkv::log::*;
use lumen_flashkv::memenv::MemEnv;

use std::path::Path;

#[test]
fn frame_parse_roundtrip_and_torn_tails() {
    let mut buf = Vec::new();
    frame(&mut buf, b"one");
    frame(&mut buf, b"");
    frame(&mut buf, &[9u8; 1000]);
    let (recs, end) = parse(&buf);
    assert_eq!(recs.len(), 3);
    assert_eq!(recs[0], b"one");
    assert!(recs[1].is_empty());
    assert_eq!(end, buf.len());

    for cut in 0..buf.len() {
        let (r, e) = parse(&buf[..cut]);
        assert!(r.len() < 3);
        assert!(e <= cut);
    }
    // flipped payload byte stops parsing at that record
    let mut bad = buf.clone();
    bad[HEADER + 3 + HEADER + HEADER + 10] ^= 1;
    assert_eq!(parse(&bad).0.len(), 2);
    // huge length field
    let mut huge = buf.clone();
    huge[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
    assert_eq!(parse(&huge), (vec![], 0));
}

#[test]
fn torn_tails_are_told_from_corruption() {
    let mut buf = Vec::new();
    frame(&mut buf, b"one");
    frame(&mut buf, &[7u8; 100]);
    frame(&mut buf, b"three");
    let classify = |b: &[u8]| tail(b, parse(b).1);
    assert_eq!(classify(&buf), Tail::Clean);

    for cut in 1..buf.len() {
        let t = classify(&buf[..cut]);
        assert!(t == Tail::Clean || t == Tail::Torn, "cut {cut}: {t:?}");
    }

    let mut zeros = buf.clone();
    zeros.extend_from_slice(&[0; 64]);
    assert_eq!(classify(&zeros), Tail::Torn);

    for i in 0..buf.len() {
        for bit in 0..8 {
            let mut bad = buf.clone();
            bad[i] ^= 1 << bit;
            assert_eq!(classify(&bad), Tail::Corrupt, "byte {i} bit {bit}");
        }
    }
    // The one blind spot: the last record's length flipped beyond the end
    // of the file, then zero fill. That looks exactly like a torn write.
    let mut last = buf.clone();
    let n = last.len();
    last[n - 5 - 2] ^= 0x10;
    assert_eq!(classify(&last), Tail::Corrupt);
    last.extend_from_slice(&[0; 16]);
    assert_eq!(classify(&last), Tail::Torn);
    // An earlier record's length: the intact record after it is found.
    let mut first = buf.clone();
    first[6] ^= 0x10;
    assert_eq!(classify(&first), Tail::Corrupt);

    assert_eq!(parse_checked(&zeros, "log").unwrap().len(), 3);
    assert_eq!(
        parse_checked(&first, "log 7").unwrap_err().to_string(),
        "corruption: log 7: damaged record at offset 0"
    );
}

#[test]
fn writer_appends_and_syncs() {
    let env = MemEnv::new();
    let d = Path::new("/log-writer");
    env.create_dir_all(d).unwrap();
    let p = d.join("log");
    let mut w = LogWriter::new(env.create(&p).unwrap());
    w.add(b"a", false).unwrap();
    w.add(b"bb", true).unwrap();
    w.sync().unwrap();
    assert_eq!(w.size(), (HEADER * 2 + 3) as u64);
    let data = env.read_all(&p).unwrap();
    assert_eq!(parse(&data).0, vec![&b"a"[..], b"bb"]);
    env.fail_after(1);
    assert!(w.add(b"c", true).is_err());
    assert!(w.sync().is_err());
    env.fail_after(0);
    assert!(w.add(b"c", false).is_err());
}
