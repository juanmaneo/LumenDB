use lumen_pcapfast::reader::*;
use std::fs::File;
use std::time::Duration;
mod support;
use lumen_pcapfast::synth::{frame, SynthOptions};
use lumen_pcapfast::synth::{generate, write_ng_epb, write_ng_idb, write_ng_shb, write_pcap_header, write_pcap_record};

fn synth(format: Format, nanos: bool, be: bool, packets: u64) -> Vec<u8> {
    let o = SynthOptions {
        packets,
        format,
        nanos,
        big_endian: be,
        interval_ns: 7_919_000,
        ..Default::default()
    };
    let mut v = Vec::new();
    generate(&o, &mut v).unwrap();
    v
}

fn opts(threads: usize, min_chunk: usize) -> ParseOptions {
    ParseOptions {
        threads,
        min_chunk,
        ..ParseOptions::default()
    }
}

fn same(a: &ParseStats, b: &ParseStats) {
    assert_eq!(
        (a.packets, a.bytes, a.non_ip, a.torn_tail, a.format),
        (b.packets, b.bytes, b.non_ip, b.torn_tail, b.format)
    );
    assert_eq!(a.flows, b.flows);
    assert_eq!(a.timeline, b.timeline);
}

#[test]
fn detect_formats() {
    assert_eq!(
        Format::detect(&synth(Format::Pcap, false, true, 0)).unwrap(),
        Format::Pcap
    );
    assert_eq!(
        Format::detect(&synth(Format::PcapNg, false, false, 0)).unwrap(),
        Format::PcapNg
    );
    assert!(support::err_kind(Format::detect(b"ab")).starts_with("Malformed"));
    assert!(support::err_kind(Format::detect(b"GIF89a")).starts_with("BadMagic"));
}

#[test]
fn parallel_equals_sequential_for_all_variants() {
    for format in [Format::Pcap, Format::PcapNg] {
        for (nanos, be) in [(false, false), (true, false), (false, true), (true, true)] {
            let v = synth(format, nanos, be, 3_000);
            let one = parse_bytes(&v, &opts(1, usize::MAX)).unwrap();
            assert_eq!(one.chunks, 1);
            assert_eq!(one.packets, 3_000);
            assert_eq!(one.timeline.values().map(|x| x.0).sum::<u64>(), 3_000);
            assert!(one.non_ip > 0 && one.flows.len() > 10 && !one.torn_tail);
            for (t, mc) in [(4, 1), (8, 4096), (3, 100_000), (0, 1)] {
                let par = parse_bytes(&v, &opts(t, mc)).unwrap();
                same(&one, &par);
                if mc < 100_000 {
                    assert!(par.chunks > 1, "{format:?} t{t} mc{mc}");
                }
            }
        }
    }
}

#[test]
fn torn_tails_are_flagged_not_errors() {
    for format in [Format::Pcap, Format::PcapNg] {
        let v = synth(format, false, false, 500);
        let full = parse_bytes(&v, &opts(1, usize::MAX)).unwrap();
        let cut = &v[..v.len() - 7];
        let seq = parse_bytes(cut, &opts(1, usize::MAX)).unwrap();
        assert!(seq.torn_tail);
        assert_eq!(seq.packets, full.packets - 1);
        same(&seq, &parse_bytes(cut, &opts(6, 512)).unwrap());
    }
}

#[test]
fn false_resync_point_falls_back_to_sequential() {
    // A big packet whose payload hides three fake-but-plausible records
    // ending exactly where the real next record starts.
    let mut fake = Vec::new();
    for _ in 0..3 {
        write_pcap_record(&mut fake, false, false, 5_000, 40, &[0x11; 20]).unwrap();
    }
    let mut payload = vec![0xff; 600];
    payload.extend_from_slice(&fake);
    let mut v = Vec::new();
    write_pcap_header(&mut v, false, false, 65535, 1).unwrap();
    write_pcap_record(&mut v, false, false, 1_000, payload.len() as u32, &payload).unwrap();
    for i in 0..5u32 {
        let f = frame(i, 30, false);
        write_pcap_record(&mut v, false, false, 2_000, f.len() as u32, &f).unwrap();
    }
    let seq = parse_bytes(&v, &opts(1, usize::MAX)).unwrap();
    assert_eq!(seq.packets, 6);
    let par = parse_bytes(&v, &opts(2, 100)).unwrap();
    assert_eq!(par.chunks, 1);
    same(&seq, &par);
    // trailing garbage: no resync point is found in it, it is a torn tail
    v.extend_from_slice(&[0xff; 1000]);
    let torn = parse_bytes(&v, &opts(1, usize::MAX)).unwrap();
    assert!(torn.torn_tail && torn.packets == 6);
    same(&torn, &parse_bytes(&v, &opts(3, 100)).unwrap());
}

#[test]
fn errors_surface() {
    assert!(support::err_kind(parse_bytes(&[], &opts(1, 1))).starts_with("Malformed"));
    assert!(support::err_kind(parse_bytes(&[0xd4, 0xc3, 0xb2, 0xa1, 0], &opts(1, 1))).starts_with("Malformed"));
    // the header scan rejects a later section's bad byte-order magic
    let mut ng = Vec::new();
    write_ng_shb(&mut ng, false).unwrap();
    write_ng_shb(&mut ng, false).unwrap();
    let half = ng.len() / 2;
    ng[half + 8] = 0;
    assert!(parse_bytes(&ng, &opts(1, 1)).is_err());
    // scan accepts the EPB, the chunk parser rejects its unknown interface
    let mut epb = Vec::new();
    write_ng_shb(&mut epb, false).unwrap();
    write_ng_idb(&mut epb, false, 1, 0, None).unwrap();
    write_ng_epb(&mut epb, false, 0, 0, 3, b"abc").unwrap();
    write_ng_epb(&mut epb, false, 7, 0, 3, b"abc").unwrap();
    assert!(parse_bytes(&epb, &opts(4, 1)).is_err());
}

#[test]
fn timeline_buckets_treat_zero_width_as_one_nanosecond() {
    let mut capture = Vec::new();
    write_pcap_header(&mut capture, false, true, 65535, 1).expect("write a nanosecond pcap header");
    let options = ParseOptions {
        bucket_ns: 0,
        ..opts(1, usize::MAX)
    };
    let empty = parse_bytes(&capture, &options).expect("parse an empty capture");
    assert!(empty.timeline.is_empty(), "an empty capture must have no buckets");
    for (timestamp, wire_len) in [(5, 10), (5, 10), (3, 1), (5, 2)] {
        write_pcap_record(&mut capture, false, true, timestamp, wire_len, &[]).expect("write a non-IP packet record");
    }
    let stats = parse_bytes(&capture, &options).expect("parse nanosecond packet timestamps");
    assert_eq!(
        stats.timeline[&5],
        (3, 22),
        "revisiting a bucket must accumulate its packets and bytes"
    );
    assert_eq!(
        stats.timeline[&3],
        (1, 1),
        "out-of-order timestamps must retain their own bucket"
    );
    assert_eq!(stats.non_ip, 4, "empty packet payloads must be counted as non-IP");
}

#[test]
fn file_and_reader_entry_points() {
    let dir = std::env::temp_dir().join(format!("pcapfast-reader-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("x.pcapng");
    let v = synth(Format::PcapNg, true, false, 1_000);
    std::fs::write(&path, &v).unwrap();
    let f = parse_file(&path, &ParseOptions::default()).unwrap();
    assert_eq!((f.packets, f.format), (1_000, Format::PcapNg));
    assert!(f.elapsed > Duration::ZERO);
    same(&f, &parse_reader(&mut &v[..], &ParseOptions::default()).unwrap());
    same(&f, &parse_reader_parallel(&mut &v[..], &opts(4, 1)).unwrap());
    let empty = dir.join("empty.pcap");
    std::fs::write(&empty, b"").unwrap();
    assert!(support::err_kind(parse_file(&empty, &ParseOptions::default())).starts_with("Malformed"));
    assert!(support::err_kind(parse_file(&dir.join("missing"), &ParseOptions::default())).starts_with("Io"));
    // a directory opens fine but can be neither mapped nor read
    assert!(support::err_kind(parse_file(&dir, &ParseOptions::default())).starts_with("Io"));
    let mut d = File::open(&dir).unwrap();
    assert!(support::err_kind(parse_reader(&mut d, &ParseOptions::default())).starts_with("Io"));
    std::fs::remove_dir_all(&dir).unwrap();
}
