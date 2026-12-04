use lumen_pcapfast::pcap::*;
mod support;
use lumen_pcapfast::synth::{write_pcap_header, write_pcap_record};

fn file(big_endian: bool, nanos: bool, recs: &[(u64, &[u8])]) -> Vec<u8> {
    let mut v = Vec::new();
    write_pcap_header(&mut v, big_endian, nanos, 65535, 1).unwrap();
    for (ts, d) in recs {
        write_pcap_record(&mut v, big_endian, nanos, *ts, d.len() as u32 + 4, d).unwrap();
    }
    v
}

#[test]
fn header_variants() {
    for be in [false, true] {
        for ns in [false, true] {
            let v = file(be, ns, &[]);
            let h = parse_header(&v).unwrap();
            assert_eq!(
                h,
                PcapHeader {
                    big_endian: be,
                    nanos: ns,
                    snaplen: 65535,
                    linktype: 1
                }
            );
        }
    }
    assert!(support::err_kind(parse_header(&[0; 10])).starts_with("Malformed"));
    assert_eq!(support::err_kind(parse_header(&[0x0a; 24])), "BadMagic(168430090)");
    assert_eq!(classify_magic(0), None);
}

#[test]
fn iterate_records_and_torn_tail() {
    for (be, ns) in [(false, false), (true, true), (false, true), (true, false)] {
        let v = file(be, ns, &[(1_500_000_123_000, b"abc"), (2_000_000_000_000, b"defgh")]);
        let mut it = Records::new(&v).unwrap();
        assert_eq!(it.header().linktype, 1);
        let a = it.next().unwrap();
        assert_eq!((a.ts_ns, a.orig_len, a.data), (1_500_000_123_000, 7, &b"abc"[..]));
        assert_eq!(it.next().unwrap().data, b"defgh");
        assert!(it.next().is_none());
        assert!(!it.torn());
        assert_eq!(it.offset(), v.len());
        for cut in [v.len() - 1, v.len() - 6, v.len() - 13] {
            let mut truncated_records = Records::new(&v[..cut]).expect("header remains intact");
            assert_eq!(truncated_records.by_ref().count(), 1);
            assert!(truncated_records.torn());
        }
    }
    assert!(Records::new(&[]).is_err());
}

#[test]
fn parse_range_stops_at_end_or_torn() {
    let v = file(false, false, &[(1_000, b"a"), (2_000, b"bb"), (3_000, b"ccc")]);
    let hdr = parse_header(&v).unwrap();
    let mut seen = Vec::new();
    let (stop, torn) = parse_range(&v, &hdr, GLOBAL_HEADER_LEN, 42, &mut |lt, ts, ol, d| {
        seen.push((lt, ts, ol, d.len()));
    });
    assert_eq!((stop, torn), (GLOBAL_HEADER_LEN + 17 + 18, false));
    assert_eq!(seen, vec![(1, 1_000, 5, 1), (1, 2_000, 6, 2)]);
    assert_eq!(
        parse_range(&v, &hdr, GLOBAL_HEADER_LEN, usize::MAX, &mut |_, _, _, _| {}),
        (v.len(), false)
    );
    let cut = &v[..v.len() - 1];
    let (truncated_stop, truncated_tail) = parse_range(cut, &hdr, GLOBAL_HEADER_LEN, cut.len(), &mut |_, _, _, _| {});
    assert!(truncated_tail && truncated_stop == GLOBAL_HEADER_LEN + 35);
}

#[test]
fn resync_finds_real_boundaries() {
    let recs: Vec<(u64, Vec<u8>)> = (0..20u64).map(|i| (i * 1_000, vec![0xee; 30 + i as usize])).collect();
    let refs: Vec<(u64, &[u8])> = recs.iter().map(|(t, d)| (*t, d.as_slice())).collect();
    let v = file(false, false, &refs);
    let hdr = parse_header(&v).unwrap();
    let mut starts = vec![GLOBAL_HEADER_LEN];
    for r in &recs[..19] {
        starts.push(starts.last().unwrap() + 16 + r.1.len());
    }
    for from in [GLOBAL_HEADER_LEN, GLOBAL_HEADER_LEN + 1, 100, 400, starts[18] + 1] {
        let found = find_next_record(&v, from, &hdr).unwrap();
        assert_eq!(found, *starts.iter().find(|&&s| s >= from).unwrap());
    }
    assert_eq!(find_next_record(&v, starts[19] + 1, &hdr), None);
    // a torn tail never anchors a chunk boundary
    assert!(!chain_ok(&v[..v.len() - 3], starts[19], &hdr));
    assert!(chain_ok(&v[..starts[19]], starts[18], &hdr));
    // implausible: zero caplen, frac too large, caplen > orig, caplen > snaplen
    let mut z = v.clone();
    z[starts[0] + 8..starts[0] + 12].copy_from_slice(&0u32.to_le_bytes());
    assert!(!chain_ok(&z, starts[0], &hdr));
    let mut f = v.clone();
    f[starts[0] + 4..starts[0] + 8].copy_from_slice(&1_000_000u32.to_le_bytes());
    assert!(!chain_ok(&f, starts[0], &hdr));
    let mut o = v.clone();
    o[starts[0] + 12..starts[0] + 16].copy_from_slice(&1u32.to_le_bytes());
    assert!(!chain_ok(&o, starts[0], &hdr));
    let small = PcapHeader { snaplen: 10, ..hdr };
    assert!(!chain_ok(&v, starts[0], &small));
    let zero = PcapHeader { snaplen: 0, ..hdr };
    assert!(chain_ok(&v, starts[0], &zero));
    let nano = PcapHeader { nanos: true, ..hdr };
    assert!(chain_ok(&f, starts[0], &nano));
}
