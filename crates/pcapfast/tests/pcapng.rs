use lumen_pcapfast::pcapng::*;
use lumen_pcapfast::synth::{write_ng_block, write_ng_epb, write_ng_idb, write_ng_shb, write_ng_spb};

fn sample(be: bool) -> Vec<u8> {
    let mut v = Vec::new();
    write_ng_shb(&mut v, be).unwrap();
    write_ng_idb(&mut v, be, 1, 0, None).unwrap();
    write_ng_idb(&mut v, be, 101, 128, Some(9)).unwrap();
    write_ng_epb(&mut v, be, 0, 1_500_000, 60, b"hello").unwrap();
    write_ng_block(&mut v, be, 0x0bad, &[1, 2, 3, 4]).unwrap();
    write_ng_epb(&mut v, be, 1, 2_000_000_007, 7, b"abcdefg").unwrap();
    write_ng_spb(&mut v, be, 3, b"xyz").unwrap();
    v
}

type Pkt = (u32, u64, u32, Vec<u8>);

fn sink(_: u32, _: u64, _: u32, _: &[u8]) {}

fn collect(buf: &[u8]) -> (Vec<Pkt>, NgStats) {
    let mut out = Vec::new();
    let st = parse_range(buf, 0, buf.len(), NgState::default(), &mut |lt, ts, ol, d| {
        out.push((lt, ts, ol, d.to_vec()));
    })
    .unwrap();
    (out, st)
}

#[test]
fn tsres_decoding() {
    assert_eq!(TsRes::from_option(6), Some(TsRes::MICROS));
    assert_eq!(TsRes::from_option(9).unwrap().to_ns(5), 5);
    assert_eq!(TsRes::from_option(3).unwrap().to_ns(5), 5_000_000);
    let p = TsRes::from_option(12).unwrap();
    assert_eq!((p.units_per_sec(), p.to_ns(5_000)), (1_000_000_000_000, 5));
    let b = TsRes::from_option(0x80 | 10).unwrap();
    assert_eq!(b.to_ns(1024), 1_000_000_000);
    assert_eq!(TsRes::from_option(0x80).unwrap().to_ns(2), 2_000_000_000);
    assert_eq!(TsRes::from_option(20), None);
    assert_eq!(TsRes::from_option(0x80 | 64), None);
}

#[test]
fn parses_both_byte_orders() {
    for be in [false, true] {
        let v = sample(be);
        let (pkts, st) = collect(&v);
        assert_eq!(
            st,
            NgStats {
                blocks: 7,
                end_offset: v.len(),
                torn: false
            }
        );
        assert_eq!(pkts[0], (1, 1_500_000_000, 60, b"hello".to_vec()));
        assert_eq!(pkts[1], (101, 2_000_000_007, 7, b"abcdefg".to_vec()));
        assert_eq!(pkts[2], (1, 0, 3, b"xyz".to_vec()));
    }
}

#[test]
fn spb_respects_snaplen_and_new_sections_reset_state() {
    let mut v = Vec::new();
    write_ng_shb(&mut v, false).unwrap();
    write_ng_idb(&mut v, false, 1, 2, None).unwrap();
    write_ng_spb(&mut v, false, 10, b"abcd").unwrap();
    write_ng_shb(&mut v, true).unwrap();
    write_ng_idb(&mut v, true, 113, 0, Some(0x80 | 20)).unwrap();
    write_ng_epb(&mut v, true, 0, 1 << 20, 9, b"q").unwrap();
    let (pkts, _) = collect(&v);
    assert_eq!(pkts[0], (1, 0, 10, b"ab".to_vec()));
    assert_eq!(pkts[1], (113, 1_000_000_000, 9, b"q".to_vec()));
    // the second section forgot interface 1 of the first one
    let mut w = v.clone();
    write_ng_epb(&mut w, true, 1, 0, 1, b"z").unwrap();
    assert!(parse_range(&w, 0, w.len(), NgState::default(), &mut sink).is_err());
}

#[test]
fn torn_tails_stop_cleanly() {
    let v = sample(false);
    let full = collect(&v).1;
    for cut in 1..v.len() {
        let r = parse_range(&v[..cut], 0, cut, NgState::default(), &mut sink);
        let st = r.unwrap();
        assert!(st.end_offset <= cut);
        assert_eq!(st.torn, st.end_offset < cut, "cut {cut}");
        assert!(st.blocks <= full.blocks);
    }
}

fn expect_err(v: &[u8], what: &str) {
    let e = parse_range(v, 0, v.len(), NgState::default(), &mut sink).unwrap_err();
    assert!(e.to_string().contains(what), "{e} vs {what}");
}

#[test]
fn malformed_blocks() {
    let mut shb = Vec::new();
    write_ng_shb(&mut shb, false).unwrap();
    let mut bad_bom = shb.clone();
    bad_bom[8] = 0;
    expect_err(&bad_bom, "byte-order");
    let mut bad_len = shb.clone();
    bad_len[4] = 13;
    expect_err(&bad_len, "block length");
    let mut tiny_len = shb.clone();
    tiny_len[4..8].copy_from_slice(&8u32.to_le_bytes());
    expect_err(&tiny_len, "block length");
    let mut bad_trailer = shb.clone();
    let n = bad_trailer.len();
    bad_trailer[n - 4] ^= 0x40;
    expect_err(&bad_trailer, "trailing");
    let with = |ty: u32, body: &[u8]| {
        let mut v = shb.clone();
        write_ng_block(&mut v, false, ty, body).unwrap();
        v
    };
    expect_err(&with(BT_IDB, &[1, 0, 0, 0]), "IDB too short");
    let mut opt_over = vec![1, 0, 0, 0, 0, 0, 0, 0];
    opt_over.extend_from_slice(&[9, 0, 8, 0, 6, 0, 0, 0]);
    expect_err(&with(BT_IDB, &opt_over), "option overflows");
    let mut bad_res = vec![1, 0, 0, 0, 0, 0, 0, 0];
    bad_res.extend_from_slice(&[9, 0, 1, 0, 99, 0, 0, 0]);
    expect_err(&with(BT_IDB, &bad_res), "if_tsresol");
    expect_err(&with(BT_EPB, &[0; 16]), "EPB too short");
    expect_err(&with(BT_EPB, &[0; 20]), "unknown interface");
    expect_err(&with(BT_SPB, &[]), "SPB too short");
    expect_err(&with(BT_SPB, &[0; 4]), "unknown interface");
    let mut epb_over = shb.clone();
    write_ng_idb(&mut epb_over, false, 1, 0, None).unwrap();
    let mut body = vec![0u8; 20];
    body[12] = 200;
    write_ng_block(&mut epb_over, false, BT_EPB, &body).unwrap();
    expect_err(&epb_over, "caplen");
    // IDB options: unknown option skipped, end-of-options honoured, odd tsresol len ignored
    let mut opts = vec![1, 0, 0, 0, 0, 0, 0, 0];
    opts.extend_from_slice(&[2, 0, 3, 0, b'e', b't', b'h', 0]);
    opts.extend_from_slice(&[9, 0, 2, 0, 3, 3, 0, 0]);
    opts.extend_from_slice(&[0, 0, 0, 0]);
    opts.extend_from_slice(&[9, 0, 1, 0, 99, 0, 0, 0]);
    let capture = with(BT_IDB, &opts);
    let scanned = scan(&capture, usize::MAX).expect("scan an IDB containing ignored and terminated options");
    assert_eq!(
        scanned.state.interfaces[0].tsres,
        TsRes::MICROS,
        "ignored options must not replace the default timestamp resolution"
    );
}

#[test]
fn scan_cuts_carry_state() {
    let v = sample(true);
    let s = scan(&v, 1).unwrap();
    assert_eq!(s.cuts.len(), 7);
    assert_eq!((s.end_offset, s.torn), (v.len(), false));
    let mut pkts = Vec::new();
    for (i, (start, st)) in s.cuts.iter().enumerate() {
        let end = s.cuts.get(i + 1).map_or(v.len(), |c| c.0);
        let r = parse_range(&v, *start, end, st.clone(), &mut |lt, ts, ol, d| {
            pkts.push((lt, ts, ol, d.to_vec()))
        });
        assert_eq!(r.unwrap().end_offset, end);
    }
    assert_eq!(pkts, collect(&v).0);
    assert_eq!(scan(&v, 0).unwrap().cuts.len(), 7);
    assert_eq!(scan(&v, usize::MAX).unwrap().cuts.len(), 1);
    let torn = scan(&v[..v.len() - 2], 1).unwrap();
    assert!(torn.torn);
    let mut not_shb = Vec::new();
    write_ng_block(&mut not_shb, false, BT_IDB, &[0; 8]).unwrap();
    assert!(scan(&not_shb, 1).is_err());
    let mut bad_idb = Vec::new();
    write_ng_shb(&mut bad_idb, false).unwrap();
    write_ng_block(&mut bad_idb, false, BT_IDB, &[0; 4]).unwrap();
    assert!(scan(&bad_idb, 1).is_err());
}

#[test]
fn prefix_state_at_offsets() {
    let v = sample(false);
    let (off, st) = prefix_state(&v, 0).unwrap();
    assert_eq!((off, st), (0, NgState::default()));
    let (middle_offset, middle_state) = prefix_state(&v, 40).unwrap();
    assert!(middle_offset >= 40);
    assert_eq!(middle_state.interfaces.len(), 1);
    let (end_offset, end_state) = prefix_state(&v, v.len() + 10).unwrap();
    assert_eq!((end_offset, end_state.interfaces.len()), (v.len(), 2));
    assert!(prefix_state(&[1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 0], 4).is_err());
}
