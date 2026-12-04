use lumen_pcapfast::Error;
use std::error::Error as _;
use std::io;

#[test]
fn display_source_and_from() {
    let io: Error = io::Error::other("boom").into();
    assert!(io.to_string().contains("boom"));
    assert!(io.source().is_some());
    let bad = Error::BadMagic(0xdead_beef);
    assert!(bad.to_string().contains("0xdeadbeef"));
    assert!(bad.source().is_none());
    let m = Error::Malformed { offset: 42, what: "x" };
    assert_eq!(m.to_string(), "malformed capture at byte 42: x");
    assert!(format!("{m:?}").contains("Malformed"));
}
