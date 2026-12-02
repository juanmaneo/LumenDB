#![allow(clippy::unwrap_used)] // Integration tests use unwrap as assertions.

#[path = "io_support/mod.rs"]
mod io_support;

use lumen_flashkv::env::{Env, FaultEnv, OsEnv};
use lumen_flashkv::log;
use lumen_flashkv::manifest::*;
use lumen_flashkv::version::VersionEdit;
use std::sync::Arc;

/// A payload byte of the first record.
const HEADER_OFFSET_IN_FIRST_PAYLOAD: usize = log::HEADER;

#[test]
fn names_roundtrip() {
    for kind in [FileKind::Log, FileKind::Table, FileKind::Manifest, FileKind::Temp] {
        assert_eq!(parse_file_name(&file_name(kind, 42)), Some((kind, 42)));
    }
    for bad in ["LOCK", "CURRENT", "x.log", "1.txt", "MANIFEST-x", "noext"] {
        assert_eq!(parse_file_name(bad), None, "{bad}");
    }
}

#[test]
fn create_append_recover() {
    let d = io_support::temp_dir("manifest").unwrap();
    let env = OsEnv;
    env.create_dir_all(&d).unwrap();
    assert!(recover(&env, &d).unwrap().is_none());
    let snap = VersionEdit {
        next_file: Some(5),
        ..Default::default()
    };
    let mut m = Manifest::create(&env, &d, 3, &snap).unwrap();
    assert_eq!(m.number(), 3);
    m.append(&VersionEdit {
        last_seq: Some(9),
        ..Default::default()
    })
    .unwrap();
    assert!(m.size() > 0);
    let (n, st) = recover(&env, &d).unwrap().unwrap();
    assert_eq!((n, st.next_file, st.last_seq), (3, Some(5), Some(9)));

    let mp = d.join(file_name(FileKind::Manifest, 3));
    let mut bytes = std::fs::read(&mp).unwrap();
    bytes.extend_from_slice(&[1, 2, 3]);
    std::fs::write(&mp, &bytes).unwrap();
    assert!(recover(&env, &d).unwrap().is_some());

    let mut flipped = bytes.clone();
    flipped[HEADER_OFFSET_IN_FIRST_PAYLOAD] ^= 1;
    std::fs::write(&mp, &flipped).unwrap();
    assert!(
        recover(&env, &d)
            .unwrap_err()
            .to_string()
            .contains("damaged record at offset 0")
    );
    std::fs::write(&mp, &bytes).unwrap();
    // a record that frames correctly but does not decode
    let mut bytes = std::fs::read(&mp).unwrap();
    bytes.truncate(bytes.len() - 3);
    log::frame(&mut bytes, &[99]);
    std::fs::write(&mp, &bytes).unwrap();
    assert!(recover(&env, &d).is_err());

    std::fs::write(&mp, b"").unwrap();
    assert!(recover(&env, &d).unwrap_err().to_string().contains("snapshot"));

    std::fs::write(d.join(CURRENT), b"MANIFEST-000003").unwrap();
    assert!(recover(&env, &d).is_err());
    std::fs::write(d.join(CURRENT), b"000003.log\n").unwrap();
    assert!(recover(&env, &d).is_err());
    std::fs::write(d.join(CURRENT), b"MANIFEST-000004\n").unwrap();
    assert!(recover(&env, &d).is_err());
}

#[test]
fn io_faults_surface() {
    let d = io_support::temp_dir("manifest-faults").unwrap();
    let env = FaultEnv::new(Arc::new(OsEnv));
    env.create_dir_all(&d).unwrap();
    let mut n = 0;
    loop {
        env.fail_after(n);
        let r = Manifest::create(&env, &d, 1, &VersionEdit::default()).and_then(|mut m| {
            m.append(&VersionEdit::default())?;
            recover(&env, &d)
        });
        env.heal();
        if r.is_ok() {
            break;
        }
        n += 1;
    }
    assert!(n >= 8);
}
