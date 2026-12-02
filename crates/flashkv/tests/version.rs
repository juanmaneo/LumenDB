#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration test failures are assertions.

mod io_support;

#[path = "io_support/table.rs"]
mod table;

use io_support::temp_dir;
use lumen_flashkv::env::{Env, OsEnv};
use lumen_flashkv::error::Result;
use lumen_flashkv::merge::Entry;
use lumen_flashkv::sstable::{Table, TableOptions};
use lumen_flashkv::version::{FileMeta, LevelOptions, NUM_LEVELS, Version, VersionEdit};
use std::path::PathBuf;
use std::sync::Arc;
use table::{build_table, entry};

// Edit tags of the on-disk version-edit format.
const TAG_DELETE: u8 = 4;
const TAG_ADD: u8 = 5;

fn meta(number: u64, lo: &str, hi: &str, size: u64) -> FileMeta {
    FileMeta {
        number,
        size,
        entries: 1,
        smallest: lo.into(),
        largest: hi.into(),
    }
}

#[test]
fn file_range_overlap_checks_both_inclusive_bounds() {
    let file = FileMeta {
        number: 1,
        size: 10,
        entries: 2,
        smallest: b"b".to_vec(),
        largest: b"d".to_vec(),
    };

    assert!(file.overlaps(b"a", b"c"), "an intersecting range should overlap");
    assert!(!file.overlaps(b"a", b"a"), "a query below the file should not overlap");
    assert!(!file.overlaps(b"e", b"f"), "a query above the file should not overlap");
    assert!(meta(1, "b", "d", 0).overlaps(b"a", b"b"));
    assert!(!meta(1, "b", "d", 0).overlaps(b"e", b"f"));
}

#[test]
fn edit_roundtrip_absorb_and_errors() {
    let e1 = VersionEdit {
        log_number: Some(3),
        next_file: Some(9),
        last_seq: Some(100),
        deleted: vec![(1, 4)],
        added: vec![(0, meta(5, "a", "z", 10)), (2, meta(6, "b", "c", 20))],
    };
    assert_eq!(VersionEdit::decode(&e1.encode()).unwrap(), e1);
    assert_eq!(VersionEdit::decode(&[]).unwrap(), VersionEdit::default());
    assert!(VersionEdit::decode(&[99]).unwrap_err().to_string().contains("tag"));
    assert!(VersionEdit::decode(&[TAG_ADD, 1]).is_err());
    assert!(
        VersionEdit::decode(&[TAG_DELETE, 7, 1])
            .unwrap_err()
            .to_string()
            .contains("level")
    );
    assert!(VersionEdit::decode(&[TAG_ADD, 9, 1, 1, 1, 0, 0]).is_err());
    let mut acc = VersionEdit::default();
    acc.absorb(&e1);
    acc.absorb(&VersionEdit {
        last_seq: Some(200),
        deleted: vec![(0, 5)],
        ..Default::default()
    });
    assert_eq!(acc.log_number, Some(3));
    assert_eq!(acc.last_seq, Some(200));
    assert_eq!(acc.added.len(), 1);
}

struct Fixture {
    dir: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        Fixture {
            dir: temp_dir(name).unwrap(),
        }
    }

    fn file(&self, number: u64, entries: &[Entry]) -> FileMeta {
        let p = self.dir.join(format!("{number}.sst"));
        let info = build_table(&OsEnv, &p, entries, TableOptions::default()).unwrap();
        FileMeta {
            number,
            size: info.size,
            entries: info.entries,
            smallest: info.smallest,
            largest: info.largest,
        }
    }

    fn open(&self) -> impl Fn(&FileMeta) -> Result<Arc<Table>> + '_ {
        |m| {
            Ok(Arc::new(Table::open(
                OsEnv.open(&self.dir.join(format!("{}.sst", m.number)))?,
            )?))
        }
    }
}

#[test]
fn layered_lookups_and_sources() {
    let fx = Fixture::new("version-get");
    let l0_old = fx.file(1, &[entry("k", 1, Some("old")), entry("m", 2, Some("m2"))]);
    let l0_new = fx.file(2, &[entry("k", 5, Some("new")), entry("x", 6, None)]);
    let l1a = fx.file(3, &[entry("a", 0, Some("a0")), entry("c", 0, Some("c0"))]);
    let l1b = fx.file(4, &[entry("p", 0, Some("p0")), entry("x", 0, Some("x0"))]);
    let edit = VersionEdit {
        added: vec![(0, l0_old), (0, l0_new), (1, l1b), (1, l1a)],
        ..Default::default()
    };
    let open = fx.open();
    let v = Version::default().with_edit(&edit, &open).unwrap();
    assert_eq!(v.num_files(), 4);
    assert_eq!(v.levels[0][0].meta.number, 2);
    assert_eq!(v.levels[1][0].meta.number, 3);
    assert!(v.level_bytes(1) > 0);
    assert_eq!(v.get(b"k", 9).unwrap(), Some((5, Some(b"new".to_vec()))));
    assert_eq!(v.get(b"k", 3).unwrap(), Some((1, Some(b"old".to_vec()))));
    assert_eq!(v.get(b"x", 9).unwrap(), Some((6, None)));
    assert_eq!(v.get(b"c", 9).unwrap(), Some((0, Some(b"c0".to_vec()))));
    assert_eq!(v.get(b"b", 9).unwrap(), None); // in a1's range, absent
    assert_eq!(v.get(b"d", 9).unwrap(), None); // between files
    assert_eq!(v.get(b"z", 9).unwrap(), None); // past everything
    assert_eq!(v.sources(b"", None).len(), 4);
    assert_eq!(v.sources(b"n", Some(b"q")).len(), 2);
    assert_eq!(v.overlapping(1, b"b", b"b").len(), 1);
    let snap = v.snapshot_edit();
    assert_eq!(snap.added.len(), 4);
    let v2 = v
        .with_edit(
            &VersionEdit {
                deleted: vec![(0, 1), (1, 3)],
                ..Default::default()
            },
            &open,
        )
        .unwrap();
    assert_eq!(v2.num_files(), 2);
    let bad = VersionEdit {
        added: vec![(1, meta(77, "a", "b", 1))],
        ..Default::default()
    };
    assert!(v.with_edit(&bad, &open).is_err());
    std::fs::write(fx.dir.join("78.sst"), b"not a table").unwrap();
    assert!(open(&meta(78, "a", "b", 1)).is_err());
}

#[test]
fn get_propagates_table_errors() {
    let fx = Fixture::new("version-err");
    let m0 = fx.file(1, &[entry("k", 1, Some("v"))]);
    let m1 = fx.file(2, &[entry("k", 0, Some("v"))]);
    let open = fx.open();
    let v = Version::default()
        .with_edit(
            &VersionEdit {
                added: vec![(0, m0.clone()), (1, m1.clone())],
                ..Default::default()
            },
            &open,
        )
        .unwrap();
    // corrupt both files in place: data blocks are read lazily
    for n in [1, 2] {
        let p = fx.dir.join(format!("{n}.sst"));
        let mut b = std::fs::read(&p).unwrap();
        b[0] ^= 0xff;
        std::fs::write(&p, b).unwrap();
    }
    assert!(v.get(b"k", 9).is_err());
    let only_l1 = v
        .with_edit(
            &VersionEdit {
                deleted: vec![(0, 1)],
                ..Default::default()
            },
            &open,
        )
        .unwrap();
    assert!(only_l1.get(b"k", 9).is_err());
}

#[test]
fn compaction_picking() {
    let fx = Fixture::new("version-pick");
    let open = fx.open();
    let opts = LevelOptions {
        l0_trigger: 2,
        base_bytes: 1,
        multiplier: 10,
    };
    let mut cursor: [Vec<u8>; NUM_LEVELS] = Default::default();
    assert!(Version::default().pick(&opts, &mut cursor).is_none());
    let a = fx.file(1, &[entry("a", 3, Some("1")), entry("f", 3, Some("1"))]);
    let b = fx.file(2, &[entry("c", 4, Some("1"))]);
    let l1 = fx.file(3, &[entry("b", 1, Some("1")), entry("d", 1, Some("1"))]);
    let l1far = fx.file(4, &[entry("x", 1, Some("1"))]);
    let l3 = fx.file(5, &[entry("e", 0, Some("1"))]);
    let edit = VersionEdit {
        added: vec![(0, a), (0, b), (1, l1), (1, l1far), (3, l3)],
        ..Default::default()
    };
    let v = Version::default().with_edit(&edit, &open).unwrap();
    // level 1 (way over its 1-byte budget) outranks level 0 (score 1.0)
    let c = v.pick(&opts, &mut cursor).unwrap();
    assert_eq!(c.level, 1);
    assert_eq!(c.inputs[0].meta.number, 3);
    assert!(c.next.is_empty());
    assert!(c.bottom); // file 5 ("e") on level 3 is outside [b, d]
    let c2 = v.pick(&opts, &mut cursor).unwrap();
    assert_eq!(c2.inputs[0].meta.number, 4); // cursor rotated
    assert!(c2.bottom);
    let c3 = v.pick(&opts, &mut cursor).unwrap();
    assert_eq!(c3.inputs[0].meta.number, 3); // wrapped around

    // only level 0 over budget
    let relaxed = LevelOptions {
        base_bytes: u64::MAX,
        ..opts
    };
    let c = v.pick(&relaxed, &mut cursor).unwrap();
    assert_eq!(c.level, 0);
    assert_eq!(c.inputs.len(), 2);
    assert_eq!(c.next.len(), 1);
    assert!(!c.bottom); // level 3 file "e" lies inside [a, f]
    let lazy = LevelOptions {
        l0_trigger: 10,
        ..relaxed
    };
    assert!(v.pick(&lazy, &mut cursor).is_none());
}
