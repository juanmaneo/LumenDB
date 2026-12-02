#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration test failures are assertions.

mod io_support;

#[path = "io_support/table.rs"]
mod table;

use io_support::temp_dir;
use lumen_flashkv::env::{Env, FaultEnv, OsEnv};
use lumen_flashkv::error::{Error, Result};
use table::{build_table, entry};

use lumen_flashkv::merge::Entry;
use lumen_flashkv::sstable::{MAGIC, Table, TableOptions, decode_block, seal};
use std::sync::Arc;

// Layout constants of the table format described in the sstable module docs.
const FOOTER: usize = 48;
const RAW: u8 = 0;
const LZ: u8 = 1;

fn sample(n: usize) -> Vec<Entry> {
    let mut v = Vec::new();
    for i in 0..n {
        let k = format!("key{i:06}");
        let seq = 100 + u64::try_from(i).unwrap();
        v.push(entry(&k, seq, Some(&format!("value-{i}-{}", "x".repeat(i % 50)))));
        if i % 7 == 0 {
            v.push(entry(&k, 50, None));
        }
    }
    v
}

fn small_blocks() -> TableOptions {
    TableOptions {
        block_size: 256,
        ..TableOptions::default()
    }
}

#[test]
fn build_open_get_iter() {
    let d = temp_dir("sst-basic").unwrap();
    let p = d.join("t.sst");
    let entries = sample(2000);
    let info = build_table(&OsEnv, &p, &entries, small_blocks()).unwrap();
    assert_eq!(info.entries, entries.len() as u64);
    assert_eq!(info.smallest, b"key000000");
    assert_eq!(info.largest, b"key001999");
    assert_eq!(info.size, std::fs::metadata(&p).unwrap().len());
    let t = Arc::new(Table::open(OsEnv.open(&p).unwrap()).unwrap());
    assert_eq!(t.entries(), entries.len() as u64);
    assert_eq!(t.get(b"key000123", u64::MAX).unwrap().unwrap().0, 223);
    assert_eq!(t.get(b"key000007", 60).unwrap(), Some((50, None)));
    assert_eq!(t.get(b"key000007", 10).unwrap(), None);
    assert_eq!(t.get(b"key000008", 10).unwrap(), None);
    assert_eq!(t.get(b"nope", u64::MAX).unwrap(), None);
    assert_eq!(t.get(b"key001999", 0).unwrap(), None);
    // a key that passes the bloom check but sorts after the last block
    let mut past = None;
    for i in 0..100_000 {
        let k = format!("zz{i}");
        if t.may_contain(k.as_bytes()) {
            past = Some(k);
            break;
        }
    }
    assert_eq!(t.get(past.unwrap().as_bytes(), u64::MAX).unwrap(), None);
    let all: Vec<Entry> = t.iter(b"", None).map(|r| r.unwrap()).collect();
    assert_eq!(all, entries);
    let mid: Vec<Entry> = t.iter(b"key000500", Some(b"key000510")).map(|r| r.unwrap()).collect();
    assert_eq!(mid.first().unwrap().key, b"key000500");
    assert_eq!(mid.iter().filter(|x| x.value.is_some()).count(), 10);
    let mut it = t.iter(b"key000500", Some(b"key000501"));
    assert!(it.next().is_some());
    assert!(it.next().is_none());
    assert!(it.next().is_none());
    assert!(t.iter(b"zzz", None).next().is_none());
}

#[test]
fn uncompressed_and_empty_tables() {
    let d = temp_dir("sst-raw").unwrap();
    let p = d.join("raw.sst");
    let opts = TableOptions {
        compress: false,
        ..small_blocks()
    };
    build_table(&OsEnv, &p, &sample(100), opts).unwrap();
    let t = Arc::new(Table::open(OsEnv.open(&p).unwrap()).unwrap());
    assert_eq!(t.iter(b"", None).count(), 115);
    let p2 = d.join("empty.sst");
    let info = build_table(&OsEnv, &p2, &[], TableOptions::default()).unwrap();
    assert_eq!(info.entries, 0);
    let t = Arc::new(Table::open(OsEnv.open(&p2).unwrap()).unwrap());
    assert_eq!(t.get(b"a", 1).unwrap(), None);
    assert!(t.iter(b"", None).next().is_none());
}

#[test]
fn corruption_is_detected() {
    let d = temp_dir("sst-corrupt").unwrap();
    let p = d.join("t.sst");
    build_table(&OsEnv, &p, &sample(300), small_blocks()).unwrap();
    let good = std::fs::read(&p).unwrap();
    let open = |bytes: &[u8]| {
        std::fs::write(&p, bytes).unwrap();
        Table::open(OsEnv.open(&p).unwrap()).map(Arc::new)
    };
    assert!(open(&good[..10]).is_err());
    let mut bad = good.clone();
    let n = bad.len();
    bad[n - 1] ^= 1;
    assert!(open(&bad).err().unwrap().to_string().contains("magic"));
    let mut bad = good.clone();
    bad[n - FOOTER] ^= 1; // index offset
    assert!(open(&bad).is_err());
    let mut bad = good.clone();
    bad[n - FOOTER + 16] = 0xff; // filter offset
    bad[n - FOOTER + 17] = 0xff;
    assert!(open(&bad).is_err());
    // corrupt the first data block: open works, reads fail
    let mut bad = good.clone();
    bad[3] ^= 0xff;
    let t = open(&bad).unwrap();
    assert!(t.get(b"key000000", u64::MAX).is_err());
    let mut it = t.iter(b"", None);
    assert!(it.next().unwrap().is_err());
    assert!(it.next().is_none());
}

#[test]
fn malformed_index_and_blocks() {
    let d = temp_dir("sst-index").unwrap();
    let p = d.join("t.sst");
    // Writes `prefix`, then a sealed index with `index` as its payload, a
    // filter and the footer. The index block starts at `prefix.len()`.
    let make = |prefix: Vec<u8>, index: Vec<u8>| {
        let mut file = prefix;
        let index_off = file.len() as u64;
        let sealed = seal(index, RAW);
        let index_len = sealed.len() as u64;
        file.extend_from_slice(&sealed);
        let filter_off = file.len() as u64;
        let filter = seal(vec![0, 0], RAW);
        let filter_len = filter.len() as u64;
        file.extend_from_slice(&filter);
        for v in [index_off, index_len, filter_off, filter_len, 0, MAGIC] {
            file.extend_from_slice(&v.to_le_bytes());
        }
        std::fs::write(&p, &file).unwrap();
        Table::open(OsEnv.open(&p).unwrap())
    };
    assert!(make(Vec::new(), vec![1]).is_err()); // count 1, truncated entry
    assert!(make(Vec::new(), vec![2, 0, 0, 0, 0]).is_err()); // count 2, one entry
    assert!(make(Vec::new(), vec![0, 9]).is_err()); // trailing bytes
    assert!(make(Vec::new(), vec![1, 0, 0, 0, 0, 7]).is_err()); // trailing after entry
    let t = make(Vec::new(), vec![1, 1, b'a', 0, 0, 5]).unwrap(); // block of size 5 at 0
    assert!(t.get(b"a", 9).is_err()); // that "block" is the index: bad crc

    // A data block at offset 0 that the index entry "a" points at.
    let with_block = |block: Vec<u8>| -> Result<_> {
        let size = u8::try_from(block.len()).unwrap();
        let index = vec![1, 1, b'a', 0, 0, size];
        make(block, index)?.get(b"a", 9)
    };
    assert!(
        with_block(seal(vec![1, 2], 9))
            .unwrap_err()
            .to_string()
            .contains("type")
    );
    assert!(with_block(seal(vec![9, 9], LZ)).is_err()); // corrupt lz payload, valid crc
    assert!(with_block(vec![1, 2]).is_err()); // too short for a block
}

#[test]
fn decode_block_rejects_garbage() {
    assert!(decode_block(&[5, 1, b'a', 1, 0]).is_err()); // shared > prev
    assert!(decode_block(&[0, 1, b'a', 1, 9]).is_err()); // bad kind
    assert!(decode_block(&[0, 1]).is_err()); // truncated
    assert_eq!(decode_block(&[]).unwrap(), vec![]);
}

#[test]
fn io_faults_surface() {
    let d = temp_dir("sst-faults").unwrap();
    let p = d.join("t.sst");
    let env = FaultEnv::new(Arc::new(OsEnv));
    let entries = sample(200);

    let mut n = 0;
    loop {
        env.fail_after(n);
        let r = build_table(&env, &p, &entries, small_blocks());
        env.heal();
        if r.is_ok() {
            break;
        }
        n += 1;
    }
    assert!(n > 5);

    let mut n = 0;
    loop {
        env.fail_after(n);
        let r = env
            .open(&p)
            .map_err(Error::from)
            .and_then(Table::open)
            .and_then(|t| Arc::new(t).iter(b"", None).collect::<Result<Vec<_>>>());
        env.heal();
        if r.is_ok() {
            break;
        }
        n += 1;
    }
    assert!(n > 3);
}
