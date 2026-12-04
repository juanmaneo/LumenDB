//! A damaged database must fail with a typed error, never a panic. Every file
//! of a healthy database is damaged in turn, by a flipped bit or a truncation,
//! and each damaged copy is opened and driven through the public API.

#[path = "support/busy.rs"]
mod busy;
#[path = "support/scratch.rs"]
mod scratch;

use busy::{copy_into, exercise, files_in, template};
use lumen_tsvdb::Db;
use scratch::{opts, Scratch};
use std::fs;
use std::path::Path;

enum Damage {
    Flip(usize),
    Truncate(usize),
}

/// Every 16th byte: a block's checksum fails on a flip at any of its bytes, so
/// each block is still hit, at a fraction of the cost of every byte.
fn damages(len: usize) -> Vec<Damage> {
    (0..len)
        .step_by(16)
        .flat_map(|at| [Damage::Flip(at), Damage::Truncate(at)])
        .collect()
}

fn apply(path: &Path, damage: &Damage) {
    let mut bytes = fs::read(path).expect("read a template file");
    match *damage {
        Damage::Flip(at) => bytes[at] ^= 1 << (at % 8),
        Damage::Truncate(at) => bytes.truncate(at),
    }
    fs::write(path, bytes).expect("write the damaged file");
}

#[test]
fn damaged_files_fail_with_typed_errors_and_never_panic() {
    let template_dir = Scratch::new("sweep-template");
    template(template_dir.path(), opts());

    let mut failed = 0usize;
    let mut succeeded = 0usize;
    let mut round = 0usize;
    for file in files_in(template_dir.path()) {
        let len = fs::metadata(&file).expect("stat a template file").len();
        let name = file.file_name().expect("a file name").to_owned();
        for damage in damages(len as usize) {
            round += 1;
            let work = Scratch::new(&format!("sweep-{round}"));
            copy_into(template_dir.path(), work.path());
            apply(&work.path().join(&name), &damage);
            match Db::open(work.path(), opts()) {
                Err(_) => failed += 1,
                Ok(db) => {
                    for outcome in exercise(&db) {
                        match outcome {
                            Ok(()) => succeeded += 1,
                            Err(_) => failed += 1,
                        }
                    }
                    match db.close() {
                        Ok(()) => succeeded += 1,
                        Err(_) => failed += 1,
                    }
                }
            }
        }
    }
    assert!(failed > 0, "damage must surface as errors");
    assert!(succeeded > 0, "some damage must be harmless");
}
