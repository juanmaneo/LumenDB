// Included by the table-level test binaries with `#[path]`, so it is compiled
// only where it is used and never carries dead code.

use lumen_flashkv::env::Env;
use lumen_flashkv::error::Result;
use lumen_flashkv::merge::Entry;
use lumen_flashkv::sstable::{TableBuilder, TableInfo, TableOptions};
use std::path::Path;

pub fn entry(key: &str, seq: u64, value: Option<&str>) -> Entry {
    Entry {
        key: key.as_bytes().to_vec(),
        seq,
        value: value.map(|v| v.as_bytes().to_vec()),
    }
}

pub fn build_table(env: &dyn Env, path: &Path, entries: &[Entry], opts: TableOptions) -> Result<TableInfo> {
    let mut builder = TableBuilder::new(env.create(path)?, opts);
    for e in entries {
        builder.add(e)?;
    }
    builder.finish()
}
