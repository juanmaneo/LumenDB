//! Durable layout metadata: `CURRENT` → `MANIFEST-n` → version edits.
//!
//! The manifest is a CRC-framed log of [`VersionEdit`]s whose first record is
//! a full snapshot. `CURRENT` is switched atomically (write temp file, fsync,
//! rename, fsync directory), so after a hardware crash it names either the
//! old or the new manifest, never a half-written one. A torn manifest tail
//! only loses edits whose effects were never acknowledged (the WALs and
//! tables they referenced are still on disk and are recovered or collected).

use crate::env::Env;
use crate::error::{Error, Result};
use crate::log::{self, LogWriter};
use crate::version::VersionEdit;
use std::path::Path;

pub const CURRENT: &str = "CURRENT";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileKind {
    Log,
    Table,
    Manifest,
    Temp,
}

pub fn file_name(kind: FileKind, number: u64) -> String {
    match kind {
        FileKind::Log => format!("{number:06}.log"),
        FileKind::Table => format!("{number:06}.sst"),
        FileKind::Manifest => format!("MANIFEST-{number:06}"),
        FileKind::Temp => format!("{number:06}.tmp"),
    }
}

/// Inverse of [`file_name`]; `None` for files flashkv does not own.
pub fn parse_file_name(name: &str) -> Option<(FileKind, u64)> {
    if let Some(n) = name.strip_prefix("MANIFEST-") {
        return match n.parse() {
            Ok(number) => Some((FileKind::Manifest, number)),
            Err(_) => None,
        };
    }
    let (stem, ext) = name.split_once('.')?;
    let kind = match ext {
        "log" => FileKind::Log,
        "sst" => FileKind::Table,
        "tmp" => FileKind::Temp,
        _ => return None,
    };
    match stem.parse() {
        Ok(number) => Some((kind, number)),
        Err(_) => None,
    }
}

/// Atomically point `CURRENT` at manifest `number`.
pub fn set_current(env: &dyn Env, dir: &Path, number: u64) -> Result<()> {
    let tmp = dir.join(file_name(FileKind::Temp, number));
    let mut f = env.create(&tmp)?;
    f.append(format!("{}\n", file_name(FileKind::Manifest, number)).as_bytes())?;
    f.sync()?;
    env.rename(&tmp, &dir.join(CURRENT))?;
    Ok(env.sync_dir(dir)?)
}

/// Replay the current manifest: `(manifest_number, folded edit)`, or `None`
/// for a directory without a database.
pub fn recover(env: &dyn Env, dir: &Path) -> Result<Option<(u64, VersionEdit)>> {
    if !env.list(dir)?.iter().any(|n| n == CURRENT) {
        return Ok(None);
    }
    let current = env.read_all(&dir.join(CURRENT))?;
    let current_name = String::from_utf8_lossy(&current);
    let number = match parse_file_name(current_name.trim_end()) {
        Some((FileKind::Manifest, n)) if current_name.ends_with('\n') => n,
        _ => return Err(Error::corruption(format!("bad CURRENT contents {current_name:?}"))),
    };
    let manifest_name = file_name(FileKind::Manifest, number);
    let data = env.read_all(&dir.join(&manifest_name))?;
    let records = log::parse_checked(&data, &manifest_name)?;
    if records.is_empty() {
        return Err(Error::corruption("manifest has no snapshot record"));
    }
    let mut state = VersionEdit::default();
    for r in records {
        state.absorb(&VersionEdit::decode(r)?);
    }
    Ok(Some((number, state)))
}

/// Appends edits to the live manifest, each one fsynced before it counts.
pub struct Manifest {
    log: LogWriter,
    number: u64,
}

impl Manifest {
    /// Start manifest `number` with a full snapshot and make it current.
    pub fn create(env: &dyn Env, dir: &Path, number: u64, snapshot: &VersionEdit) -> Result<Manifest> {
        let file = env.create(&dir.join(file_name(FileKind::Manifest, number)))?;
        let mut log = LogWriter::new(file);
        log.add(&snapshot.encode(), true)?;
        set_current(env, dir, number)?;
        Ok(Manifest { log, number })
    }

    pub fn append(&mut self, edit: &VersionEdit) -> Result<()> {
        self.log.add(&edit.encode(), true)
    }

    pub fn number(&self) -> u64 {
        self.number
    }

    pub fn size(&self) -> u64 {
        self.log.size()
    }
}
