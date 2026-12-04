use std::env::VarError;
use std::io;
use std::num::TryFromIntError;
use std::num::{ParseFloatError, ParseIntError};
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::string::FromUtf8Error;

/// A failed child process, including its actual executable, status and captured stderr.
/// Stderr is empty when the command inherited the terminal instead of being captured.
#[derive(Debug, thiserror::Error)]
#[error("`{program} {}` failed ({status}): {}", .args.join(" "), String::from_utf8_lossy(.stderr.as_slice()).trim())]
pub struct ProcessFailure {
    pub program: String,
    pub args: Vec<String>,
    pub root: PathBuf,
    pub status: ExitStatus,
    pub stderr: Vec<u8>,
}

impl ProcessFailure {
    pub(crate) fn new(program: &str, root: &Path, args: &[&str], status: ExitStatus, stderr: Vec<u8>) -> Self {
        Self {
            program: program.to_owned(),
            args: args.iter().map(|argument| (*argument).to_owned()).collect(),
            root: root.to_path_buf(),
            status,
            stderr,
        }
    }
}

/// Invalid components of a MAJOR.MINOR.PATCH release version.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum VersionError {
    /// The version does not have exactly three components.
    #[error("expected three dot-separated version components")]
    Shape,
    /// A component is not an unsigned integer.
    #[error("invalid version component: {0}")]
    Number(#[from] ParseIntError),
}

/// Failures from configuring or running an xtask task.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The manifest directory has no workspace parent.
    #[error("manifest directory {} has no workspace parent", .manifest_dir.display())]
    NoWorkspaceRoot { manifest_dir: PathBuf },
    #[error("environment variable {name} is not valid UTF-8: {source}")]
    Environment {
        name: &'static str,
        #[source]
        source: VarError,
    },
    #[error("cannot run {program} in {}: {source}", .root.display())]
    CommandIo {
        program: String,
        args: Vec<String>,
        root: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("cannot run {program}: {source}")]
    GitCommandIo {
        program: String,
        args: Vec<String>,
        root: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("`cargo {}` failed{}", .source.args.join(" "), memory_limit_suffix(*.memory_kib))]
    CargoFailed {
        #[source]
        source: Box<ProcessFailure>,
        memory_kib: Option<u64>,
    },
    #[error("`hyperfine {}` failed ({})", .source.args.join(" "), .source.status)]
    HyperfineFailed {
        #[source]
        source: Box<ProcessFailure>,
    },
    #[error("{instructions}")]
    MissingCargoTool {
        tool: &'static str,
        instructions: &'static str,
        #[source]
        source: Box<ProcessFailure>,
    },

    #[error("`git {}` failed: {}", .source.args.join(" "), String::from_utf8_lossy(.source.stderr.as_slice()).trim())]
    GitFailed {
        #[source]
        source: Box<ProcessFailure>,
    },
    #[error("`git {}` returned invalid UTF-8: {source}", .args.join(" "))]
    GitOutputUtf8 {
        args: Vec<String>,
        #[source]
        source: FromUtf8Error,
    },
    #[error("{flag} needs a value")]
    MissingFlagValue { flag: String },
    #[error("{flag}: invalid number {value:?}")]
    InvalidInteger {
        flag: String,
        value: String,
        #[source]
        source: ParseIntError,
    },
    #[error("{flag}: invalid number {value:?}")]
    InvalidFloat {
        flag: String,
        value: String,
        #[source]
        source: ParseFloatError,
    },
    #[error("unknown {task} flag {flag}\n\n{}", crate::USAGE)]
    UnknownFlag { task: &'static str, flag: String },
    #[error("cannot create {}: {source}", .path.display())]
    CreateDirectory {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("invalid version {version:?}: expected MAJOR.MINOR.PATCH")]
    InvalidVersion {
        version: String,
        #[source]
        source: VersionError,
    },
    #[error("Cargo.toml has no version in [workspace.package]")]
    MissingWorkspaceVersion,
    #[error("CHANGELOG.md has no \"## [Unreleased]\" section")]
    MissingUnreleasedSection,
    #[error("nothing to release: the Unreleased section of CHANGELOG.md is empty, and nothing was committed since the last release")]
    NothingToRelease,
    #[error("cannot read {}: {source}", .path.display())]
    ReadFile {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("cannot parse {}: {source}", .path.display())]
    ParseFile {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("cannot write {}: {source}", .path.display())]
    WriteFile {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("the working tree has changes: commit or stash them first\n{changes}")]
    DirtyWorkingTree { changes: String },
    #[error("release needs the new version, like 0.2.0\n\n{}", crate::USAGE)]
    ReleaseArguments,
    #[error("tag {tag} already exists")]
    TagExists { tag: String },
    #[error("{version} does not come after the current version {current}")]
    VersionNotIncreasing { version: String, current: String },
    #[error("invalid current workspace version {current:?}")]
    InvalidCurrentVersion {
        current: String,
        #[source]
        source: VersionError,
    },
    #[error("SOURCE_DATE_EPOCH {secs} is too large for a date")]
    EpochTooLarge {
        secs: u64,
        #[source]
        source: TryFromIntError,
    },
    #[error("SOURCE_DATE_EPOCH {secs} is outside the supported dates")]
    EpochOutOfRange {
        secs: i64,
        #[source]
        source: time::error::ComponentRange,
    },
    #[error("release validation failed; the new version is left in the working tree for inspection")]
    ReleaseCheck {
        #[source]
        source: Box<Error>,
    },
    #[error("HEAD is not tagged {tag}: make the release with `cargo xtask release VERSION` first")]
    HeadNotTagged { tag: String },
    #[error("{completed}{name}: crates.io still refuses it (rate limit) after {retries} retries; run `cargo xtask publish` again later (what is published is skipped)")]
    PublishRateLimited {
        completed: String,
        name: String,
        retries: u32,
        #[source]
        source: Box<ProcessFailure>,
    },
    #[error("{completed}`cargo {}` failed", .source.args.join(" "))]
    PublishFailed {
        completed: String,
        #[source]
        source: Box<ProcessFailure>,
    },
    #[error("unknown task {args:?}\n\n{}", crate::USAGE)]
    UnknownTask { args: Vec<String> },
}

pub(crate) fn memory_limit_suffix(memory_kib: Option<u64>) -> String {
    memory_kib.map_or(String::new(), |kib| format!(" (memory limit {kib} KiB)"))
}
