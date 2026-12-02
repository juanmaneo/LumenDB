use std::env::VarError;
use std::io;
use std::num::{ParseFloatError, ParseIntError};
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::string::FromUtf8Error;
use std::time::SystemTimeError;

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

/// Failures from configuring or running an xtask task.
#[derive(Debug, thiserror::Error)]
pub enum Error {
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
    #[error("{instructions}")]
    MissingCargoTool {
        tool: &'static str,
        instructions: &'static str,
        #[source]
        source: Box<ProcessFailure>,
    },
    #[error("cannot create stderr pipe: {source}")]
    StderrPipe {
        #[source]
        source: io::Error,
    },
    #[error("cannot read cargo stderr: {source}")]
    CargoStderrRead {
        #[source]
        source: io::Error,
        status: ExitStatus,
        stderr: String,
    },
    #[error("cannot wait for cargo: {source}")]
    CargoWait {
        #[source]
        source: io::Error,
        stderr: String,
    },
    /// Both operations failed; the standard source chain exposes the read error,
    /// and `wait_error` retains the independent failure to reap the child.
    #[error("cannot read cargo stderr: {read_error}; cannot wait for cargo: {wait_error}")]
    CargoStderrReadAndWait {
        #[source]
        read_error: io::Error,
        wait_error: io::Error,
        stderr: String,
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
        source: Option<ParseIntError>,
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
    #[error("{version} does not come after the current version {current}")]
    InvalidCurrentVersion {
        version: String,
        current: String,
        #[source]
        source: Option<ParseIntError>,
    },
    #[error("cannot determine the release date: {source}")]
    Clock {
        #[source]
        source: SystemTimeError,
    },
    #[error("{source}\n(the new version is left in the working tree: `git checkout -- .` undoes it)")]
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
