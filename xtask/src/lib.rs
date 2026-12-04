//! The `cargo xtask` pattern (<https://github.com/matklad/cargo-xtask>):
//! project automation written in Rust, run with `cargo xtask <task>` through
//! the alias in `.cargo/config.toml`.
//!
//! - `dev-check`: fails on the first failing step of `cargo fmt --check`, `cargo clippy -D warnings`
//!   and the coverage gate (`cargo llvm-cov --fail-under-lines 100 --fail-under-regions 100`),
//!   which runs every test, so there is no separate `cargo test` before it.
//!   `--no-coverage` replaces the gate with a plain `cargo test --workspace`;
//!   without it a missing cargo-llvm-cov is an error. CI runs it without flags.
//! - `kani`: proves the harnesses of the `proofs` crate (`cargo kani -p proofs`),
//!   with virtual memory capped at [`KANI_MEMORY_KIB`] (`ulimit -v`): a proof
//!   that blows up fails instead of driving the machine into the OOM killer.
//! - `bench`: generates a synthetic capture under `target/bench` and runs
//!   `bench parse-bench` on it in release mode; `--min-mpps` turns it into a
//!   regression gate.
//! - `perf`: builds `bench` in release mode and times `bench crc-bench` with
//!   hyperfine (`--runs N`, default [`PERF_RUNS`]).
//! - `vopr`: runs `bench vopr` in release mode: the deterministic Raft
//!   cluster simulation over many seeds, with crashes, torn writes, log bit
//!   flips, partitions and message faults, checking the safety properties
//!   after every event.
//! - `release VERSION`: bumps the version of every crate, turns the
//!   `Unreleased` section of `CHANGELOG.md` into the section of VERSION (the
//!   commit subjects since the last release if nobody wrote one: generated
//!   notes are better than none), runs dev-check and a publish dry run, then
//!   commits and tags `vVERSION`.
//! - `publish`: `cargo publish` of every crate of the tagged HEAD, in
//!   dependency order ([`PUBLISH_ORDER`]), one crate per [`PUBLISH_PAUSE`] to
//!   stay under crates.io's rate limit. A crate that is refused anyway (429)
//!   is retried after the pause, up to [`PUBLISH_RETRIES`] times. A version
//!   already on crates.io is skipped, so a stopped `publish` is simply run
//!   again.
//! - `security-check`: `cargo audit` and `cargo deny check`, with the policy of
//!   `deny.toml`. The advisory ids it accepts are passed to `cargo audit --ignore`,
//!   so that file is the single source of truth. Both tools must be installed.
//! - `install-hooks`: sets `core.hooksPath` to `.githooks`, so git runs the committed
//!   pre-push hook, which runs `security-check` before every push.
//!
//! xtask never pushes: `release` and `publish` say what to push, and
//! `install-hooks` only points git at the hooks of the repository.
//!
//! Environment: `XTASK_CARGO`, `XTASK_GIT` and `XTASK_HYPERFINE` replace cargo, git and hyperfine (the tests
//! point them at fakes), `XTASK_PUBLISH_PAUSE_MS` replaces the pause of
//! `publish`, and `SOURCE_DATE_EPOCH` fixes the release date (reproducible notes).
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Output, Stdio};
use std::time::Duration;
use time::{Date, OffsetDateTime};

mod error;
pub use error::{Error, ProcessFailure, VersionError};

const USAGE: &str = "\
usage: cargo xtask <task>

tasks:
  dev-check [--no-coverage]  fmt --check, clippy -D warnings, the tests under a 100% coverage
                             gate (--no-coverage: the tests alone)
  kani                       run the kani proofs (cargo kani -p proofs), memory capped at 8 GiB
  bench [--packets N] [--min-mpps X]
                             generate a synthetic capture (default 4800000 packets, about
                             3.6 GB) in target/bench and benchmark parsing it (release build)
  perf [--runs N]            build bench in release mode and time `bench crc-bench` with
                             hyperfine (default 10 runs)
  vopr [--seeds N] [--start N] [--replicas N]
                             simulate Raft clusters under faults for N seeds (default 200,
                             release build); a failing seed prints how to replay it
  release VERSION            bump every crate to VERSION, release the Unreleased section of
                             CHANGELOG.md (or the commit subjects since the last tag if it
                             is empty), run dev-check and a publish dry run, then commit
                             and tag vVERSION
  publish                    cargo publish every crate of the tagged HEAD, in dependency
                             order, one a minute; waits out crates.io's rate limit, and
                             skips versions already on crates.io (so it can be run again)
  security-check             cargo audit and cargo deny check, with the policy of deny.toml
                             (both tools must be installed)
  install-hooks              point git at .githooks (core.hooksPath), so that the pre-push
                             hook runs security-check before every push

Nothing is ever pushed: release and publish print the git push to run.
";

/// The crates published to crates.io, each after the ones it depends on.
const PUBLISH_ORDER: [&str; 7] = [
    "lumen-cpu",
    "lumen-flashkv",
    "lumen-pcapfast",
    "lumen-raft",
    "lumen-tsvdb",
    "lumen-cluster",
    "lumen-bench",
];

/// Pause after each crate `cargo xtask publish` publishes: crates.io lets one
/// new version of an existing crate through per minute (after a burst).
const PUBLISH_PAUSE: Duration = Duration::from_secs(60);

/// How many times `cargo xtask publish` retries a crate crates.io refused
/// (429), after a pause each time. crates.io asks ten minutes between new
/// crates after the first five, which this covers with room to spare.
const PUBLISH_RETRIES: u32 = 15;

/// Default number of timed runs of `cargo xtask perf`.
const PERF_RUNS: u64 = 10;

/// Default number of seeds of `cargo xtask vopr`.
const VOPR_SEEDS: u64 = 200;

/// Default capture size of `cargo xtask bench`: about 3.6 GB.
const BENCH_PACKETS: u64 = 4_800_000;

/// Where `cargo xtask bench` writes its capture, relative to the root.
const BENCH_DIR: &str = "target/bench";
const BENCH_CAPTURE: &str = "target/bench/capture.pcap";

/// Virtual memory cap for `cargo kani` and everything it spawns (CBMC).
/// Every harness verifies in well under 1 GiB.
const KANI_MEMORY_KIB: u64 = 8 * 1024 * 1024;

const NO_LLVM_COV: &str = "cargo-llvm-cov is not installed: run `rustup component add llvm-tools-preview && \
cargo install cargo-llvm-cov`, or pass --no-coverage to skip the coverage gate";

/// Where the git hooks are committed; `install-hooks` points `core.hooksPath` at it.
const HOOKS_DIR: &str = ".githooks";

const NO_CARGO_AUDIT: &str = "cargo-audit is not installed: run `cargo install --locked cargo-audit`";

const NO_CARGO_DENY: &str = "cargo-deny is not installed: run `cargo install --locked cargo-deny`";

const NO_KANI: &str = "cargo-kani is not installed: run `cargo install --locked kani-verifier && cargo kani setup`";

/// Where and with which cargo and git the tasks run.
#[derive(Debug)]
pub struct Ctx {
    cargo: String,
    git: String,
    hyperfine: String,
    root: PathBuf,
    /// How long `publish` waits between crates, and before a retry.
    pause: Duration,
}

impl Ctx {
    /// `XTASK_CARGO` (else `CARGO`, else `cargo`), rooted at the workspace.
    ///
    /// The root comes from `CARGO_MANIFEST_DIR` as set by `cargo run` at run
    /// time; the compile-time value is only a fallback, because cargo does not
    /// rebuild when the checkout is moved or renamed, which would leave a
    /// stale, nonexistent path baked into the binary.
    /// Only missing executable variables use a fallback; invalid UTF-8 is an error.
    /// `CARGO_MANIFEST_DIR` is a native path and need not be UTF-8.
    ///
    /// # Errors
    /// Returns an error for malformed configuration or a manifest path without a parent.
    pub fn from_env() -> Result<Ctx, Error> {
        let manifest_dir =
            PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").unwrap_or(env!("CARGO_MANIFEST_DIR").into()));
        let cargo = match env_var("XTASK_CARGO")? {
            Some(configured) => configured,
            None => env_var("CARGO")?.unwrap_or_else(|| String::from("cargo")),
        };
        Ok(Ctx {
            cargo,
            git: env_var("XTASK_GIT")?.unwrap_or_else(|| String::from("git")),
            hyperfine: env_var("XTASK_HYPERFINE")?.unwrap_or_else(|| String::from("hyperfine")),
            root: manifest_dir
                .parent()
                .ok_or_else(|| Error::NoWorkspaceRoot {
                    manifest_dir: manifest_dir.clone(),
                })?
                .to_path_buf(),
            pause: publish_pause()?,
        })
    }

    fn command_io(&self, program: &str, args: &[&str], source: std::io::Error) -> Error {
        Error::CommandIo {
            program: program.to_owned(),
            args: args.iter().map(|argument| (*argument).to_owned()).collect(),
            root: self.root.clone(),
            source,
        }
    }

    /// Runs cargo with `args`, under `ulimit -v memory_kib` if given.
    fn cargo(&self, args: &[&str], memory_kib: Option<u64>) -> Result<ExitStatus, Error> {
        let mut cmd = match memory_kib {
            None => Command::new(&self.cargo),
            Some(kib) => {
                let mut sh = Command::new("sh");
                sh.args(["-c", &format!("ulimit -v {kib} && exec \"$0\" \"$@\""), &self.cargo]);
                sh
            }
        };
        cmd.args(args)
            .current_dir(&self.root)
            .status()
            .map_err(|source| self.command_io(&self.cargo, args, source))
    }

    /// Runs one step, failing with the command line.
    fn step(&self, args: &[&str]) -> Result<(), Error> {
        self.step_limited(args, None)
    }

    /// Like [`Ctx::step`], with virtual memory capped at `memory_kib`.
    fn step_limited(&self, args: &[&str], memory_kib: Option<u64>) -> Result<(), Error> {
        let limit = error::memory_limit_suffix(memory_kib);
        println!("xtask: cargo {}{limit}", args.join(" "));
        let status = self.cargo(args, memory_kib)?;
        if status.success() {
            Ok(())
        } else {
            Err(Error::CargoFailed {
                source: Box::new(ProcessFailure::new(&self.cargo, &self.root, args, status, Vec::new())),
                memory_kib,
            })
        }
    }

    /// Checks that a cargo subcommand is installed, retaining its failed probe.
    fn require_tool(&self, sub: &'static str, instructions: &'static str) -> Result<(), Error> {
        let args = [sub, "--version"];
        let status = self.cargo(&args, None)?;
        if status.success() {
            Ok(())
        } else {
            Err(Error::MissingCargoTool {
                tool: sub,
                instructions,
                source: Box::new(ProcessFailure::new(&self.cargo, &self.root, &args, status, Vec::new())),
            })
        }
    }

    fn cargo_output(&self, args: &[&str]) -> Result<Output, Error> {
        // Keep the original diagnostic bytes, even when cargo emits non-UTF-8 output.
        let output = Command::new(&self.cargo)
            .args(args)
            .current_dir(&self.root)
            .stdout(Stdio::inherit())
            .output()
            .map_err(|source| self.command_io(&self.cargo, args, source))?;
        eprint!("{}", String::from_utf8_lossy(&output.stderr));
        Ok(output)
    }

    fn hyperfine(&self, args: &[&str]) -> Result<(), Error> {
        println!("xtask: hyperfine {}", args.join(" "));
        let status = Command::new(&self.hyperfine)
            .args(args)
            .current_dir(&self.root)
            .status()
            .map_err(|source| self.command_io(&self.hyperfine, args, source))?;
        if status.success() {
            Ok(())
        } else {
            Err(Error::HyperfineFailed {
                source: Box::new(ProcessFailure::new(
                    &self.hyperfine,
                    &self.root,
                    args,
                    status,
                    Vec::new(),
                )),
            })
        }
    }

    /// Runs git with `args` in the root: its standard output.
    fn git(&self, args: &[&str]) -> Result<String, Error> {
        let out = Command::new(&self.git)
            .args(args)
            .current_dir(&self.root)
            .output()
            .map_err(|source| Error::GitCommandIo {
                program: self.git.clone(),
                args: args.iter().map(|argument| (*argument).to_owned()).collect(),
                root: self.root.clone(),
                source,
            })?;
        if out.status.success() {
            String::from_utf8(out.stdout).map_err(|source| Error::GitOutputUtf8 {
                args: args.iter().map(|argument| (*argument).to_owned()).collect(),
                source,
            })
        } else {
            Err(Error::GitFailed {
                source: Box::new(ProcessFailure::new(&self.git, &self.root, args, out.status, out.stderr)),
            })
        }
    }
}

fn publish_pause() -> Result<Duration, Error> {
    match env_var("XTASK_PUBLISH_PAUSE_MS")? {
        None => Ok(PUBLISH_PAUSE),
        Some(value) => value
            .parse::<u64>()
            .map(Duration::from_millis)
            .map_err(|source| Error::InvalidInteger {
                flag: "XTASK_PUBLISH_PAUSE_MS".to_owned(),
                value,
                source,
            }),
    }
}

/// The UTC release date: `SOURCE_DATE_EPOCH` when set, so that the notes of a
/// release can be reproduced, else the clock.
fn release_date() -> Result<Date, Error> {
    match env_var("SOURCE_DATE_EPOCH")? {
        None => Ok(OffsetDateTime::now_utc().date()),
        Some(value) => {
            let parsed = value.parse::<u64>().map_err(|source| Error::InvalidInteger {
                flag: "SOURCE_DATE_EPOCH".to_owned(),
                value,
                source,
            })?;
            let timestamp = i64::try_from(parsed).map_err(|source| Error::EpochTooLarge { secs: parsed, source })?;
            OffsetDateTime::from_unix_timestamp(timestamp)
                .map(|at| at.date())
                .map_err(|source| Error::EpochOutOfRange {
                    secs: timestamp,
                    source,
                })
        }
    }
}

fn env_var(name: &'static str) -> Result<Option<String>, Error> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(source) => Err(Error::Environment { name, source }),
    }
}

fn dev_check(ctx: &Ctx, no_coverage: bool) -> Result<String, Error> {
    if !no_coverage {
        ctx.require_tool("llvm-cov", NO_LLVM_COV)?;
    }
    ctx.step(&["fmt", "--all", "--", "--check"])?;
    ctx.step(&["clippy", "--workspace", "--all-targets", "--", "-D", "warnings"])?;
    if no_coverage {
        ctx.step(&["test", "--workspace"])?;
        return Ok("dev-check passed (coverage gate skipped)\n".into());
    }
    // The gate runs every test (and fails on a failing one): a plain run
    // before it would only build and run them a second time. (There are no
    // doctests, which coverage does not run: if one is added, so must a
    // `cargo test --doc` step be.)
    ctx.step(&[
        "llvm-cov",
        "--workspace",
        "--fail-under-lines",
        "100",
        "--fail-under-regions",
        "100",
    ])?;
    Ok("dev-check passed: fmt, clippy, tests, 100% line and region coverage\n".into())
}

fn kani(ctx: &Ctx) -> Result<String, Error> {
    ctx.require_tool("kani", NO_KANI)?;
    ctx.step_limited(&["kani", "-p", "proofs"], Some(KANI_MEMORY_KIB))?;
    Ok("kani: all proof harnesses verified\n".into())
}

/// The part of `deny.toml` that `security-check` reads.
#[derive(serde::Deserialize)]
struct DenyConfig {
    #[serde(default)]
    advisories: DenyAdvisories,
}

#[derive(Default, serde::Deserialize)]
struct DenyAdvisories {
    #[serde(default)]
    ignore: Vec<DenyIgnore>,
}

/// An accepted advisory: a bare id, or a table with an `id` (and a `reason`).
#[derive(serde::Deserialize)]
#[serde(untagged)]
enum DenyIgnore {
    Id(String),
    Table { id: String },
}

/// The advisory ids that `deny.toml` accepts.
fn ignored_advisories(path: &Path) -> Result<Vec<String>, Error> {
    let config: DenyConfig = toml::from_str(&read(path)?).map_err(|source| Error::ParseFile {
        path: path.to_path_buf(),
        source,
    })?;
    Ok(config
        .advisories
        .ignore
        .into_iter()
        .map(|entry| match entry {
            DenyIgnore::Id(id) | DenyIgnore::Table { id } => id,
        })
        .collect())
}

/// `cargo audit` and `cargo deny check`, under the policy of `deny.toml`.
fn security_check(ctx: &Ctx) -> Result<String, Error> {
    ctx.require_tool("audit", NO_CARGO_AUDIT)?;
    ctx.require_tool("deny", NO_CARGO_DENY)?;
    let ignored = ignored_advisories(&ctx.root.join("deny.toml"))?;
    let mut audit = vec!["audit"];
    for id in &ignored {
        audit.extend(["--ignore", id.as_str()]);
    }
    ctx.step(&audit)?;
    ctx.step(&["deny", "check"])?;
    Ok("security-check passed: cargo audit and cargo deny\n".into())
}

/// Points git at the committed hooks. The hook file must exist, so that a
/// missing one is reported here rather than silently never running.
fn install_hooks(ctx: &Ctx) -> Result<String, Error> {
    read(&ctx.root.join(HOOKS_DIR).join("pre-push"))?;
    ctx.git(&["config", "core.hooksPath", HOOKS_DIR])?;
    Ok(format!(
        "hooks installed: git runs {HOOKS_DIR}/pre-push before every push (skip it once with git push --no-verify)\n"
    ))
}

fn bench(ctx: &Ctx, args: &[&str]) -> Result<String, Error> {
    let mut packets = BENCH_PACKETS.to_string();
    let mut min_mpps = None;
    let mut it = args.iter();
    while let Some(&flag) = it.next() {
        let value = it
            .next()
            .ok_or_else(|| Error::MissingFlagValue { flag: flag.to_owned() })?;
        match flag {
            "--packets" => {
                value.parse::<u64>().map_err(|source| Error::InvalidInteger {
                    flag: flag.to_owned(),
                    value: value.to_string(),
                    source,
                })?;
                packets = value.to_string();
            }
            "--min-mpps" => {
                value.parse::<f64>().map_err(|source| Error::InvalidFloat {
                    flag: flag.to_owned(),
                    value: value.to_string(),
                    source,
                })?;
                min_mpps = Some(*value);
            }
            _ => {
                return Err(Error::UnknownFlag {
                    task: "bench",
                    flag: flag.to_owned(),
                })
            }
        }
    }
    let dir = ctx.root.join(BENCH_DIR);
    std::fs::create_dir_all(&dir).map_err(|source| Error::CreateDirectory { path: dir, source })?;
    let run = ["run", "--release", "-q", "-p", "lumen-bench", "--"];
    let gen = ["gen-pcap", BENCH_CAPTURE, "--packets", &packets, "--flows", "5000"];
    ctx.step(&[&run[..], &gen].concat())?;
    let mut parse = vec!["parse-bench", BENCH_CAPTURE, "--runs", "5"];
    parse.extend(min_mpps.iter().flat_map(|m| ["--min-mpps", m]));
    ctx.step(&[&run[..], &parse].concat())?;
    Ok("bench: done\n".into())
}

fn perf(ctx: &Ctx, args: &[&str]) -> Result<String, Error> {
    let mut runs = PERF_RUNS.to_string();
    let mut it = args.iter();
    while let Some(&flag) = it.next() {
        let value = it
            .next()
            .ok_or_else(|| Error::MissingFlagValue { flag: flag.to_owned() })?;
        if flag != "--runs" {
            return Err(Error::UnknownFlag {
                task: "perf",
                flag: flag.to_owned(),
            });
        }
        value.parse::<u64>().map_err(|source| Error::InvalidInteger {
            flag: flag.to_owned(),
            value: value.to_string(),
            source,
        })?;
        runs = value.to_string();
    }
    ctx.step(&["build", "--release", "-q", "-p", "lumen-bench"])?;
    let command = format!("{} crc-bench", ctx.root.join("target/release/bench").display());
    ctx.hyperfine(&["--runs", &runs, &command])?;
    Ok("perf: done\n".into())
}

fn vopr(ctx: &Ctx, args: &[&str]) -> Result<String, Error> {
    let seeds = VOPR_SEEDS.to_string();
    let mut flags = vec![("--seeds", seeds.as_str()), ("--start", "0")];
    let mut it = args.iter();
    while let Some(&flag) = it.next() {
        let value = it
            .next()
            .ok_or_else(|| Error::MissingFlagValue { flag: flag.to_owned() })?;
        value.parse::<u64>().map_err(|source| Error::InvalidInteger {
            flag: flag.to_owned(),
            value: value.to_string(),
            source,
        })?;
        match flags.iter_mut().find(|(f, _)| *f == flag) {
            Some(slot) => slot.1 = value,
            None if flag == "--replicas" => flags.push((flag, value)),
            None => {
                return Err(Error::UnknownFlag {
                    task: "vopr",
                    flag: flag.to_owned(),
                })
            }
        }
    }
    let mut cmd = vec!["run", "--release", "-q", "-p", "lumen-bench", "--", "vopr"];
    cmd.extend(flags.iter().flat_map(|&(f, v)| [f, v]));
    ctx.step(&cmd)?;
    Ok("vopr: all safety properties held\n".into())
}

fn parse_version(version: &str) -> Result<(u64, u64, u64), VersionError> {
    let parts: Vec<&str> = version.split('.').collect();
    let [major, minor, patch] = parts.as_slice() else {
        return Err(VersionError::Shape);
    };
    Ok((major.parse()?, minor.parse()?, patch.parse()?))
}

/// The version in `[workspace.package]` of the root manifest.
fn workspace_version(manifest: &str) -> Option<&str> {
    let head = "[workspace.package]";
    let start = manifest.find(head)? + head.len();
    let end = manifest[start..].find("\n[").map_or(manifest.len(), |i| start + i);
    manifest[start..end]
        .lines()
        .find_map(|l| l.strip_prefix("version = \"")?.strip_suffix('"'))
}

/// The root manifest with version `old` replaced by `new`: the version of
/// the workspace, and the version required of each crate of the workspace
/// (the dependencies with a `path` in `crates/`).
fn bump_manifest(manifest: &str, old: &str, new: &str) -> String {
    let (from, to) = (format!("version = \"{old}\""), format!("version = \"{new}\""));
    let bump = |l: &str| match l == from || l.contains("path = \"crates/") {
        true => l.replace(&from, &to),
        false => l.to_string(),
    };
    manifest.lines().map(|l| bump(l) + "\n").collect()
}

/// The changelog with its `Unreleased` section released as `version` on
/// `date` (a new, empty `Unreleased` above it), and that section's notes.
/// An empty section is filled with `generated`.
fn release_changelog(text: &str, version: &str, date: &str, generated: &str) -> Result<(String, String), Error> {
    let head = "## [Unreleased]\n";
    let start = text.find(head).ok_or(Error::MissingUnreleasedSection)? + head.len();
    let end = text[start..].find("\n## [").map_or(text.len(), |i| start + i + 1);
    let notes = match text[start..end].trim() {
        "" => generated.trim(),
        written => written,
    };
    if notes.is_empty() {
        return Err(Error::NothingToRelease);
    }
    let released = format!(
        "{}\n## [{version}] - {date}\n\n{notes}\n\n{}",
        &text[..start],
        &text[end..]
    );
    Ok((released.trim_end().to_string() + "\n", notes.to_string()))
}

fn read(path: &Path) -> Result<String, Error> {
    std::fs::read_to_string(path).map_err(|source| Error::ReadFile {
        path: path.to_path_buf(),
        source,
    })
}

/// Fails unless the working tree has no changes.
fn clean(ctx: &Ctx) -> Result<(), Error> {
    let changes = ctx.git(&["status", "--porcelain"])?;
    if changes.is_empty() {
        Ok(())
    } else {
        Err(Error::DirtyWorkingTree { changes })
    }
}

fn release(ctx: &Ctx, args: &[&str]) -> Result<String, Error> {
    let [version] = args else {
        return Err(Error::ReleaseArguments);
    };
    let new = parse_version(version).map_err(|source| Error::InvalidVersion {
        version: (*version).to_owned(),
        source,
    })?;
    clean(ctx)?;
    let tag = format!("v{version}");
    if !ctx.git(&["tag", "--list", &tag])?.trim().is_empty() {
        return Err(Error::TagExists { tag });
    }
    let (manifest_path, changelog_path) = (ctx.root.join("Cargo.toml"), ctx.root.join("CHANGELOG.md"));
    let manifest = read(&manifest_path)?;
    let old = workspace_version(&manifest).ok_or(Error::MissingWorkspaceVersion)?;
    let current = parse_version(old).map_err(|source| Error::InvalidCurrentVersion {
        current: old.to_owned(),
        source,
    })?;
    if current >= new {
        return Err(Error::VersionNotIncreasing {
            version: (*version).to_owned(),
            current: old.to_owned(),
        });
    }
    let changelog = read(&changelog_path)?;
    let since = ctx.git(&["log", "--format=- %s", &format!("v{old}..HEAD")])?;
    let today = release_date()?.to_string();
    let (released_changelog, notes) = release_changelog(&changelog, version, &today, &since)?;
    let bumped = bump_manifest(&manifest, old, version);
    for (path, text) in [(&manifest_path, &bumped), (&changelog_path, &released_changelog)] {
        std::fs::write(path, text).map_err(|source| Error::WriteFile {
            path: path.to_path_buf(),
            source,
        })?;
    }
    // (Cargo.lock follows the new version, and what is checked is what is
    // tagged.)
    ctx.step(&["update", "--workspace"])
        .and_then(|()| dev_check(ctx, false))
        .and_then(|_| ctx.step(&["publish", "--workspace", "--dry-run", "--allow-dirty"]))
        .map_err(|source| Error::ReleaseCheck {
            source: Box::new(source),
        })?;
    ctx.git(&["commit", "-q", "-a", "-m", &format!("Release {version}\n\n{notes}\n")])?;
    // (Verbatim: the default cleanup of a tag message drops the lines that
    // start with `#`, which are the headings of the notes.)
    ctx.git(&[
        "tag",
        "-a",
        "--cleanup=verbatim",
        &tag,
        "-m",
        &format!("LumenDB {version}\n\n{notes}\n"),
    ])?;
    Ok(format!(
        "released {version}: commit and tag {tag} made, nothing pushed\n\
         next: `cargo xtask publish`, then `git push origin HEAD {tag}`\n"
    ))
}

fn publish(ctx: &Ctx) -> Result<String, Error> {
    let manifest = read(&ctx.root.join("Cargo.toml"))?;
    let version = workspace_version(&manifest).ok_or(Error::MissingWorkspaceVersion)?;
    let tag = format!("v{version}");
    if !ctx.git(&["tag", "--points-at", "HEAD"])?.lines().any(|t| t == tag) {
        return Err(Error::HeadNotTagged { tag });
    }
    clean(ctx)?;
    let wait = ctx.pause.as_secs();
    let mut done = String::new();
    for (i, name) in PUBLISH_ORDER.iter().enumerate() {
        let mut refused = 0;
        loop {
            println!("xtask: cargo publish -p {name}");
            let publish_args = ["publish", "-p", name];
            let output = ctx.cargo_output(&publish_args)?;
            let errors = String::from_utf8_lossy(&output.stderr);
            if output.status.success() {
                done.push_str(&format!("{name} {version}: published\n"));
                if i + 1 < PUBLISH_ORDER.len() {
                    println!("xtask: {wait} s before the next crate");
                    std::thread::sleep(ctx.pause);
                }
                break;
            } else if errors.contains("already exists") {
                done.push_str(&format!("{name} {version}: already on crates.io\n"));
                break;
            } else if errors.contains("status 429") && refused < PUBLISH_RETRIES {
                refused += 1;
                println!("xtask: crates.io refused {name} (rate limit): retry {refused}/{PUBLISH_RETRIES} in {wait} s");
                std::thread::sleep(ctx.pause);
            } else if errors.contains("status 429") {
                return Err(Error::PublishRateLimited {
                    completed: done,
                    name: (*name).to_owned(),
                    retries: refused,
                    source: Box::new(ProcessFailure::new(
                        &ctx.cargo,
                        &ctx.root,
                        &publish_args,
                        output.status,
                        output.stderr,
                    )),
                });
            } else {
                return Err(Error::PublishFailed {
                    completed: done,
                    source: Box::new(ProcessFailure::new(
                        &ctx.cargo,
                        &ctx.root,
                        &publish_args,
                        output.status,
                        output.stderr,
                    )),
                });
            }
        }
    }
    Ok(format!(
        "{done}every crate of {tag} is on crates.io; push with `git push origin HEAD {tag}`\n"
    ))
}

/// Runs `args` (without the program name); returns the text to print.
///
/// # Errors
/// Returns argument, configuration, filesystem, or child-process failures.
pub fn run(args: &[String], ctx: &Ctx) -> Result<String, Error> {
    let borrowed_args: Vec<&str> = args.iter().map(String::as_str).collect();
    match borrowed_args.as_slice() {
        [] | ["help"] => Ok(USAGE.into()),
        ["dev-check"] => dev_check(ctx, false),
        ["dev-check", "--no-coverage"] => dev_check(ctx, true),
        ["kani"] => kani(ctx),
        ["security-check"] => security_check(ctx),
        ["install-hooks"] => install_hooks(ctx),
        ["bench", rest @ ..] => bench(ctx, rest),
        ["perf", rest @ ..] => perf(ctx, rest),
        ["vopr", rest @ ..] => vopr(ctx, rest),
        ["release", rest @ ..] => release(ctx, rest),
        ["publish"] => publish(ctx),
        _ => Err(Error::UnknownTask { args: args.to_vec() }),
    }
}
