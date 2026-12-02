//! Typed failures through the public task APIs. Every executable is a test script.

use std::env::VarError;
use std::error::Error as StdError;
use std::ffi::OsString;
use std::fs;
use std::io;
use std::num::{IntErrorKind, ParseFloatError, ParseIntError};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::ExitStatusExt;
use std::sync::Mutex;
use std::time::Duration;
use xtask::{Ctx, Error, ProcessFailure, PUBLISH_RETRIES};

// Serialize script writes against forks in this test binary (avoids ETXTBSY).
static SERIAL: Mutex<()> = Mutex::new(());

struct Fixture {
    ctx: Ctx,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let root = std::env::temp_dir().join(format!("xtask-errors-{}-{name}", std::process::id()));
        if root.exists() {
            fs::remove_dir_all(&root).unwrap();
        }
        fs::create_dir(&root).unwrap();
        fs::write(root.join("Cargo.toml"), "[workspace.package]\nversion = \"0.1.0\"\n").unwrap();
        fs::write(
            root.join("CHANGELOG.md"),
            "# Changelog\n\n## [Unreleased]\n\n- A fix.\n",
        )
        .unwrap();
        let ctx = Ctx {
            cargo: root.join("cargo").to_str().unwrap().to_owned(),
            git: root.join("git").to_str().unwrap().to_owned(),
            root,
            pause: Duration::ZERO,
            sleep: |duration| assert_eq!(duration, Duration::ZERO),
        };
        let fixture = Self { ctx };
        fixture.script("cargo", "exit 0");
        fixture.script(
            "git",
            "case \"$1\" in\n  tag) if [ \"$2\" = --points-at ]; then echo v0.1.0; fi;;\n  log) echo '- A commit.';;\nesac\nexit 0",
        );
        fixture
    }

    fn script(&self, name: &str, body: &str) {
        let path = self.ctx.root.join(name);
        fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn finish(self) {
        fs::remove_dir_all(self.ctx.root).unwrap();
    }
}

fn restore_env(name: &str, original: Option<OsString>) {
    match original {
        Some(value) => std::env::set_var(name, value),
        None => std::env::remove_var(name),
    }
}

#[test]
fn from_env_uses_fallbacks_only_for_missing_values() {
    let _serial = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let original_xtask_cargo = std::env::var_os("XTASK_CARGO");
    let original_cargo = std::env::var_os("CARGO");
    let original_xtask_git = std::env::var_os("XTASK_GIT");

    std::env::remove_var("XTASK_CARGO");
    std::env::set_var("CARGO", "fallback-cargo");
    std::env::set_var("XTASK_GIT", "configured-git");
    let configured = Ctx::from_env().unwrap();
    assert_eq!(configured.cargo, "fallback-cargo");
    assert_eq!(configured.git, "configured-git");

    let invalid_cargo = OsString::from_vec(vec![0xff]);
    std::env::set_var("XTASK_CARGO", &invalid_cargo);
    let invalid_cargo_result = Ctx::from_env();

    std::env::remove_var("XTASK_CARGO");
    let invalid_git = OsString::from_vec(vec![0xfe]);
    std::env::set_var("XTASK_GIT", &invalid_git);
    let invalid_git_result = Ctx::from_env();

    restore_env("XTASK_CARGO", original_xtask_cargo);
    restore_env("CARGO", original_cargo);
    restore_env("XTASK_GIT", original_xtask_git);

    assert!(
        matches!(invalid_cargo_result, Err(Error::Environment { name: "XTASK_CARGO", source: VarError::NotUnicode(value) })
        if value == invalid_cargo)
    );
    assert!(
        matches!(invalid_git_result, Err(Error::Environment { name: "XTASK_GIT", source: VarError::NotUnicode(value) })
        if value == invalid_git)
    );
}

#[test]
fn argument_failures_retain_parse_causes() {
    let _serial = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let fixture = Fixture::new("arguments");
    let integer_error = xtask::bench(&fixture.ctx, &["--packets", "18446744073709551616"]).unwrap_err();
    assert!(integer_error.source().unwrap().is::<ParseIntError>());
    assert!(matches!(
        integer_error,
        Error::InvalidInteger { flag, value, source }
            if flag == "--packets" && value == "18446744073709551616" && source.kind() == &IntErrorKind::PosOverflow
    ));
    let float_error = xtask::bench(&fixture.ctx, &["--min-mpps", "oops"]).unwrap_err();
    assert!(float_error.source().unwrap().is::<ParseFloatError>());
    assert!(matches!(float_error, Error::InvalidFloat { flag, value, .. } if flag == "--min-mpps" && value == "oops"));
    let vopr_error = xtask::vopr(&fixture.ctx, &["--seeds", "-1"]).unwrap_err();
    assert!(matches!(vopr_error, Error::InvalidInteger { source, .. } if source.kind() == &IntErrorKind::InvalidDigit));
    let version_error = xtask::release(&fixture.ctx, &["1.2.x"]).unwrap_err();
    assert!(version_error.source().unwrap().is::<ParseIntError>());
    assert!(matches!(version_error, Error::InvalidVersion { source: Some(_), .. }));
    assert!(matches!(
        xtask::release(&fixture.ctx, &["1.2"]),
        Err(Error::InvalidVersion { source: None, .. })
    ));
    assert!(matches!(
        xtask::release(&fixture.ctx, &[]),
        Err(Error::ReleaseArguments)
    ));
    assert!(matches!(
        xtask::bench(&fixture.ctx, &["--packets"]),
        Err(Error::MissingFlagValue { flag }) if flag == "--packets"
    ));
    assert!(matches!(
        xtask::vopr(&fixture.ctx, &["--ticks", "3"]),
        Err(Error::UnknownFlag { task: "vopr", flag }) if flag == "--ticks"
    ));
    assert!(matches!(
        xtask::run(&["deploy".to_owned()], &fixture.ctx),
        Err(Error::UnknownTask { args }) if args == ["deploy"]
    ));
    fixture.finish();
}

#[test]
fn io_failures_retain_paths_commands_and_sources() {
    let _serial = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut fixture = Fixture::new("io");
    let manifest_path = fixture.ctx.root.join("Cargo.toml");
    fs::remove_file(&manifest_path).unwrap();
    let read_error = xtask::publish(&fixture.ctx).unwrap_err();
    assert!(read_error.source().unwrap().is::<io::Error>());
    assert!(
        matches!(read_error, Error::ReadFile { path, source } if path == manifest_path && source.kind() == io::ErrorKind::NotFound)
    );

    fixture.ctx.cargo = fixture.ctx.root.join("missing-cargo").to_str().unwrap().to_owned();
    let spawn_error = xtask::dev_check(&fixture.ctx, true).unwrap_err();
    assert!(matches!(spawn_error, Error::CommandIo { program, args, root, source }
        if program == fixture.ctx.cargo && args == ["fmt", "--all", "--", "--check"]
            && root == fixture.ctx.root && source.kind() == io::ErrorKind::NotFound));

    fixture.ctx.git = fixture.ctx.root.join("missing-git").to_str().unwrap().to_owned();
    let git_spawn_error = xtask::release(&fixture.ctx, &["0.2.0"]).unwrap_err();
    assert!(
        matches!(git_spawn_error, Error::GitCommandIo { program, args, root, source }
        if program == fixture.ctx.git && args == ["status", "--porcelain"]
            && root == fixture.ctx.root && source.kind() == io::ErrorKind::NotFound)
    );

    let file_path = fixture.ctx.root.join("not-a-directory");
    fs::write(&file_path, "").unwrap();
    let invalid_root_ctx = Ctx {
        root: file_path.clone(),
        ..fixture.ctx
    };
    assert!(matches!(
        xtask::bench(&invalid_root_ctx, &[]),
        Err(Error::CreateDirectory { path, source })
            if path == file_path.join(xtask::BENCH_DIR) && source.kind() == io::ErrorKind::NotADirectory
    ));
    fs::remove_dir_all(file_path.parent().unwrap()).unwrap();
}

#[test]
fn child_failures_retain_exit_status_and_signal() {
    let _serial = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let fixture = Fixture::new("status");
    fixture.script("cargo", "exit 23");
    let step_error = xtask::dev_check(&fixture.ctx, true).unwrap_err();
    assert!(step_error.source().unwrap().is::<Box<ProcessFailure>>());
    assert!(matches!(step_error, Error::CargoFailed { source, memory_kib: None }
        if source.status.code() == Some(23) && source.program == fixture.ctx.cargo
            && source.root == fixture.ctx.root && source.args == ["fmt", "--all", "--", "--check"]));
    assert!(matches!(
        xtask::kani(&fixture.ctx),
        Err(Error::MissingCargoTool { tool: "kani", source, .. })
            if source.status.code() == Some(23) && source.args == ["kani", "--version"]
    ));
    assert!(matches!(
        xtask::dev_check(&fixture.ctx, false),
        Err(Error::MissingCargoTool { tool: "llvm-cov", source, .. }) if source.status.code() == Some(23)
    ));
    fixture.script("cargo", "case \"$2\" in --version) exit 0;; esac\nexit 24");
    assert!(matches!(
        xtask::kani(&fixture.ctx),
        Err(Error::CargoFailed { source, memory_kib: Some(xtask::KANI_MEMORY_KIB) }) if source.status.code() == Some(24)
    ));
    fixture.script("cargo", "kill -TERM $$");
    assert!(
        matches!(xtask::dev_check(&fixture.ctx, true), Err(Error::CargoFailed { source, .. })
        if source.status.code().is_none() && source.status.signal() == Some(15))
    );
    fixture.finish();
}

#[test]
fn git_preserves_failed_output_and_rejects_invalid_success_output() {
    let _serial = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let fixture = Fixture::new("git");
    fixture.script("git", "printf 'bad \\377\\n' >&2\nexit 42");
    let git_error = xtask::release(&fixture.ctx, &["0.2.0"]).unwrap_err();
    assert!(git_error.source().unwrap().is::<Box<ProcessFailure>>());
    assert!(matches!(git_error, Error::GitFailed { source }
        if source.status.code() == Some(42) && source.stderr == b"bad \xff\n" && source.args == ["status", "--porcelain"]));
    fixture.script("git", "printf '\\377'\nexit 0");
    assert!(matches!(
        xtask::release(&fixture.ctx, &["0.2.0"]),
        Err(Error::GitOutputUtf8 { args, source })
            if args == ["status", "--porcelain"] && source.as_bytes() == b"\xff"
    ));
    fixture.finish();
}

#[test]
fn release_retains_nested_check_and_current_version_causes() {
    let _serial = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let fixture = Fixture::new("release");
    fs::write(
        fixture.ctx.root.join("Cargo.toml"),
        "[workspace.package]\nversion = \"0.x.0\"\n",
    )
    .unwrap();
    let current_error = xtask::release(&fixture.ctx, &["0.2.0"]).unwrap_err();
    assert!(current_error.source().unwrap().is::<ParseIntError>());
    assert!(
        matches!(current_error, Error::InvalidCurrentVersion { version, current, source: Some(source) }
        if version == "0.2.0" && current == "0.x.0" && source.kind() == &IntErrorKind::InvalidDigit)
    );
    fs::write(
        fixture.ctx.root.join("Cargo.toml"),
        "[workspace.package]\nversion = \"0.1.0\"\n",
    )
    .unwrap();
    fixture.script("cargo", "exit 41");
    let release_error = xtask::release(&fixture.ctx, &["0.2.0"]).unwrap_err();
    assert!(release_error
        .to_string()
        .contains("the new version is left in the working tree"));
    assert!(release_error
        .source()
        .unwrap()
        .source()
        .unwrap()
        .is::<Box<ProcessFailure>>());
    assert!(matches!(release_error, Error::ReleaseCheck { source }
        if matches!(*source, Error::CargoFailed { source: ref process, .. }
            if process.status.code() == Some(41) && process.args == ["update", "--workspace"])));
    assert!(fs::read_to_string(fixture.ctx.root.join("Cargo.toml"))
        .unwrap()
        .contains("0.2.0"));
    fixture.finish();
}

#[test]
fn publish_errors_retain_stderr_progress_status_and_retries() {
    let _serial = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let fixture = Fixture::new("publish");
    fixture.script(
        "cargo",
        "case \"$3\" in lumen-cpu) exit 0;; esac\necho 'error: denied' >&2\nexit 101",
    );
    let publish_error = xtask::publish(&fixture.ctx).unwrap_err();
    assert!(publish_error.source().unwrap().is::<Box<ProcessFailure>>());
    assert!(matches!(publish_error, Error::PublishFailed { completed, source }
        if completed == "lumen-cpu 0.1.0: published\n" && source.status.code() == Some(101)
            && source.args == ["publish", "-p", "lumen-flashkv"] && source.stderr == b"error: denied\n"));
    fixture.script(
        "cargo",
        "echo call >> calls\necho 'error: status 429 Too Many Requests' >&2\nexit 102",
    );
    assert!(
        matches!(xtask::publish(&fixture.ctx), Err(Error::PublishRateLimited { completed, name, retries, source })
        if completed.is_empty() && name == "lumen-cpu" && retries == PUBLISH_RETRIES
            && source.status.code() == Some(102) && source.stderr == b"error: status 429 Too Many Requests\n")
    );
    assert_eq!(
        fs::read_to_string(fixture.ctx.root.join("calls"))
            .unwrap()
            .lines()
            .count(),
        PUBLISH_RETRIES as usize + 1
    );
    fixture.finish();
}

#[test]
fn stderr_read_failure_still_joins_the_child_and_keeps_its_status() {
    let _serial = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let fixture = Fixture::new("stderr");
    fixture.script(
        "cargo",
        "printf 'before\\n\\377\\n' >&2\nexec 2>&-\nsleep 0.05\necho joined > finished\nexit 17",
    );
    let stderr_error = xtask::publish(&fixture.ctx).unwrap_err();
    assert!(stderr_error.source().unwrap().is::<io::Error>());
    assert!(matches!(stderr_error, Error::CargoStderrRead { source, status, stderr }
        if source.kind() == io::ErrorKind::InvalidData && status.code() == Some(17) && stderr == "before\n"));
    assert_eq!(
        fs::read_to_string(fixture.ctx.root.join("finished")).unwrap(),
        "joined\n"
    );
    fixture.finish();
}

#[test]
fn release_write_failure_retains_the_io_cause() {
    let _serial = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let fixture = Fixture::new("write");
    fixture.script(
        "git",
        "if [ \"$1\" = log ]; then rm CHANGELOG.md; mkdir CHANGELOG.md; fi\nexit 0",
    );
    let write_error = xtask::release(&fixture.ctx, &["0.2.0"]).unwrap_err();
    assert!(write_error.source().unwrap().is::<io::Error>());
    assert!(matches!(write_error, Error::WriteFile { path, source }
        if path == fixture.ctx.root.join("CHANGELOG.md") && source.kind() == io::ErrorKind::IsADirectory));
    fixture.finish();
}
