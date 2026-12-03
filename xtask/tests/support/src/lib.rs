//! Subprocess fixtures for xtask integration tests. No command reaches crates.io.

use std::ffi::OsStr;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::{Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

// A fork must not inherit a sibling test's writable script descriptor (ETXTBSY).
static SERIAL: Mutex<()> = Mutex::new(());

pub struct Sandbox {
    pub base: PathBuf,
    pub repo: PathBuf,
    binary: &'static str,
    _serial: MutexGuard<'static, ()>,
}

impl Sandbox {
    pub fn new(name: &str, binary: &'static str) -> Self {
        let serial = SERIAL.lock().expect("sandbox lock must not be poisoned");
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let base = std::env::temp_dir().join(format!("lumendb-xtask-{}-{name}-{nonce}", std::process::id()));
        let repo = base.join("repo");
        fs::create_dir_all(repo.join("xtask")).expect("create sandbox workspace");
        fs::create_dir(base.join("bin")).expect("create sandbox executables");
        let sandbox = Self {
            base,
            repo,
            binary,
            _serial: serial,
        };
        sandbox.script("git", "exec git --no-pager -c user.name=xtask -c user.email=xtask@example.invalid -c commit.gpgSign=false -c tag.gpgSign=false -c tag.forceSignAnnotated=false \"$@\"");
        sandbox.cargo("exit 0");
        sandbox.script(
            "hyperfine",
            "printf 'hyperfine %s\\n' \"$*\" >> \"$XTASK_TEST_CALLS\"\n[ -z \"$XTASK_TEST_HYPERFINE_EXIT\" ] || exit \"$XTASK_TEST_HYPERFINE_EXIT\"",
        );
        sandbox.write_base("calls", "");
        sandbox.write("Cargo.toml", "[workspace.package]\nversion = \"0.1.0\"\n\n[workspace.dependencies]\ncpu = { path = \"crates/cpu\", version = \"0.1.0\" }\nother = \"0.1.0\"\n");
        sandbox.write(
            "CHANGELOG.md",
            "# Changelog\n\n## [Unreleased]\n\n- Preserve durable writes.\n\n## [0.1.0]\n\n- Initial release.\n",
        );
        sandbox.git(&["init", "-q"]);
        sandbox.commit_all("initial release");
        sandbox.git(&["tag", "v0.1.0"]);
        sandbox
    }

    pub fn script(&self, name: &str, body: &str) {
        let path = self.base.join("bin").join(name);
        fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write fake executable");
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("make fixture executable");
    }

    pub fn cargo(&self, body: &str) {
        self.script(
            "cargo",
            &format!("printf '%s\\n' \"$*\" >> \"$XTASK_TEST_CALLS\"\n{body}"),
        );
    }

    pub fn xtask(&self, args: &[&str]) -> Output {
        self.xtask_with(args, &[])
    }

    pub fn xtask_with(&self, args: &[&str], overrides: &[(&str, Option<&OsStr>)]) -> Output {
        let mut command = self.command();
        command.args(args);
        for (name, value) in overrides {
            match value {
                Some(configured) => {
                    command.env(name, configured);
                }
                None => {
                    command.env_remove(name);
                }
            }
        }
        command.output().expect("run xtask subprocess")
    }

    pub fn command(&self) -> Command {
        let mut command = Command::new(self.binary);
        command
            .current_dir(&self.repo)
            .env("CARGO_MANIFEST_DIR", self.repo.join("xtask"))
            .env("XTASK_CARGO", self.base.join("bin/cargo"))
            .env("XTASK_GIT", self.base.join("bin/git"))
            .env("XTASK_HYPERFINE", self.base.join("bin/hyperfine"))
            .env("XTASK_TEST_CALLS", self.base.join("calls"))
            .env("XTASK_TEST_BASE", &self.base)
            .env("XTASK_PUBLISH_PAUSE_MS", "0")
            .env("SOURCE_DATE_EPOCH", "1799020800")
            .env("GIT_EDITOR", "true")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env_remove("CARGO");
        command
    }

    pub fn git(&self, args: &[&str]) -> String {
        let output = Command::new(self.base.join("bin/git"))
            .args(args)
            .current_dir(&self.repo)
            .env("GIT_EDITOR", "true")
            .output()
            .expect("run sandbox git");
        success(&output);
        stdout(&output)
    }

    pub fn commit_all(&self, message: &str) {
        self.git(&["add", "."]);
        self.git(&["commit", "-q", "-m", message]);
    }

    pub fn write(&self, path: &str, bytes: impl AsRef<[u8]>) {
        fs::write(self.repo.join(path), bytes).expect("write sandbox workspace file");
    }

    pub fn write_base(&self, path: &str, bytes: impl AsRef<[u8]>) {
        fs::write(self.base.join(path), bytes).expect("write sandbox control file");
    }

    pub fn read(&self, path: &str) -> String {
        fs::read_to_string(self.repo.join(path)).expect("read sandbox workspace file")
    }

    pub fn calls(&self) -> Vec<String> {
        fs::read_to_string(self.base.join("calls"))
            .expect("read cargo calls")
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

pub fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

pub fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

pub fn success(output: &Output) {
    assert!(
        output.status.success(),
        "command must succeed: {}\n{}",
        stdout(output),
        stderr(output)
    );
}

pub fn failure(output: &Output, expected: &str) {
    assert_eq!(output.status.code(), Some(1), "xtask must fail: {}", stdout(output));
    assert!(
        stderr(output).contains(expected),
        "expected diagnostic {expected:?}, got {}",
        stderr(output)
    );
}
