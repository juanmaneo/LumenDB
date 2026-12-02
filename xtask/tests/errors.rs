use std::ffi::OsStr;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use xtask_support::{failure, stderr, Sandbox};

#[test]
fn child_failures_show_status_and_memory_limit() {
    let sandbox = Sandbox::new("child-errors", env!("CARGO_BIN_EXE_xtask"));
    sandbox.cargo("exit 23");
    failure(&sandbox.xtask(&["dev-check", "--no-coverage"]), "exit status: 23");
    failure(&sandbox.xtask(&["dev-check"]), "cargo-llvm-cov is not installed");
    failure(&sandbox.xtask(&["kani"]), "cargo-kani is not installed");
    sandbox.cargo("case \"$2\" in --version) exit 0;; esac\nexit 24");
    failure(&sandbox.xtask(&["kani"]), "memory limit 8388608 KiB");
    sandbox.cargo("kill -TERM $$");
    failure(&sandbox.xtask(&["dev-check", "--no-coverage"]), "signal: 15");
}

#[test]
fn spawn_failures_preserve_the_executable_and_io_cause() {
    let sandbox = Sandbox::new("spawn-errors", env!("CARGO_BIN_EXE_xtask"));
    let missing = sandbox.base.join("missing");
    failure(
        &sandbox.xtask_with(&["kani"], &[("PATH", Some(missing.as_os_str()))]),
        "No such file",
    );
    for task in ["kani", "publish"] {
        failure(
            &sandbox.xtask_with(&[task], &[("XTASK_CARGO", Some(missing.as_os_str()))]),
            "No such file",
        );
    }
    failure(
        &sandbox.xtask_with(&["release", "0.2.0"], &[("XTASK_GIT", Some(missing.as_os_str()))]),
        "No such file",
    );
    sandbox.write("target", "not a directory");
    failure(&sandbox.xtask(&["bench"]), "cannot create");
    let outside = sandbox.base.join("plain/xtask");
    fs::create_dir_all(&outside).expect("create non-repository");
    failure(
        &sandbox.xtask_with(
            &["release", "0.2.0"],
            &[("CARGO_MANIFEST_DIR", Some(outside.as_os_str()))],
        ),
        "not a git repository",
    );
    failure(
        &sandbox.xtask_with(&["publish"], &[("CARGO_MANIFEST_DIR", Some(outside.as_os_str()))]),
        "cannot read",
    );
}

#[test]
fn git_diagnostics_and_invalid_utf8_are_not_discarded() {
    let sandbox = Sandbox::new("git-errors", env!("CARGO_BIN_EXE_xtask"));
    sandbox.script("git", "printf 'bad \\377\\n' >&2\nexit 42");
    let failed = sandbox.xtask(&["release", "0.2.0"]);
    failure(&failed, "bad");
    assert!(stderr(&failed).contains("exit status: 42"), "preserve git exit status");
    sandbox.script("git", "printf '\\377'\nexit 0");
    failure(&sandbox.xtask(&["release", "0.2.0"]), "returned invalid UTF-8");
}

#[test]
fn release_failure_leaves_edits_for_inspection_without_tagging() {
    let sandbox = Sandbox::new("release-failure", env!("CARGO_BIN_EXE_xtask"));
    sandbox.cargo("case \"$1\" in fmt) exit 41;; esac");
    let output = sandbox.xtask(&["release", "0.2.0"]);
    failure(&output, "the new version is left in the working tree");
    assert!(
        stderr(&output).contains("exit status: 41"),
        "nested process cause must be visible"
    );
    assert!(sandbox.read("Cargo.toml").contains("0.2.0"), "retain manifest edits");
    assert!(
        sandbox.git(&["tag", "--list", "v0.2.0"]).is_empty(),
        "failed release must not tag"
    );
}

#[test]
fn release_file_and_date_errors_are_reported() {
    let sandbox = Sandbox::new("release-io", env!("CARGO_BIN_EXE_xtask"));
    for value in [OsStr::new("bad"), OsStr::new("-1")] {
        failure(
            &sandbox.xtask_with(&["release", "0.2.0"], &[("SOURCE_DATE_EPOCH", Some(value))]),
            "SOURCE_DATE_EPOCH: invalid number",
        );
    }
    failure(
        &sandbox.xtask_with(
            &["release", "0.2.0"],
            &[("SOURCE_DATE_EPOCH", Some(OsStr::new("18446744073709551615")))],
        ),
        "SOURCE_DATE_EPOCH 18446744073709551615 is too large for a date",
    );
    failure(
        &sandbox.xtask_with(
            &["release", "0.2.0"],
            &[("SOURCE_DATE_EPOCH", Some(OsStr::new("99999999999999")))],
        ),
        "SOURCE_DATE_EPOCH 99999999999999 is outside the supported dates",
    );
    let manifest = sandbox.repo.join("Cargo.toml");
    fs::set_permissions(&manifest, fs::Permissions::from_mode(0o444)).expect("make manifest read-only");
    failure(&sandbox.xtask(&["release", "0.2.0"]), "cannot write");
    fs::set_permissions(manifest, fs::Permissions::from_mode(0o644)).expect("restore fixture permissions");
    failure(
        &sandbox.xtask_with(
            &["release", "0.2.0"],
            &[(
                "SOURCE_DATE_EPOCH",
                Some(std::os::unix::ffi::OsStrExt::from_bytes(b"\xff")),
            )],
        ),
        "SOURCE_DATE_EPOCH is not valid UTF-8",
    );
    sandbox.write("CHANGELOG.md", [0xff]);
    sandbox.commit_all("invalid changelog encoding");
    failure(&sandbox.xtask(&["release", "0.2.0"]), "cannot read");
    sandbox.write("Cargo.toml", [0xff]);
    sandbox.commit_all("invalid manifest encoding");
    failure(&sandbox.xtask(&["release", "0.2.0"]), "cannot read");
}

#[test]
fn git_failures_stop_each_release_stage() {
    for prefix in ["tag --list", "log ", "commit ", "tag -a"] {
        let sandbox = Sandbox::new("git-stage", env!("CARGO_BIN_EXE_xtask"));
        sandbox.script("git", &format!(
            "case \"$*\" in \"{prefix}\"*) echo 'git stage refused' >&2; exit 42;; esac\nexec git --no-pager -c user.name=xtask -c user.email=xtask@example.invalid -c commit.gpgSign=false -c tag.gpgSign=false \"$@\""
        ));
        failure(&sandbox.xtask(&["release", "0.2.0"]), "git stage refused");
    }
    let sandbox = Sandbox::new("publish-git-stage", env!("CARGO_BIN_EXE_xtask"));
    sandbox.script("git", "echo 'tag listing failed' >&2\nexit 42");
    failure(&sandbox.xtask(&["publish"]), "tag listing failed");
}
