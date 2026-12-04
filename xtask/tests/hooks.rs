use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use xtask_support::{failure, success, Sandbox};

#[test]
fn install_hooks_points_git_at_the_committed_hooks() {
    let sandbox = Sandbox::new("hooks", env!("CARGO_BIN_EXE_xtask"));
    failure(&sandbox.xtask(&["install-hooks"]), "cannot read");
    fs::create_dir_all(sandbox.repo.join(".githooks")).expect("create hooks directory");
    sandbox.write(".githooks/pre-push", "#!/bin/sh\n");
    success(&sandbox.xtask(&["install-hooks"]));
    assert_eq!(sandbox.git(&["config", "--get", "core.hooksPath"]).trim(), ".githooks");
    success(&sandbox.xtask(&["install-hooks"]));
    assert_eq!(sandbox.git(&["config", "--get", "core.hooksPath"]).trim(), ".githooks");
}

#[test]
fn install_hooks_reports_a_git_that_cannot_run() {
    let sandbox = Sandbox::new("hooks-git", env!("CARGO_BIN_EXE_xtask"));
    fs::create_dir_all(sandbox.repo.join(".githooks")).expect("create hooks directory");
    sandbox.write(".githooks/pre-push", "#!/bin/sh\n");
    let missing = sandbox.base.join("missing");
    failure(
        &sandbox.xtask_with(&["install-hooks"], &[("XTASK_GIT", Some(missing.as_os_str()))]),
        "No such file",
    );
}

#[test]
fn the_committed_pre_push_hook_runs_security_check() {
    let hook = Path::new(env!("CARGO_MANIFEST_DIR")).join("../.githooks/pre-push");
    let text = fs::read_to_string(&hook).expect("committed pre-push hook");
    assert!(
        text.contains("cargo xtask security-check"),
        "the hook must run security-check"
    );
    let mode = fs::metadata(&hook).expect("hook metadata").permissions().mode();
    assert_ne!(mode & 0o111, 0, "git only runs an executable hook");
}
