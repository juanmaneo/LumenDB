use std::ffi::OsStr;
use xtask_support::{failure, success, Sandbox};

#[test]
fn release_bumps_local_dependencies_and_tags_the_checked_commit() {
    let sandbox = Sandbox::new("release", env!("CARGO_BIN_EXE_xtask"));
    success(&sandbox.xtask_with(
        &["release", "0.1.1"],
        &[("SOURCE_DATE_EPOCH", Some(OsStr::new("1799088000")))],
    ));
    let manifest = sandbox.read("Cargo.toml");
    assert!(
        manifest.contains("cpu = { path = \"crates/cpu\", version = \"0.1.1\" }"),
        "bump internal dependency"
    );
    assert!(
        manifest.contains("other = \"0.1.0\""),
        "leave external dependency unchanged"
    );
    let changelog = sandbox.read("CHANGELOG.md");
    assert!(
        changelog.contains("## [0.1.1] - 2027-01-04"),
        "use reproducible UTC date"
    );
    assert!(
        changelog.contains("## [Unreleased]\n\n## [0.1.1]"),
        "start a new unreleased section"
    );
    assert!(changelog.contains("## [0.1.0]"), "retain old release notes");
    assert_eq!(
        sandbox.git(&["rev-parse", "HEAD"]),
        sandbox.git(&["rev-parse", "v0.1.1^{}"]),
        "tag the checked commit"
    );
    assert!(
        sandbox.git(&["status", "--porcelain"]).is_empty(),
        "release leaves clean workspace"
    );
    assert!(
        sandbox
            .calls()
            .contains(&"publish --workspace --dry-run --allow-dirty".to_owned()),
        "release only dry-runs publishing"
    );
}

#[test]
fn empty_notes_are_generated_from_commits() {
    let sandbox = Sandbox::new("generated-notes", env!("CARGO_BIN_EXE_xtask"));
    sandbox.write("CHANGELOG.md", "## [Unreleased]\n");
    sandbox.commit_all("Keep snapshots durable");
    success(&sandbox.xtask_with(&["release", "0.2.0"], &[("SOURCE_DATE_EPOCH", None)]));
    assert!(
        sandbox.read("CHANGELOG.md").contains("- Keep snapshots durable"),
        "fall back to commit subjects"
    );
}

#[test]
fn calendar_handles_epoch_leap_day_and_century() {
    for (epoch, expected) in [
        ("0", "1970-01-01"),
        ("1709164800", "2024-02-29"),
        ("4107542400", "2100-03-01"),
    ] {
        let sandbox = Sandbox::new(expected, env!("CARGO_BIN_EXE_xtask"));
        success(&sandbox.xtask_with(&["release", "0.2.0"], &[("SOURCE_DATE_EPOCH", Some(OsStr::new(epoch)))]));
        assert!(
            sandbox.read("CHANGELOG.md").contains(expected),
            "UTC date for {epoch} must be {expected}"
        );
    }
}

#[test]
fn release_refuses_dirty_trees_existing_tags_and_non_increasing_versions() {
    let sandbox = Sandbox::new("release-preconditions", env!("CARGO_BIN_EXE_xtask"));
    failure(&sandbox.xtask(&["release", "0.1.0"]), "tag v0.1.0 already exists");
    failure(&sandbox.xtask(&["release", "0.0.9"]), "does not come after");
    sandbox.write("untracked", "work in progress");
    failure(&sandbox.xtask(&["release", "0.2.0"]), "working tree has changes");
}

#[test]
fn missing_and_invalid_workspace_versions_are_reported() {
    let sandbox = Sandbox::new("versions", env!("CARGO_BIN_EXE_xtask"));
    for manifest in [
        "[workspace]\n",
        "[workspace.package]\nname = \"test\"\n[dependencies]\nversion = \"1.0.0\"\n",
    ] {
        sandbox.write("Cargo.toml", manifest);
        sandbox.commit_all("invalid manifest");
        failure(
            &sandbox.xtask(&["release", "0.2.0"]),
            "no version in [workspace.package]",
        );
        failure(&sandbox.xtask(&["publish"]), "no version in [workspace.package]");
    }
    for current in ["0.x.1", "0.1"] {
        sandbox.write("Cargo.toml", format!("[workspace.package]\nversion = \"{current}\"\n"));
        sandbox.commit_all("invalid current version");
        failure(
            &sandbox.xtask(&["release", "0.2.0"]),
            "invalid current workspace version",
        );
    }
}

#[test]
fn release_requires_changelog_notes_or_commits() {
    let sandbox = Sandbox::new("no-notes", env!("CARGO_BIN_EXE_xtask"));
    sandbox.write("CHANGELOG.md", "## Other\n");
    sandbox.commit_all("no unreleased section");
    failure(
        &sandbox.xtask(&["release", "0.2.0"]),
        "has no \"## [Unreleased]\" section",
    );
    sandbox.write("CHANGELOG.md", "## [Unreleased]\n");
    sandbox.commit_all("empty unreleased section");
    sandbox.git(&["tag", "--force", "v0.1.0"]);
    failure(&sandbox.xtask(&["release", "0.2.0"]), "nothing to release");
}
