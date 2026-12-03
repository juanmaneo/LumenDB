use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use xtask_support::{failure, success, Sandbox};

#[test]
fn configuration_is_scoped_to_the_child_process() {
    let sandbox = Sandbox::new("configuration", env!("CARGO_BIN_EXE_xtask"));
    success(&sandbox.xtask_with(
        &["help"],
        &[
            ("XTASK_CARGO", None),
            ("CARGO", None),
            ("XTASK_GIT", None),
            ("CARGO_MANIFEST_DIR", None),
            ("XTASK_PUBLISH_PAUSE_MS", None),
        ],
    ));
    let cargo_path = sandbox.base.join("bin/cargo");
    success(&sandbox.xtask_with(
        &["dev-check", "--no-coverage"],
        &[("XTASK_CARGO", None), ("CARGO", Some(cargo_path.as_os_str()))],
    ));
    for name in ["XTASK_CARGO", "XTASK_GIT", "XTASK_HYPERFINE", "XTASK_PUBLISH_PAUSE_MS"] {
        failure(
            &sandbox.xtask_with(&["help"], &[(name, Some(OsStr::from_bytes(b"\xff")))]),
            "not valid UTF-8",
        );
    }
    failure(
        &sandbox.xtask_with(
            &["help"],
            &[("XTASK_CARGO", None), ("CARGO", Some(OsStr::from_bytes(b"\xfe")))],
        ),
        "CARGO is not valid UTF-8",
    );
    failure(
        &sandbox.xtask_with(&["help"], &[("XTASK_PUBLISH_PAUSE_MS", Some(OsStr::new("bad")))]),
        "invalid number",
    );
    failure(
        &sandbox.xtask_with(&["help"], &[("CARGO_MANIFEST_DIR", Some(OsStr::new("/")))]),
        "no workspace parent",
    );
    let invalid_argument = sandbox
        .command()
        .arg(OsStr::from_bytes(b"\xff"))
        .output()
        .expect("run invalid argument");
    failure(&invalid_argument, "argument is not valid UTF-8");
}

#[test]
fn unknown_tasks_and_flags_are_rejected() {
    let sandbox = Sandbox::new("arguments", env!("CARGO_BIN_EXE_xtask"));
    for args in [&["deploy"][..], &["dev-check", "--foo"][..]] {
        failure(&sandbox.xtask(args), "unknown task");
    }
    for args in [&["release"][..], &["release", "0.2.0", "extra"][..]] {
        failure(&sandbox.xtask(args), "release needs the new version");
    }
    for task in ["bench", "vopr"] {
        failure(&sandbox.xtask(&[task, "--unknown", "1"]), "unknown");
        failure(&sandbox.xtask(&[task, "--seeds"]), "needs a value");
    }
    failure(&sandbox.xtask(&["bench", "--packets", "-1"]), "invalid digit");
    failure(&sandbox.xtask(&["bench", "--min-mpps", "bad"]), "invalid float");
    failure(&sandbox.xtask(&["vopr", "--seeds", "bad"]), "invalid digit");
    for version in ["1.2", "1.2.3.4"] {
        failure(&sandbox.xtask(&["release", version]), "three dot-separated");
    }
    for version in ["x.2.3", "1.x.3", "1.2.x"] {
        failure(&sandbox.xtask(&["release", version]), "invalid digit");
    }
}
