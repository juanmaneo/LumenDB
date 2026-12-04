use xtask_support::{failure, stdout, success, Sandbox};

#[test]
fn accepted_advisories_are_ignored_by_audit_too() {
    let sandbox = Sandbox::new("security-ignore", env!("CARGO_BIN_EXE_xtask"));
    sandbox.write(
        "deny.toml",
        "[advisories]\nignore = [\"RUSTSEC-0000-0001\", { id = \"RUSTSEC-0000-0002\", reason = \"tested\" }]\n",
    );
    let output = sandbox.xtask(&["security-check"]);
    success(&output);
    assert!(stdout(&output).contains("security-check passed"), "success message");
    assert_eq!(
        sandbox.calls(),
        [
            "audit --version",
            "deny --version",
            "audit --ignore RUSTSEC-0000-0001 --ignore RUSTSEC-0000-0002",
            "deny check",
        ],
        "audit must ignore what deny.toml accepts, then deny must check"
    );
}

#[test]
fn audit_runs_without_ignores_when_deny_toml_accepts_none() {
    let sandbox = Sandbox::new("security-none", env!("CARGO_BIN_EXE_xtask"));
    for policy in ["[advisories]\n", "[bans]\nmultiple-versions = \"warn\"\n"] {
        sandbox.write("deny.toml", policy);
        sandbox.write_base("calls", "");
        success(&sandbox.xtask(&["security-check"]));
        assert_eq!(
            sandbox.calls(),
            ["audit --version", "deny --version", "audit", "deny check"],
            "policy {policy:?}"
        );
    }
}

#[test]
fn missing_tools_are_reported_with_how_to_install_them() {
    let sandbox = Sandbox::new("security-tools", env!("CARGO_BIN_EXE_xtask"));
    sandbox.write("deny.toml", "[advisories]\n");
    for tool in ["audit", "deny"] {
        sandbox.cargo(&format!("case \"$*\" in '{tool} --version') exit 1;; esac"));
        failure(
            &sandbox.xtask(&["security-check"]),
            &format!("cargo-{tool} is not installed: run `cargo install --locked cargo-{tool}`"),
        );
    }
}

#[test]
fn a_failing_check_stops_security_check() {
    let sandbox = Sandbox::new("security-fail", env!("CARGO_BIN_EXE_xtask"));
    sandbox.write("deny.toml", "[advisories]\n");
    for failing_step in ["audit", "deny check"] {
        sandbox.write_base("calls", "");
        sandbox.cargo(&format!(
            "case \"$*\" in *--version) exit 0;; '{failing_step}'*) exit 7;; esac"
        ));
        failure(&sandbox.xtask(&["security-check"]), "exit status: 7");
        assert!(
            sandbox.calls().last().expect("failed call").starts_with(failing_step),
            "{failing_step} must be the last check run"
        );
    }
}

#[test]
fn a_missing_deny_toml_is_an_error() {
    let sandbox = Sandbox::new("security-missing", env!("CARGO_BIN_EXE_xtask"));
    failure(&sandbox.xtask(&["security-check"]), "cannot read");
}

#[test]
fn a_malformed_deny_toml_is_an_error() {
    let sandbox = Sandbox::new("security-malformed", env!("CARGO_BIN_EXE_xtask"));
    sandbox.write("deny.toml", "[advisories\n");
    failure(&sandbox.xtask(&["security-check"]), "cannot parse");
}
