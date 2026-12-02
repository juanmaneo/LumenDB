use xtask_support::{failure, success, Sandbox};

#[test]
fn development_checks_stop_at_the_first_failed_step() {
    let sandbox = Sandbox::new("dev-check", env!("CARGO_BIN_EXE_xtask"));
    success(&sandbox.xtask(&["dev-check"]));
    assert_eq!(
        sandbox.calls(),
        [
            "llvm-cov --version",
            "fmt --all -- --check",
            "clippy --workspace --all-targets -- -D warnings",
            "llvm-cov --workspace --fail-under-lines 100 --fail-under-regions 100",
        ],
        "coverage gate must follow formatting and lint checks"
    );
    sandbox.write_base("calls", "");
    success(&sandbox.xtask(&["dev-check", "--no-coverage"]));
    assert_eq!(sandbox.calls().last().expect("test call"), "test --workspace");
    for failing_step in ["fmt", "clippy", "test", "llvm-cov"] {
        sandbox.write_base("calls", "");
        sandbox.cargo(&format!(
            "case \"$*\" in '{failing_step} --version') exit 0;; esac\ncase \"$1\" in {failing_step}) exit 7;; esac"
        ));
        let args = if failing_step == "llvm-cov" {
            vec!["dev-check"]
        } else {
            vec!["dev-check", "--no-coverage"]
        };
        failure(&sandbox.xtask(&args), "exit status: 7");
        assert!(
            sandbox.calls().last().expect("failed call").starts_with(failing_step),
            "stop after first failure"
        );
    }
}

#[test]
fn kani_uses_a_virtual_memory_cap() {
    let sandbox = Sandbox::new("kani", env!("CARGO_BIN_EXE_xtask"));
    sandbox.cargo("case \"$2\" in --version) exit 0;; esac\nulimit -v > \"$XTASK_TEST_BASE/limit\"");
    success(&sandbox.xtask(&["kani"]));
    assert_eq!(
        std::fs::read_to_string(sandbox.base.join("limit"))
            .expect("recorded memory limit")
            .trim(),
        "8388608"
    );
}

#[test]
fn benchmark_and_simulation_arguments_reach_the_binary() {
    let sandbox = Sandbox::new("bench-vopr", env!("CARGO_BIN_EXE_xtask"));
    success(&sandbox.xtask(&["bench"]));
    assert!(sandbox.calls()[0].contains("--packets 4800000"), "default packet count");
    sandbox.write_base("calls", "");
    success(&sandbox.xtask(&["bench", "--packets", "10", "--min-mpps", "1.5"]));
    assert!(sandbox.calls()[0].contains("--packets 10"), "configured packet count");
    assert!(
        sandbox.calls()[1].ends_with("--min-mpps 1.5"),
        "forward regression threshold"
    );
    sandbox.write_base("calls", "");
    success(&sandbox.xtask(&["vopr"]));
    assert!(
        sandbox.calls()[0].ends_with("--seeds 200 --start 0"),
        "default simulation range"
    );
    sandbox.write_base("calls", "");
    success(&sandbox.xtask(&["vopr", "--seeds", "3", "--start", "8", "--replicas", "5"]));
    assert!(
        sandbox.calls()[0].ends_with("--seeds 3 --start 8 --replicas 5"),
        "configured simulation range"
    );
    for failing_command in ["gen-pcap", "parse-bench", "vopr"] {
        sandbox.cargo(&format!("case \"$*\" in *'{failing_command}'*) exit 9;; esac"));
        let task = if failing_command == "vopr" { "vopr" } else { "bench" };
        failure(&sandbox.xtask(&[task]), "exit status: 9");
    }
}
