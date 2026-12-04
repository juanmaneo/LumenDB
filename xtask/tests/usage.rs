use xtask_support::{stdout, success, Sandbox};

#[test]
fn usage_lists_the_available_commands() {
    let sandbox = Sandbox::new("usage", env!("CARGO_BIN_EXE_xtask"));
    for args in [&[][..], &["help"][..]] {
        let output = sandbox.xtask(args);
        success(&output);
        for task in [
            "dev-check",
            "kani",
            "bench",
            "perf",
            "vopr",
            "release VERSION",
            "publish",
            "security-check",
            "install-hooks",
        ] {
            assert!(stdout(&output).contains(task), "help must name {task}");
        }
    }
}
