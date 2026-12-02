//! Runs command lines through the public runner, split on whitespace.

/// Runs `line` as `bench` would and returns its output or its error.
pub fn cmd(line: &str) -> lumen_bench::Res<String> {
    let args: Vec<String> = line.split_whitespace().map(String::from).collect();
    lumen_bench::run(&args)
}

/// The output of a command line that must succeed.
pub fn ok(line: &str) -> String {
    cmd(line).expect("the command should succeed")
}
