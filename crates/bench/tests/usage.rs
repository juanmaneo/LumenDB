//! The library entry point prints the usage text when given no arguments.

#[test]
fn run_without_arguments_prints_usage() {
    let out = lumen_bench::run(&[]).expect("no arguments is not an error");
    assert!(out.starts_with("usage"), "usage text expected, got {out:?}");
}
