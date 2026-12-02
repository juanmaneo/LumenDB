//! The usage text names the main commands.

#[test]
fn usage_lists_dev_check() {
    assert!(xtask::USAGE.contains("dev-check"), "usage must name dev-check");
}
