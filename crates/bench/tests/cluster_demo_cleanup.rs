#[test]
fn a_default_demo_reports_a_cleanup_failure() {
    let dir = std::env::temp_dir().join(format!("lumendb-cluster-demo-{}", std::process::id()));
    assert!(!dir.exists(), "the default demo path must be available");
    std::fs::write(&dir, b"blocks the demo directory").expect("create the blocking file");

    let args = [
        "cluster-demo".to_owned(),
        "--packets".to_owned(),
        "200".to_owned(),
        "--flows".to_owned(),
        "2".to_owned(),
    ];
    let error = lumen_bench::run(&args).expect_err("the blocked demo path should fail");
    assert!(error.to_string().contains("removing demo directory"), "{error}");
    std::fs::remove_file(dir).expect("remove the blocking file");
}
