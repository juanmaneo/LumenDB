//! Usage text and argument errors, through the public runner.

#[path = "support/command.rs"]
mod command;
#[path = "support/failure.rs"]
mod failure;

use command::ok;
use failure::err;

#[test]
fn usage_is_printed_without_a_command_and_for_help() {
    assert_eq!(ok(""), lumen_bench::USAGE);
    assert_eq!(ok("help"), lumen_bench::USAGE);
}

#[test]
fn unknown_command_is_named() {
    assert!(err("frobnicate").starts_with("unknown command"));
}

#[test]
fn query_and_ingest_flags_are_checked() {
    assert_eq!(err("query --db"), "--db needs a value");
    assert_eq!(err("query --bogus 1"), "unknown flag --bogus");
    assert_eq!(err("query"), "missing --db");
    assert_eq!(err("ingest --db x"), "missing capture file");
    assert_eq!(
        err("query --db x --where nope"),
        "--where expects tag=value, got \"nope\""
    );
    assert_eq!(err("query --db x --agg median"), "unknown aggregate \"median\"");
    assert_eq!(err("query --db x --every soon"), "--every: invalid duration \"soon\"");
    assert_eq!(err("query --db x --every -1"), "--every: invalid duration \"-1\"");
    assert_eq!(err("query --db x --align never"), "unknown alignment \"never\"");
    assert_eq!(err("query --db x --fill nan"), "unknown fill \"nan\"");
    assert_eq!(err("query --db x --latest soon"), "--latest: invalid number \"soon\"");
    assert_eq!(err("query --db x --sync maybe"), "--sync: invalid number \"maybe\"");
    assert_eq!(
        err("query --db x --background maybe"),
        "--background: invalid number \"maybe\""
    );
    assert_eq!(err("query --db x --fail-after z"), "--fail-after: invalid number \"z\"");
    assert_eq!(err("query --db x --flush-points z"), "unknown flag --flush-points");
    assert_eq!(
        err("ingest c --db x --flush-points z --threads 1"),
        "--flush-points: invalid number \"z\""
    );
    assert_eq!(err("query --db x --top z"), "--top: invalid number \"z\"");
    for (args, want) in [
        ("query --db x --start z", "--start: invalid time \"z\""),
        ("query --db x --end 2024-13-01", "--end: invalid time \"2024-13-01\""),
        ("ingest c --x 1", "unknown flag --x"),
        ("ingest c --db x --threads z", "--threads: invalid number \"z\""),
        ("ingest c --db x --bucket-ns z", "--bucket-ns: invalid number \"z\""),
        ("write f --x 1", "unknown flag --x"),
        ("write f", "missing --db"),
    ] {
        assert_eq!(err(args), want, "{args}");
    }
}

#[test]
fn generation_and_benchmark_flags_are_checked() {
    assert_eq!(err("gen-pcap"), "missing output file");
    assert_eq!(err("gen-pcap f --packets -1"), "--packets: invalid number \"-1\"");
    assert_eq!(err("gen-pcap f --format nope"), "unknown format \"nope\"");
    assert_eq!(
        err("gen-pcap f --flows 99999999999"),
        "--flows: invalid number \"99999999999\""
    );
    for (args, want) in [
        ("gen-pcap f --x 1", "unknown flag --x"),
        ("gen-pcap f --flows z", "--flows: invalid number \"z\""),
        ("gen-pcap f --seed z", "--seed: invalid number \"z\""),
        ("gen-pcap f --interval-ns z", "--interval-ns: invalid number \"z\""),
        ("kv-bench --x 1", "unknown flag --x"),
        ("kv-bench --ops z", "--ops: invalid number \"z\""),
        ("kv-bench --value-size z", "--value-size: invalid number \"z\""),
        ("kv-bench --batch z", "--batch: invalid number \"z\""),
        ("kv-bench", "missing --db"),
        ("kv-bench --db x --sync z", "--sync: invalid number \"z\""),
        ("crc-bench --x 1", "unknown flag --x"),
        ("crc-bench --size z", "--size: invalid number \"z\""),
        ("crc-bench --mb z", "--mb: invalid number \"z\""),
        ("parse-bench", "missing capture file"),
        ("parse-bench c --x 1", "unknown flag --x"),
        ("parse-bench c --threads z", "--threads: invalid number \"z\""),
        ("parse-bench c --runs z", "--runs: invalid number \"z\""),
        ("parse-bench c --min-mpps z", "--min-mpps: invalid number \"z\""),
    ] {
        assert_eq!(err(args), want, "{args}");
    }
}

#[test]
fn cluster_and_simulator_flags_are_checked() {
    for (args, want) in [
        ("retain --db x", "missing --keep"),
        ("retain --keep 1h", "missing --db"),
        ("retain --db x --keep soon", "--keep: invalid duration \"soon\""),
        ("retain --db x --keep 0", "--keep must be more than 0"),
        ("retain --db x --keep 0s", "--keep must be more than 0"),
        ("retain --db x --keep 1h --every 1m", "unknown flag --every"),
        ("vopr --x 1", "unknown flag --x"),
        ("vopr --seeds z", "--seeds: invalid number \"z\""),
        ("vopr --start z", "--start: invalid number \"z\""),
        ("vopr --replicas z", "--replicas: invalid number \"z\""),
        ("vopr --voters z", "--voters: invalid number \"z\""),
        ("vopr --ticks z", "--ticks: invalid number \"z\""),
        ("vopr --heal-ticks z", "--heal-ticks: invalid number \"z\""),
        ("vopr --replicas 0", "--replicas must be between 1 and 64"),
        ("vopr --replicas 65", "--replicas must be between 1 and 64"),
        ("cluster-demo --nodes 0", "--nodes must be between 1 and 7"),
        ("cluster-demo --nodes 8", "--nodes must be between 1 and 7"),
        (
            "cluster-demo --flows 99999999999",
            "--flows: invalid number \"99999999999\"",
        ),
        ("cluster-demo --x 1", "unknown flag --x"),
    ] {
        assert_eq!(err(args), want, "{args}");
    }
    assert!(err("cluster-demo --nodes x").contains("--nodes: invalid number"));
}
