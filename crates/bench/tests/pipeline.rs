//! The storage commands end to end: generate, ingest, query, write, kv, retain.

#[path = "support/command.rs"]
mod command;
#[path = "support/scratch.rs"]
mod scratch;

use command::{cmd, ok};
use scratch::tmp;

#[test]
fn gen_ingest_query_pipeline() {
    let d = tmp("pipeline");
    for format in ["pcap", "pcapng"] {
        let cap_path = d.join(format!("c.{format}"));
        let db_path = d.join(format!("db-{format}"));
        let (cap, db) = (cap_path.display(), db_path.display());
        let generated = ok(&format!(
            "gen-pcap {cap} --packets 2000 --flows 9 --format {format} --seed 3 --interval-ns 500"
        ));
        assert!(generated.starts_with("wrote 2000 packets"), "{generated}");
        let ingested = ok(&format!(
            "ingest {cap} --db {db} --threads 2 --bucket-ns 100000 --sync 0 --flush-points 50"
        ));
        assert!(
            ingested.contains("parsed 2000 packets") && ingested.contains("ingested"),
            "{ingested}"
        );
        let top = ok(&format!("query --db {db} --agg sum --top 3"));
        assert!(top.ends_with("3 rows\n"), "{top}");
        let total = ok(&format!(
            "query --db {db} --measurement traffic --field packets --agg sum \
             --start 0 --end 9223372036854775807 --every 3600000000000"
        ));
        assert!(total.contains("2000"), "{total}");
        for align in ["calendar", "start"] {
            let daily = ok(&format!(
                "query --db {db} --measurement traffic --field packets --agg sum \
                 --start 1970-01-01 --end now+1d --every 1d --align {align}"
            ));
            assert!(daily.contains("2000"), "{align}: {daily}");
        }
        // A fill makes a row for every empty day since 1970 too.
        let filled = ok(&format!(
            "query --db {db} --measurement traffic --field packets --agg sum \
             --start 1970-01-01 --end now+1d --every 1d --fill 0"
        ));
        let rows = filled.lines().count();
        assert!(filled.contains("2000") && rows > 20_000, "{rows} rows");
        let latest = ok(&format!("query --db {db} --latest 1"));
        assert!(latest.lines().count() > 2, "{latest}");
        assert!(
            latest
                .lines()
                .all(|l| l.ends_with(" rows") || l.split('\t').count() == 3),
            "{latest}"
        );
        let latest_top = ok(&format!("query --db {db} --latest 1 --top 2"));
        assert!(latest_top.ends_with("2 rows\n"), "{latest_top}");
        assert!(
            cmd(&format!("query --db {db} --latest 1 --agg sum")).is_err(),
            "--latest and --agg together must be refused"
        );
        let none = ok(&format!("query --db {db} --where proto=udp --where proto=tcp"));
        assert_eq!(none, "0 rows\n");
        assert!(
            cmd(&format!("query --db {db} --start 5 --end 5")).is_err(),
            "an empty time range must be refused"
        );
    }
    let torn = d.join("c.pcap");
    let bytes = std::fs::read(&torn).expect("read the pcap");
    std::fs::write(&torn, &bytes[..bytes.len() - 3]).expect("truncate the pcap");
    let torn_ingest = ok(&format!(
        "ingest {} --db {} --background 0",
        torn.display(),
        d.join("torn").display()
    ));
    assert!(torn_ingest.contains("torn tail ignored"), "{torn_ingest}");
    assert!(
        cmd(&format!("ingest {} --db x", d.join("missing").display())).is_err(),
        "a missing capture must fail"
    );
    std::fs::remove_dir_all(&d).expect("remove the scratch directory");
}

#[test]
fn gen_pcap_fails_on_a_missing_directory_or_a_full_disk() {
    assert!(
        cmd("gen-pcap /nonexistent-dir/x.pcap --packets 1").is_err(),
        "a capture in a missing directory must fail"
    );
    // /dev/full accepts the open and fails every write (ENOSPC): a large
    // capture fails while generating, a tiny one at the final flush.
    assert!(
        cmd("gen-pcap /dev/full --packets 10000").is_err(),
        "a large capture on a full disk must fail"
    );
    assert!(
        cmd("gen-pcap /dev/full --packets 1").is_err(),
        "a small capture on a full disk must fail at the final flush"
    );
}

#[test]
fn write_stores_line_protocol_and_rejects_bad_input() {
    let d = tmp("write");
    let lp = d.join("in.lp");
    std::fs::write(&lp, "cpu,host=a usage=1 10\ncpu,host=a usage=3 20\n").expect("write input");
    let db = d.join("db");
    let written = ok(&format!("write {} --db {}", lp.display(), db.display()));
    assert_eq!(written, "wrote 2 points\n");
    let mean = ok(&format!(
        "query --db {} --measurement cpu --field usage --where host=a --agg mean",
        db.display()
    ));
    assert_eq!(mean, format!("cpu,host=a\t{}\t2\n1 rows\n", i64::MIN));
    std::fs::write(&lp, "garbage").expect("write bad input");
    assert!(
        cmd(&format!("write {} --db {}", lp.display(), db.display())).is_err(),
        "garbage line protocol must be rejected"
    );
    assert!(
        cmd(&format!("write {} --db {}", d.join("nope").display(), db.display())).is_err(),
        "a missing input file must fail"
    );
    assert!(
        cmd(&format!("write --db {}", db.display())).is_err(),
        "write without an input file must fail"
    );
    std::fs::remove_dir_all(&d).expect("remove the scratch directory");
}

#[test]
fn kv_bench_reports_throughput() {
    let d = tmp("kv");
    let report = ok(&format!(
        "kv-bench --db {} --ops 500 --value-size 32 --batch 64 --sync 0",
        d.join("db").display()
    ));
    assert!(report.contains("read:  500/500 found"), "{report}");
    assert!(report.contains("scan:  500 entries"), "{report}");
    std::fs::remove_dir_all(&d).expect("remove the scratch directory");
}

#[test]
fn retention_from_the_command_line() {
    let d = tmp("retain");
    let db_path = d.join("db");
    let lp_path = d.join("in.lp");
    // Two points 25 hours apart: the old one is dropped, and the cutoff
    // goes by the newest point.
    std::fs::write(
        &lp_path,
        "cpu,host=a usage=1 1000000000000\ncpu,host=a usage=2 90000000000000\nmem,host=a free=3u 1000000000000\n",
    )
    .expect("write input");
    let (db, lp) = (db_path.display(), lp_path.display());
    assert_eq!(ok(&format!("write {lp} --db {db}")), "wrote 3 points\n");
    let rows =
        |measurement: &str, field: &str| ok(&format!("query --db {db} --measurement {measurement} --field {field}"));
    assert_eq!(
        ok(&format!("retain --db {db} --keep 1h --measurement nothing")),
        "no data: nothing to drop\n"
    );
    assert_eq!(
        ok(&format!("retain --db {db} --keep 1h --measurement cpu")),
        "dropped 1 chunks that end before 86400000000000 ns since 1970\n"
    );
    assert_eq!(rows("cpu", "usage"), "cpu,host=a\t90000000000000\t2\n1 rows\n");
    assert_eq!(rows("mem", "free"), "mem,host=a\t1000000000000\t3u\n1 rows\n");
    assert_eq!(
        ok(&format!("retain --db {db} --keep 1h")),
        "dropped 1 chunks that end before 86400000000000 ns since 1970\n"
    );
    assert_eq!(rows("mem", "free"), "0 rows\n");
    assert_eq!(
        ok(&format!("retain --db {db} --keep 1h")),
        "dropped 0 chunks that end before 86400000000000 ns since 1970\n"
    );
    assert_eq!(rows("cpu", "usage"), "cpu,host=a\t90000000000000\t2\n1 rows\n");
    std::fs::remove_dir_all(&d).expect("remove the scratch directory");
}
