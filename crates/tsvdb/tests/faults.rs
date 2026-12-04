//! Failed I/O and power loss: every acknowledged point must be readable after
//! recovery and nothing else, and a database that failed a write refuses the
//! work that follows.

#[path = "support/points.rs"]
mod points;
#[path = "support/scratch.rs"]
mod scratch;

use flashkv::env::{Env, FaultEnv, OsEnv};
use lumen_tsvdb::query::top_flows;
use lumen_tsvdb::{Db, Query};
use pcapfast::{FlowKey, FlowTable};
use points::cpu;
use scratch::{opts, Scratch};
use std::path::Path;
use std::sync::Arc;

/// Writes, flushes and compacts, then reopens. Stops at the first failed I/O,
/// and records in `acked` the timestamps that were acknowledged before it.
fn write_then_reopen(env: Arc<dyn Env>, dir: &Path, acked: &mut Vec<i64>, q: &Query) -> lumen_tsvdb::Result<()> {
    let mut o = opts();
    o.kv.env = env;
    o.kv.sync = true;
    o.flush_points = 3;
    o.compact_min_chunks = 2;
    let db = Db::open(dir, o.clone())?;
    for ts in 0..4 {
        db.write_points(&[cpu("a", ts, ts as f64)])?;
        acked.push(ts);
    }
    db.flush()?;
    db.compact()?;
    db.write_points(&[cpu("a", 9, 9.0)])?;
    acked.push(9);
    drop(db);
    let db = Db::open(dir, o)?;
    let want = if q.latest { 1 } else { acked.len() };
    assert_eq!(db.query(q)?.len(), want, "the query after the reopen");
    Ok(())
}

/// The n-th I/O fails, then the power goes out: every acknowledged point
/// must be readable after recovery, and nothing else.
#[test]
fn fault_injection_then_power_loss_keeps_acknowledged_points() {
    let all = Query::new("cpu", "usage");
    for q in [all.clone(), all.clone().latest()] {
        for n in 0.. {
            let dir = Scratch::new(&format!("faults-{n}"));
            let fault = FaultEnv::new(Arc::new(OsEnv));
            fault.fail_after(n);
            let mut acked = Vec::new();
            let done = write_then_reopen(Arc::new(fault.clone()), dir.path(), &mut acked, &q).is_ok();
            fault.heal();
            fault.crash().expect("simulate the power loss");
            let db = Db::open(dir.path(), opts()).expect("recover after the power loss");
            let got: Vec<i64> = db
                .query(&all)
                .expect("query the recovered database")
                .iter()
                .map(|r| r.ts)
                .collect();
            assert_eq!(got, acked, "fault at op {n}");
            if done {
                break;
            }
        }
    }
}

#[test]
fn a_database_that_failed_a_write_refuses_further_work() {
    let dir = Scratch::new("poison");
    let fault = FaultEnv::new(Arc::new(OsEnv));
    let mut o = opts();
    o.kv.env = Arc::new(fault.clone());
    let db = Db::open(dir.path(), o).expect("open");
    fault.fail_after(0);
    assert!(db.write_points(&[cpu("a", 1, 1.0)]).is_err());
    fault.heal();
    assert!(db.write_points(&[cpu("a", 2, 1.0)]).is_err(), "the failure is sticky");
    assert!(db.flush().is_err());
    assert!(db.query(&Query::new("cpu", "usage")).is_err());
    assert!(db.compact().is_err());
    let mut flows = FlowTable::new();
    let key = FlowKey {
        src: "10.0.0.1".parse().expect("an address"),
        dst: "10.0.0.2".parse().expect("an address"),
        src_port: 1,
        dst_port: 2,
        proto: 6,
    };
    flows.record(key, 5, 60);
    assert!(db.ingest_flows(&flows).is_err());
    assert!(top_flows(&db, 0, 10, 1).is_err());
    assert!(db.close().is_err());
}
