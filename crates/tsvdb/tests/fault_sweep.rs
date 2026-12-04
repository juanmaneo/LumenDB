//! Every I/O operation of a busy session is failed in turn. A failed operation
//! returns a typed error, and a power loss right after leaves a database that
//! opens again and answers queries.

#[path = "support/busy.rs"]
mod busy;
#[path = "support/scratch.rs"]
mod scratch;

use busy::{copy_into, exercise, template};
use flashkv::env::{Env, FaultEnv, OsEnv};
use lumen_tsvdb::{Db, DbOptions, Query};
use scratch::{opts, Scratch};
use std::sync::Arc;

fn faulty_opts(env: Arc<dyn Env>) -> DbOptions {
    let mut o = opts();
    o.kv.env = env;
    o.kv.sync = true;
    o
}

#[test]
fn every_failed_operation_leaves_a_database_that_recovers() {
    let template_dir = Scratch::new("fault-template");
    template(template_dir.path(), opts());

    let healthy = Scratch::new("fault-healthy");
    copy_into(template_dir.path(), healthy.path());
    let counter = FaultEnv::new(Arc::new(OsEnv));
    let db = Db::open(healthy.path(), faulty_opts(Arc::new(counter.clone()))).expect("open the copy");
    for outcome in exercise(&db) {
        outcome.expect("a session without faults succeeds");
    }
    db.close().expect("close a healthy session");
    let total = counter.ops();

    let mut failed = 0usize;
    for n in 0..total {
        let work = Scratch::new(&format!("fault-{n}"));
        copy_into(template_dir.path(), work.path());
        let fault = FaultEnv::new(Arc::new(OsEnv));
        fault.fail_after(n);
        let session = Db::open(work.path(), faulty_opts(Arc::new(fault.clone())));
        if let Ok(db) = &session {
            failed += exercise(db).iter().filter(|outcome| outcome.is_err()).count();
        }
        // Every later operation still fails, so dropping the session writes nothing more.
        drop(session);
        fault.heal();
        fault.crash().expect("simulate the power loss");
        let db = Db::open(work.path(), opts()).expect("recover after the power loss");
        db.query(&Query::new("cpu", "usage"))
            .expect("query the recovered database");
    }
    assert!(failed > 0, "the injected faults must surface as errors");
}
