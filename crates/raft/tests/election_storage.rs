//! A storage failure while a node campaigns: the tick that starts the election
//! reports it instead of going on as if the vote had been made durable.

use flashkv::env::{Env, FaultEnv};
use flashkv::memenv::MemEnv;
use lumen_raft::{Config, Error, FileStorage, Node, NodeState};
use std::path::Path;
use std::sync::Arc;

#[test]
fn a_failed_write_while_campaigning_fails_the_tick_that_starts_the_election() {
    let mut failed_ticks = 0;
    for failed_operation in 0..64 {
        let fault = FaultEnv::new(Arc::new(MemEnv::new()));
        let env: Arc<dyn Env> = Arc::new(fault.clone());
        let storage = FileStorage::open_with_env(env, Path::new("node")).expect("a fresh store opens");
        let config = Config {
            pre_vote: false,
            ..Config::cluster(1, vec![1, 2, 3])
        };
        let node = Node::new(config, storage).expect("a node starts on a fresh store");

        fault.fail_after(failed_operation);
        let mut outcome = Ok(());
        for _ in 0..1000 {
            match node.tick() {
                Ok(_) if node.role() == NodeState::Candidate => break,
                Ok(_) => {}
                Err(error) => {
                    outcome = Err(error);
                    break;
                }
            }
        }
        if let Err(error) = outcome {
            assert!(
                matches!(error, Error::Storage(_)),
                "a failed write must surface as a storage error, got {error}"
            );
            failed_ticks += 1;
        }
    }
    assert!(
        failed_ticks > 0,
        "some failed write must fail the tick that starts the election"
    );
}
