use lumen_raft::swim::{Gossip, Member, Status, Swim, SUSPECT_TICKS};
use lumen_raft::NodeId;
use std::collections::VecDeque;

fn member(id: NodeId, incarnation: u64, status: Status) -> Member {
    Member {
        id,
        incarnation,
        status,
    }
}

/// Nodes 1..=n; `cut(from, to)` drops a message.
fn cluster(n: u64) -> Vec<Swim> {
    let all: Vec<NodeId> = (1..=n).collect();
    all.iter().map(|&id| Swim::new(id, &all)).collect()
}

fn run(nodes: &mut [Swim], ticks: usize, cut: &dyn Fn(NodeId, NodeId) -> bool) {
    for _ in 0..ticks {
        let mut q = VecDeque::new();
        for n in nodes.iter_mut() {
            let from = n.id();
            q.extend(n.tick().into_iter().map(|(to, g)| (from, to, g)));
        }
        while let Some((from, to, g)) = q.pop_front() {
            if cut(from, to) {
                continue;
            }
            let replies = nodes[(to - 1) as usize].handle(g);
            q.extend(replies.into_iter().map(|(t, g)| (to, t, g)));
        }
    }
}

fn status(nodes: &[Swim], at: NodeId, of: NodeId) -> Status {
    nodes[(at - 1) as usize].get(of).unwrap().status
}

#[test]
fn basics_and_lonely_node() {
    let mut s = Swim::new(1, &[2, 3]);
    assert_eq!(
        (s.id(), s.alive_count(), s.alive_quorum(), s.incarnation()),
        (1, 3, 2, 0)
    );
    assert_eq!(s.get(2).unwrap().status, Status::Alive);
    assert_eq!(s.members().len(), 3);
    let mut lonely = Swim::new(1, &[]);
    assert!(lonely.tick().is_empty());
    assert_eq!(lonely.tick_count(), 1);
    assert!(s.tick().iter().any(|(to, g)| (*to == 2)
        & (*g
            == Gossip::Ping {
                from: 1,
                members: s.members()
            })));
}

#[test]
fn healthy_cluster_stays_alive() {
    let mut nodes = cluster(4);
    run(&mut nodes, 60, &|_, _| false);
    for n in &nodes {
        assert_eq!(n.alive_count(), 4);
    }
}

#[test]
fn crashed_member_is_suspected_then_declared_dead() {
    let mut nodes = cluster(4);
    let down = |a: NodeId, b: NodeId| (a == 4) | (b == 4);
    run(&mut nodes, 14, &down);
    assert!((1..=3).any(|at| status(&nodes, at, 4) == Status::Suspect));
    run(&mut nodes, 60, &down);
    for at in 1..=3 {
        assert_eq!(status(&nodes, at, 4), Status::Dead);
        assert_eq!(nodes[(at - 1) as usize].alive_count(), 3);
    }
}

#[test]
fn indirect_probe_masks_a_broken_link() {
    let mut nodes = cluster(3);
    let cut = |a: NodeId, b: NodeId| ((a, b) == (1, 2)) | ((a, b) == (2, 1));
    run(&mut nodes, 80, &cut);
    for at in 1..=3 {
        assert_eq!(nodes[(at - 1) as usize].alive_count(), 3);
    }
}

#[test]
fn suspected_member_refutes_when_back() {
    let mut nodes = cluster(3);
    let down = |a: NodeId, b: NodeId| (a == 3) | (b == 3);
    run(&mut nodes, 12, &down);
    assert!((1..=2).any(|at| status(&nodes, at, 3) == Status::Suspect));
    run(&mut nodes, 10, &|_, _| false);
    assert!(nodes[2].incarnation() > 0);
    for at in 1..=3 {
        assert_eq!(status(&nodes, at, 3), Status::Alive);
    }
}

#[test]
fn merge_precedence_and_refutation() {
    let mut a = Swim::new(1, &[1, 2]);
    a.merge(&[member(2, 5, Status::Dead)]);
    assert_eq!(a.get(2).unwrap().status, Status::Dead);
    a.merge(&[member(2, 4, Status::Alive)]);
    assert_eq!(a.get(2).unwrap().status, Status::Dead, "older incarnation ignored");
    a.merge(&[member(2, 6, Status::Suspect)]);
    assert_eq!(a.get(2).unwrap().status, Status::Suspect);
    a.merge(&[member(2, 7, Status::Alive)]);
    assert_eq!(a.get(2).unwrap().status, Status::Alive);
    a.merge(&[member(9, 0, Status::Alive)]);
    assert_eq!(a.get(9).unwrap().id, 9);
    // Claims about ourselves: alive or stale ones are ignored.
    a.merge(&[member(1, 0, Status::Alive)]);
    assert_eq!(a.incarnation(), 0);
    a.merge(&[member(1, 3, Status::Suspect)]);
    assert_eq!(a.incarnation(), 4);
    a.merge(&[member(1, 2, Status::Dead)]);
    assert_eq!(a.incarnation(), 4);
    assert_eq!(a.get(1).unwrap().status, Status::Alive);
}

#[test]
fn relays_answer_requesters_and_expire() {
    let mut relay = Swim::new(2, &[1, 2, 3]);
    let out = relay.handle(Gossip::PingReq {
        from: 1,
        target: 3,
        members: vec![],
    });
    assert_eq!(out[0].0, 3);
    let acks = relay.handle(Gossip::Ack {
        from: 3,
        members: vec![],
    });
    assert_eq!(acks, vec![(1, Gossip::IndirectAck { from: 2, target: 3 })]);
    relay.handle(Gossip::PingReq {
        from: 1,
        target: 3,
        members: vec![],
    });
    for _ in 0..SUSPECT_TICKS {
        relay.tick();
    }
    let late = relay.handle(Gossip::Ack {
        from: 3,
        members: vec![],
    });
    assert!(late.is_empty(), "expired relay");
    assert!(relay.handle(Gossip::IndirectAck { from: 1, target: 3 }).is_empty());
}

#[test]
fn acknowledgements_for_unknown_members_do_not_add_members() {
    let mut membership = Swim::new(1, &[1, 2]);
    assert!(membership
        .handle(Gossip::Ack {
            from: 9,
            members: vec![]
        })
        .is_empty());
    assert!(membership.handle(Gossip::IndirectAck { from: 2, target: 9 }).is_empty());
    assert_eq!(
        membership.get(9),
        None,
        "an acknowledgement is not a membership announcement"
    );
    assert_eq!(
        membership.alive_count(),
        2,
        "unknown acknowledgements leave membership unchanged"
    );
}
