//! SWIM membership & failure detection (Das, Gupta, Motivala 2002; the
//! Serf/memberlist flavour used by dkron). Deterministic and transport-agnostic:
//! drive with `tick()`, feed received gossip to `handle()`, ship the returned
//! `(destination, Gossip)` pairs.
//!
//! - Every tick at most one member is probed (round-robin) with a `Ping`.
//! - No `Ack` within `SUSPECT_TICKS`: `PingReq` to up to `PING_REQ_FANOUT`
//!   other members, which ping the target and relay its ack (`IndirectAck`).
//! - Still nothing after another `SUSPECT_TICKS`: the target becomes
//!   `Suspect` (same incarnation) and is told so.
//! - A suspect not refuted within `DEAD_TICKS` becomes `Dead`.
//! - A member that hears it is suspected (or declared dead) refutes by
//!   bumping its own incarnation; only a member bumps its own incarnation.
//!
//! Membership state is piggybacked on every message and merged with the
//! usual precedence: higher incarnation wins, then `Dead > Suspect > Alive`.

use crate::NodeId;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Status {
    Alive = 0,
    Suspect = 1,
    Dead = 2,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Member {
    pub id: NodeId,
    pub incarnation: u64,
    pub status: Status,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Gossip {
    Ping {
        from: NodeId,
        members: Vec<Member>,
    },
    Ack {
        from: NodeId,
        members: Vec<Member>,
    },
    PingReq {
        from: NodeId,
        target: NodeId,
        members: Vec<Member>,
    },
    IndirectAck {
        from: NodeId,
        target: NodeId,
    },
    Members {
        from: NodeId,
        members: Vec<Member>,
    },
}

pub const SUSPECT_TICKS: u64 = 5;
pub const DEAD_TICKS: u64 = 10;
pub const PING_REQ_FANOUT: usize = 3;
pub const GOSSIP_FANOUT: usize = 3;

#[derive(Clone, Debug)]
struct Probe {
    deadline: u64,
    indirect: bool,
}

struct Peer {
    member: Member,
    // Timers belong to the member they describe, never to an absent map key.
    probe: Option<Probe>,
    suspect_since: Option<u64>,
}

#[derive(Clone, Debug)]
struct Relay {
    target: NodeId,
    requester: NodeId,
    deadline: u64,
}

pub struct Swim {
    me: Member,
    members: BTreeMap<NodeId, Peer>,
    tick_count: u64,
    relays: Vec<Relay>,
    cursor: usize,
}

impl Swim {
    /// Node `id` knowing the initial members `all` (itself always included).
    pub fn new(id: NodeId, all: &[NodeId]) -> Self {
        let members = all
            .iter()
            .filter(|&&m| m != id)
            .map(|&m| {
                (
                    m,
                    Peer {
                        member: Member {
                            id: m,
                            incarnation: 0,
                            status: Status::Alive,
                        },
                        probe: None,
                        suspect_since: None,
                    },
                )
            })
            .collect();
        Swim {
            me: Member {
                id,
                incarnation: 0,
                status: Status::Alive,
            },
            members,
            tick_count: 0,
            relays: Vec::new(),
            cursor: 0,
        }
    }

    pub fn id(&self) -> NodeId {
        self.me.id
    }

    pub fn tick_count(&self) -> u64 {
        self.tick_count
    }

    /// This node's own incarnation number.
    pub fn incarnation(&self) -> u64 {
        self.me.incarnation
    }

    pub fn members(&self) -> Vec<Member> {
        self.members
            .range(..self.me.id)
            .map(|(_, p)| &p.member)
            .chain(std::iter::once(&self.me))
            .chain(self.members.range(self.me.id..).map(|(_, p)| &p.member))
            .cloned()
            .collect()
    }

    pub fn get(&self, id: NodeId) -> Option<&Member> {
        if id == self.me.id {
            Some(&self.me)
        } else {
            self.members.get(&id).map(|p| &p.member)
        }
    }

    pub fn alive_count(&self) -> usize {
        1 + self
            .members
            .values()
            .filter(|p| p.member.status == Status::Alive)
            .count()
    }

    pub fn alive_quorum(&self) -> usize {
        crate::quorum(self.alive_count())
    }

    /// Merges gossiped member states (see module docs for precedence).
    pub fn merge(&mut self, incoming: &[Member]) {
        for m in incoming {
            if m.id == self.me.id {
                self.refute(m);
                continue;
            }
            let peer = self.members.entry(m.id).or_insert_with(|| Peer {
                member: m.clone(),
                probe: None,
                suspect_since: (m.status == Status::Suspect).then_some(self.tick_count),
            });
            if (m.incarnation, m.status) > (peer.member.incarnation, peer.member.status) {
                peer.member = m.clone();
                match m.status {
                    Status::Suspect => {
                        peer.suspect_since.get_or_insert(self.tick_count);
                    }
                    Status::Alive | Status::Dead => peer.suspect_since = None,
                }
            }
        }
    }

    fn refute(&mut self, claim: &Member) {
        let me = &mut self.me;
        if (claim.status != Status::Alive) & (claim.incarnation >= me.incarnation) {
            me.incarnation = claim.incarnation + 1;
        }
    }

    fn snapshot(&self) -> Vec<Member> {
        self.members()
    }

    /// Members worth probing / gossiping to: everyone but us and the dead.
    fn live_peers(&self) -> Vec<NodeId> {
        self.members
            .values()
            .filter(|p| p.member.status != Status::Dead)
            .map(|p| p.member.id)
            .collect()
    }

    pub fn tick(&mut self) -> Vec<(NodeId, Gossip)> {
        self.tick_count += 1;
        let now = self.tick_count;
        let mut out = Vec::new();
        let peers = self.live_peers();

        let mut indirect = None;
        for peer in self.members.values_mut() {
            match peer.probe.take() {
                Some(p) if now < p.deadline => peer.probe = Some(p),
                Some(p) if !p.indirect => {
                    indirect = Some(peer.member.id);
                    peer.probe = Some(Probe {
                        deadline: now + SUSPECT_TICKS,
                        indirect: true,
                    });
                }
                Some(_) => {
                    peer.member.status = peer.member.status.max(Status::Suspect);
                    peer.suspect_since.get_or_insert(now);
                    out.push((
                        peer.member.id,
                        Gossip::Members {
                            from: self.me.id,
                            members: vec![peer.member.clone()],
                        },
                    ));
                }
                None => {}
            }
        }
        if let Some(target) = indirect {
            for ask in peers.iter().filter(|&&a| a != target).take(PING_REQ_FANOUT) {
                out.push((
                    *ask,
                    Gossip::PingReq {
                        from: self.me.id,
                        target,
                        members: self.snapshot(),
                    },
                ));
            }
        }

        // Select from the live peers before expiring suspicions, as for gossip.
        let mut ping = None;
        if self.members.values().all(|p| p.probe.is_none()) {
            let mut candidates: Vec<&mut Peer> = self
                .members
                .values_mut()
                .filter(|p| p.member.status != Status::Dead)
                .collect();
            if !candidates.is_empty() {
                let at = self.cursor % candidates.len();
                let peer = &mut candidates[at];
                self.cursor = self.cursor.wrapping_add(1);
                peer.probe = Some(Probe {
                    deadline: now + SUSPECT_TICKS,
                    indirect: false,
                });
                ping = Some(peer.member.id);
            }
        }
        for peer in self.members.values_mut() {
            if peer.suspect_since.is_some_and(|since| now >= since + DEAD_TICKS) {
                peer.suspect_since = None;
                peer.member.status = Status::Dead;
            }
        }
        self.relays.retain(|r| r.deadline > now);

        if let Some(target) = ping {
            out.push((
                target,
                Gossip::Ping {
                    from: self.me.id,
                    members: self.snapshot(),
                },
            ));
        }
        for i in 0..GOSSIP_FANOUT.min(peers.len()) {
            out.push((
                peers[(self.cursor + i) % peers.len()],
                Gossip::Members {
                    from: self.me.id,
                    members: self.snapshot(),
                },
            ));
        }
        out
    }

    pub fn handle(&mut self, msg: Gossip) -> Vec<(NodeId, Gossip)> {
        match msg {
            Gossip::Ping { from, members } => {
                self.merge(&members);
                vec![(
                    from,
                    Gossip::Ack {
                        from: self.me.id,
                        members: self.snapshot(),
                    },
                )]
            }
            Gossip::Ack { from, members } => {
                self.merge(&members);
                if let Some(peer) = self.members.get_mut(&from) {
                    peer.probe = None;
                }
                let (done, keep): (Vec<Relay>, Vec<Relay>) = self.relays.drain(..).partition(|r| r.target == from);
                self.relays = keep;
                done.into_iter()
                    .map(|r| {
                        (
                            r.requester,
                            Gossip::IndirectAck {
                                from: self.me.id,
                                target: from,
                            },
                        )
                    })
                    .collect()
            }
            Gossip::PingReq { from, target, members } => {
                self.merge(&members);
                self.relays.push(Relay {
                    target,
                    requester: from,
                    deadline: self.tick_count + SUSPECT_TICKS,
                });
                vec![(
                    target,
                    Gossip::Ping {
                        from: self.me.id,
                        members: self.snapshot(),
                    },
                )]
            }
            Gossip::IndirectAck { target, .. } => {
                if let Some(peer) = self.members.get_mut(&target) {
                    peer.probe = None;
                }
                Vec::new()
            }
            Gossip::Members { members, .. } => {
                self.merge(&members);
                Vec::new()
            }
        }
    }
}
