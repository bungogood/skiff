use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::time::Duration;

use bytes::Bytes;
use skiff_core::{Entry, LogRevision, NodeId, Role, Write};
use skiff_storage::MemoryStorage;

use super::super::persistence::Completion;
use super::{Harness, NODE_IDS, Persistence, RuntimeError, SimulationDisk};

const SEEDS: u64 = 32;
const STEPS: u64 = 400;
const GROUP: &str = "239.0.0.1:19100";

// SplitMix64 keeps the schedule independent of OS entropy and dependency versions.
struct Schedule(u64);

impl Schedule {
    fn choose(&mut self, count: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((value ^ (value >> 31)) % count as u64)
            .try_into()
            .expect("choice fits in usize")
    }
}

enum Cut {
    Into(SocketAddr),
    OutOf(SocketAddr),
}

/// One queued append range and a possible ordered hard-state barrier.
/// Only a disk tick can publish either; a crash discards queued writes.
#[derive(Default)]
struct DelayedDisk {
    stable: MemoryStorage,
    append: Option<(LogRevision, Vec<Entry>)>,
    barrier: Option<Write>,
}

impl SimulationDisk for DelayedDisk {
    fn stable(&self) -> &MemoryStorage {
        &self.stable
    }

    fn restart(self) -> Self {
        Self {
            stable: self.stable.restart(),
            ..Self::default()
        }
    }
}

impl Persistence for DelayedDisk {
    fn append(
        &mut self,
        revision: LogRevision,
        entries: &[Entry],
    ) -> Result<Option<Completion>, RuntimeError> {
        assert!(self.ready());
        self.append = Some((revision, entries.to_vec()));
        Ok(None)
    }

    fn submit(&mut self, write: Write) -> Result<Option<Completion>, RuntimeError> {
        assert!(self.control_ready());
        assert!(self.ready() || matches!(write, Write::HardState(_)));
        self.barrier = Some(write);
        Ok(None)
    }

    fn ready(&self) -> bool {
        self.append.is_none() && self.control_ready()
    }

    fn control_ready(&self) -> bool {
        self.barrier.is_none()
    }

    fn poll(&mut self, timeout: Duration) -> Result<Option<Completion>, RuntimeError> {
        assert!(timeout.is_zero());
        if let Some((revision, entries)) = self.append.take() {
            self.stable.append(revision, &entries)
        } else if let Some(write) = self.barrier.take() {
            self.stable.submit(write)
        } else {
            Ok(None)
        }
    }
}

#[test]
fn follower_quorum_cannot_commit_until_the_leader_syncs() {
    let mut harness = Harness::<DelayedDisk>::with_disk(&NODE_IDS, None);
    harness.campaign(1).unwrap();
    settle(&mut harness, &NODE_IDS);
    harness.propose(1, b"before faults").unwrap();
    settle(&mut harness, &NODE_IDS);

    harness
        .propose(1, b"leader still waiting for sync")
        .unwrap();
    harness.drain().unwrap();
    for follower in [2, 3] {
        assert!(disk_tick(&mut harness, follower));
    }
    harness.drain().unwrap();
    let leader = &harness.nodes[&1].node;
    assert_eq!(leader.peer_match_index(2), Some(2));
    assert_eq!(leader.peer_match_index(3), Some(2));
    assert_eq!(leader.durable_index(), 1);
    assert_eq!(leader.commit_index(), 1);
    harness.restart(1);
    assert_eq!(harness.nodes[&1].node.last_log_index(), 1);
    heal_and_check(&mut harness, &NODE_IDS, b"after healing");
}

#[test]
fn multicast_repairs_past_an_old_leader_suffix() {
    let (mut harness, _) = exercise_faults::<MemoryStorage>(1180, Some(GROUP.parse().unwrap()));
    heal_and_check(&mut harness, &NODE_IDS, b"after healing");
}

#[test]
fn seeded_faults_heal_and_preserve_the_applied_log() {
    let seeds = std::env::var("SKIFF_SIM_SEED").map_or_else(
        |_| {
            let count = std::env::var("SKIFF_SIM_CASES").map_or(SEEDS, |count| {
                count.parse().expect("SKIFF_SIM_CASES must be a u64")
            });
            assert!(count > 0, "SKIFF_SIM_CASES must be positive");
            0..=count - 1
        },
        |seed| {
            let seed = seed.parse().expect("SKIFF_SIM_SEED must be a u64");
            seed..=seed
        },
    );
    let group = GROUP.parse().unwrap();
    for seed in seeds {
        for multicast in [None, Some(group)] {
            replay(
                seed,
                multicast,
                "inline",
                exercise_recovery::<MemoryStorage>,
            );
            replay(seed, multicast, "delayed", exercise_recovery::<DelayedDisk>);
        }
    }
}

fn replay(seed: u64, multicast: Option<SocketAddr>, disk: &str, run: fn(u64, Option<SocketAddr>)) {
    if let Err(failure) = catch_unwind(AssertUnwindSafe(|| run(seed, multicast))) {
        eprintln!(
            "multicast={}, disk={disk}: replay with SKIFF_SIM_SEED={seed} cargo test -p skiff-node seeded_faults_heal",
            multicast.is_some()
        );
        resume_unwind(failure);
    }
}

fn exercise_recovery<S: SimulationDisk>(seed: u64, multicast: Option<SocketAddr>) {
    let (mut harness, mut schedule) = exercise_faults::<S>(seed, multicast);
    let isolated = NODE_IDS[schedule.choose(NODE_IDS.len())];
    let quorum: Vec<_> = NODE_IDS
        .into_iter()
        .filter(|&voter| voter != isolated)
        .collect();
    heal_and_check(&mut harness, &quorum, b"while minority is isolated");
    heal_and_check(&mut harness, &NODE_IDS, b"after healing");
}

fn exercise_faults<S: SimulationDisk>(
    seed: u64,
    multicast: Option<SocketAddr>,
) -> (Harness<S>, Schedule) {
    let mut schedule = Schedule(seed);
    let mut harness = Harness::<S>::with_disk(&NODE_IDS, multicast);
    harness.campaign(1).unwrap();
    settle(&mut harness, &NODE_IDS);
    assert_eq!(harness.nodes[&1].node.role(), Role::Leader);
    harness.propose(1, b"before faults").unwrap();
    settle(&mut harness, &NODE_IDS);

    let mut cut = None;
    for step in 0..STEPS {
        let node = NODE_IDS[schedule.choose(NODE_IDS.len())];
        match schedule.choose(24) {
            0..=13 => deliver_frame(&mut harness, &mut schedule, cut.as_ref(), false),
            14 => {
                let pending = harness.network.pending();
                if !pending.is_empty() {
                    harness
                        .network
                        .drop_datagram(pending[schedule.choose(pending.len())].id)
                        .unwrap();
                }
            }
            15 => deliver_frame(&mut harness, &mut schedule, cut.as_ref(), true),
            16 => harness.restart(node),
            17 => {
                let address = harness.addresses[&node];
                cut = match schedule.choose(3) {
                    0 => None,
                    1 => Some(Cut::Into(address)),
                    _ => Some(Cut::OutOf(address)),
                };
            }
            18 => harness.campaign(node).unwrap(),
            19 => {
                for node in NODE_IDS {
                    harness.heartbeat(node).unwrap();
                }
            }
            _ => {
                if let Some(runtime) = harness.nodes.get_mut(&node)
                    && runtime.node.role() == Role::Leader
                {
                    let command = Bytes::copy_from_slice(&step.to_be_bytes());
                    runtime.submit_proposal(command).unwrap();
                }
            }
        }
        if step % 4 == 0 {
            disk_tick(&mut harness, node);
        }
        harness.assert_invariants();
    }
    (harness, schedule)
}

fn deliver_frame<S: SimulationDisk>(
    harness: &mut Harness<S>,
    schedule: &mut Schedule,
    cut: Option<&Cut>,
    duplicate: bool,
) {
    let pending = harness.network.pending();
    if pending.is_empty() {
        return;
    }
    let frame = &pending[schedule.choose(pending.len())];
    if matches!(cut, Some(Cut::OutOf(address)) if *address == frame.source) {
        harness.network.drop_datagram(frame.id).unwrap();
        return;
    }
    if duplicate {
        harness.network.duplicate(frame.id).unwrap();
    }
    let excluded = match cut {
        Some(Cut::Into(address)) => std::slice::from_ref(address),
        _ => &[],
    };
    harness.network.deliver_except(frame.id, excluded).unwrap();
    for node in NODE_IDS {
        harness.poll(node).unwrap();
    }
}

fn disk_tick<S: SimulationDisk>(harness: &mut Harness<S>, voter: NodeId) -> bool {
    let completed = harness
        .nodes
        .get_mut(&voter)
        .unwrap()
        .poll_storage(Duration::ZERO)
        .unwrap();
    harness.assert_invariants();
    completed
}

fn settle<S: SimulationDisk>(harness: &mut Harness<S>, voters: &[NodeId]) {
    for _ in 0..100 {
        harness.drain_to(voters).unwrap();
        let mut completed = false;
        for &voter in voters {
            harness.poll(voter).unwrap();
            completed |= disk_tick(harness, voter);
        }
        if !completed && harness.network.pending().is_empty() {
            return;
        }
    }
    panic!("network and disks did not settle");
}

fn heal_and_check<S: SimulationDisk>(
    harness: &mut Harness<S>,
    voters: &[NodeId],
    command: &'static [u8],
) {
    let leader = heal_election(harness, voters);
    harness.propose(leader, command).unwrap();
    for _ in 0..100 {
        harness.heartbeat(leader).unwrap();
        settle(harness, voters);
        let winner = &harness.nodes[&leader].node;
        if voters.iter().all(|voter| {
            let runtime = &harness.nodes[voter];
            runtime.node.log() == winner.log()
                && runtime.node.applied_index() == winner.last_log_index()
        }) {
            let applied = &harness.nodes[&leader].application.applied_entries;
            assert_eq!(applied, &harness.committed_log);
            assert_eq!(applied.first().unwrap().command.as_ref(), b"before faults");
            assert_eq!(applied.last().unwrap().command.as_ref(), command);
            return;
        }
    }
    for (voter, runtime) in &harness.nodes {
        eprintln!("voter {voter}: {:#?}", runtime.node);
    }
    panic!("healed voters {voters:?} could not apply the same log");
}

fn heal_election<S: SimulationDisk>(harness: &mut Harness<S>, voters: &[NodeId]) -> NodeId {
    for _ in 0..10 {
        for &node in voters {
            harness.heartbeat(node).unwrap();
        }
        settle(harness, voters);
        let highest_term = voters
            .iter()
            .map(|voter| harness.nodes[voter].node.hard_state().current_term)
            .max()
            .unwrap();
        if let Some(&leader) = voters.iter().find(|&voter| {
            let runtime = &harness.nodes[voter];
            runtime.node.role() == Role::Leader
                && runtime.node.hard_state().current_term == highest_term
        }) {
            return leader;
        }
        // Once faults stop, let the most up-to-date candidate time out first.
        let &candidate = voters
            .iter()
            .max_by_key(|&voter| {
                harness.nodes[voter]
                    .node
                    .log()
                    .last()
                    .map(|entry| (entry.term, entry.index))
            })
            .unwrap();
        harness.campaign(candidate).unwrap();
    }
    panic!("healed voters did not elect a leader");
}
