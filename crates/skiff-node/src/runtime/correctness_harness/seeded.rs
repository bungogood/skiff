use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use bytes::Bytes;
use skiff_core::{NodeId, Role};

use super::{Harness, NODE_IDS};

const SEEDS: u64 = 32;
const STEPS: u64 = 400;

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
    let group = "239.0.0.1:19100".parse().unwrap();
    for seed in seeds {
        for multicast in [None, Some(group)] {
            if let Err(failure) =
                catch_unwind(AssertUnwindSafe(|| exercise_faults(seed, multicast)))
            {
                eprintln!(
                    "multicast={}: replay with SKIFF_SIM_SEED={seed} cargo test -p skiff-node seeded_faults_heal",
                    multicast.is_some()
                );
                resume_unwind(failure);
            }
        }
    }
}

fn exercise_faults(seed: u64, multicast: Option<SocketAddr>) {
    let mut schedule = Schedule(seed);
    let mut harness = Harness::with_voters(&NODE_IDS, multicast);
    harness.elect_one().unwrap();
    harness.propose(1, b"before faults").unwrap();
    harness.drain().unwrap();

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
        harness.assert_invariants();
    }
    heal_and_check(&mut harness);
}

fn deliver_frame(
    harness: &mut Harness,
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

fn heal_and_check(harness: &mut Harness) {
    let leader = heal_election(harness);
    harness.propose(leader, b"after healing").unwrap();
    for _ in 0..100 {
        harness.heartbeat(leader).unwrap();
        harness.drain().unwrap();
        let winner = &harness.nodes[&leader].node;
        if harness.nodes.values().all(|runtime| {
            runtime.node.log() == winner.log()
                && runtime.node.applied_index() == winner.last_log_index()
        }) {
            let applied = &harness.nodes[&leader].application.applied_entries;
            assert_eq!(applied, &harness.committed_log);
            assert_eq!(applied.first().unwrap().command.as_ref(), b"before faults");
            assert_eq!(applied.last().unwrap().command.as_ref(), b"after healing");
            return;
        }
    }
    panic!("healed voters could not apply the same log");
}

fn heal_election(harness: &mut Harness) -> NodeId {
    for _ in 0..10 {
        for node in NODE_IDS {
            harness.heartbeat(node).unwrap();
        }
        harness.drain().unwrap();
        let highest_term = harness
            .nodes
            .values()
            .map(|runtime| runtime.node.hard_state().current_term)
            .max()
            .unwrap();
        if let Some((&leader, _)) = harness.nodes.iter().find(|(_, runtime)| {
            runtime.node.role() == Role::Leader
                && runtime.node.hard_state().current_term == highest_term
        }) {
            return leader;
        }
        // Once faults stop, let the most up-to-date candidate time out first.
        let (&candidate, _) = harness
            .nodes
            .iter()
            .max_by_key(|(_, runtime)| {
                runtime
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
