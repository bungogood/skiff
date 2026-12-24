use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::ops::Range;
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::{Duration, Instant};

use bytes::Bytes;
use skiff_core::{Entry, Event, HardState, LogIndex, Message, Node, NodeId, Role, Term};
use skiff_storage::{MemoryStorage, Storage};
use skiff_transport::protocol;
use skiff_transport::{
    Datagram, DatagramTransport, Frame, PendingDatagram, SimulatedNetwork, SimulatedTransport,
};

use super::persistence::Persistence;
use super::{
    Application, Runtime, RuntimeConfig, RuntimeError, TransportProfile, Writer, WriterLimits,
};
use crate::telemetry::Telemetry;

const NODE_IDS: [NodeId; 3] = [1, 2, 3];

#[derive(Clone, Debug)]
struct PendingFrame {
    id: u64,
    from: NodeId,
    to: NodeId,
    message: Message,
}

struct Harness {
    network: SimulatedNetwork,
    addresses: BTreeMap<NodeId, SocketAddr>,
    nodes: BTreeMap<NodeId, Runtime<SimulatedTransport, MemoryStorage>>,
    leaders_by_term: BTreeMap<Term, NodeId>,
    committed_log: Vec<Entry>,
}

impl Harness {
    fn new() -> Self {
        Self::with_profile(TransportProfile::UdpUnicast, None)
    }

    fn with_profile(profile: TransportProfile, repair: Option<SocketAddr>) -> Self {
        Self::with_voters(&NODE_IDS, profile, repair, None)
    }

    fn with_voters(
        voters: &[NodeId],
        profile: TransportProfile,
        repair: Option<SocketAddr>,
        selective: Option<bool>,
    ) -> Self {
        let network = SimulatedNetwork::default();
        let addresses: BTreeMap<NodeId, SocketAddr> = voters
            .iter()
            .copied()
            .zip((19101..).map(|port| SocketAddr::from(([127, 0, 0, 1], port))))
            .collect();
        let nodes = voters
            .iter()
            .copied()
            .map(|id| {
                let storage = MemoryStorage::default();
                let node = Node::recover(
                    id,
                    voters.iter().copied().filter(|peer| *peer != id),
                    storage.recovered_state().unwrap(),
                )
                .unwrap();
                let node = if let Some(directed) = selective {
                    node.with_multicast_selective_repair(directed)
                } else {
                    node
                };
                let mut transport = network.bind(addresses[&id]).unwrap();
                if let TransportProfile::UdpMulticast { group } = profile {
                    transport.join_multicast(group).unwrap();
                }
                if let Some(group) = repair {
                    transport.join_multicast(group).unwrap();
                }
                let runtime = Runtime::new(
                    node,
                    transport,
                    storage,
                    peer_map(id, &addresses),
                    RuntimeConfig {
                        transport_profile: profile,
                        ..runtime_config()
                    },
                    Telemetry::default(),
                )
                .unwrap();
                let runtime = if let Some(group) = repair {
                    runtime.with_repair_group(group, BTreeMap::new())
                } else {
                    runtime
                };
                (id, runtime)
            })
            .collect();
        Self {
            network,
            addresses,
            nodes,
            leaders_by_term: BTreeMap::new(),
            committed_log: Vec::new(),
        }
    }

    fn campaign(&mut self, id: NodeId) -> Result<(), RuntimeError> {
        self.nodes.get_mut(&id).unwrap().deliver(Event::Campaign)
    }

    fn heartbeat(&mut self, id: NodeId) -> Result<(), RuntimeError> {
        self.nodes
            .get_mut(&id)
            .unwrap()
            .deliver(Event::HeartbeatTimeout)
    }

    fn propose(&mut self, id: NodeId, command: &'static [u8]) -> Result<(), RuntimeError> {
        let retry = self
            .nodes
            .get_mut(&id)
            .unwrap()
            .submit_proposal(Bytes::from_static(command))?;
        assert!(retry.is_none(), "harness proposal was not admitted");
        Ok(())
    }

    fn poll(&mut self, id: NodeId) -> Result<(), RuntimeError> {
        self.nodes.get_mut(&id).unwrap().receive()?;
        self.assert_invariants();
        Ok(())
    }

    fn pending(&self) -> Vec<PendingFrame> {
        self.network
            .pending()
            .into_iter()
            .map(|datagram| self.decode(datagram))
            .collect()
    }

    fn frame(
        &self,
        from: NodeId,
        to: NodeId,
        predicate: impl Fn(&Message) -> bool,
    ) -> PendingFrame {
        self.pending()
            .into_iter()
            .find(|frame| frame.from == from && frame.to == to && predicate(&frame.message))
            .unwrap_or_else(|| panic!("no matching frame from {from} to {to}"))
    }

    fn deliver(&mut self, frame: &PendingFrame) -> Result<(), RuntimeError> {
        self.network.deliver(frame.id).unwrap();
        self.poll(frame.to)
    }

    fn drop(&self, frame: &PendingFrame) {
        self.network.drop_datagram(frame.id).unwrap();
    }

    fn duplicate(&self, frame: &PendingFrame) -> PendingFrame {
        let id = self.network.duplicate(frame.id).unwrap();
        let datagram = self
            .network
            .pending()
            .into_iter()
            .find(|datagram| datagram.id == id)
            .unwrap();
        self.decode(datagram)
    }

    fn drain(&mut self) -> Result<(), RuntimeError> {
        for _ in 0..100 {
            let pending = self.network.pending();
            if pending.is_empty() {
                self.assert_invariants();
                return Ok(());
            }
            for frame in pending {
                self.network.deliver(frame.id).unwrap();
            }
            let voters: Vec<_> = self.nodes.keys().copied().collect();
            for id in voters {
                self.poll(id)?;
            }
        }
        panic!("network did not drain after 100 deterministic rounds");
    }

    fn drain_partitioned(&mut self, isolated: NodeId) -> Result<(), RuntimeError> {
        for _ in 0..100 {
            let Some(frame) = self.pending().into_iter().next() else {
                self.assert_invariants();
                return Ok(());
            };
            if frame.from == isolated || frame.to == isolated {
                self.drop(&frame);
            } else {
                self.deliver(&frame)?;
            }
        }
        panic!("partitioned network did not settle after 100 deterministic decisions");
    }

    fn elect_one(&mut self) -> Result<(), RuntimeError> {
        self.campaign(1)?;
        let request = self.frame(1, 2, |message| {
            let Message::RequestVote { term, .. } = message else {
                return false;
            };
            *term != 0
        });
        self.deliver(&request)?;
        let vote = self.frame(2, 1, |message| {
            let Message::VoteResponse { granted, .. } = message else {
                return false;
            };
            *granted
        });
        self.deliver(&vote)?;
        assert_eq!(self.nodes[&1].node.role(), Role::Leader);
        self.drain()
    }

    fn restart(&mut self, id: NodeId) {
        let old = self.nodes.remove(&id).unwrap();
        let recovered = old.storage.recovered_state().unwrap();
        let storage = old.storage.clone().restart();
        drop(old);
        let node = Node::recover(
            id,
            self.addresses.keys().copied().filter(|peer| *peer != id),
            recovered,
        )
        .unwrap();
        let transport = self.network.bind(self.addresses[&id]).unwrap();
        let runtime = Runtime::new(
            node,
            transport,
            storage,
            peer_map(id, &self.addresses),
            runtime_config(),
            Telemetry::default(),
        )
        .unwrap();
        self.nodes.insert(id, runtime);
        self.assert_invariants();
    }

    fn assert_invariants(&mut self) {
        for (&id, runtime) in &self.nodes {
            let node = &runtime.node;
            let applied = node.applied_index();
            let apply_requested = node.apply_requested_index();
            let commit = node.commit_index();
            let durable = node.durable_index();
            let tail = node.log().last().map_or(0, |entry| entry.index);
            assert!(
                applied <= apply_requested
                    && apply_requested <= commit
                    && commit <= durable
                    && durable <= tail,
                "node {id}: applied={applied} apply_requested={apply_requested} commit={commit} durable={durable} tail={tail}"
            );
            assert_eq!(runtime.application.applied_index(), applied);
            let durable_len = usize::try_from(durable).expect("durable index fits in the log");
            assert_eq!(
                runtime.storage.recovered_state().unwrap().log,
                node.log()[..durable_len]
            );
            if node.role() == Role::Leader {
                let term = node.hard_state().current_term;
                assert_eq!(
                    *self.leaders_by_term.entry(term).or_insert(id),
                    id,
                    "multiple leaders elected in term {term}"
                );
            }

            let committed_len = usize::try_from(commit).expect("committed index fits in the log");
            let agreed_len = committed_len.min(self.committed_log.len());
            assert_eq!(
                node.log()[..agreed_len],
                self.committed_log[..agreed_len],
                "node {id} disagrees with an earlier commit"
            );
            self.committed_log
                .extend_from_slice(&node.log()[agreed_len..committed_len]);
        }
    }

    fn decode(&self, datagram: PendingDatagram) -> PendingFrame {
        let from = node_for_address(&self.addresses, datagram.source);
        let to = node_for_address(&self.addresses, datagram.destination);
        PendingFrame {
            id: datagram.id,
            from,
            to,
            // A fault acts on the whole packet; its first message identifies it.
            message: protocol::decode_packet(datagram.bytes).unwrap().0,
        }
    }
}

fn runtime_config() -> RuntimeConfig {
    RuntimeConfig {
        election_timeout: (Duration::from_millis(100), Duration::from_millis(200)),
        heartbeat_interval: Duration::from_millis(25),
        transport_profile: TransportProfile::UdpUnicast,
        replicate_before_sync: false,
        append_compression: false,
        append_frame_bytes: protocol::MAX_DATAGRAM_BYTES,
    }
}

fn peer_map(id: NodeId, addresses: &BTreeMap<NodeId, SocketAddr>) -> BTreeMap<NodeId, SocketAddr> {
    addresses
        .iter()
        .filter(|(peer, _)| **peer != id)
        .map(|(&peer, &address)| (peer, address))
        .collect()
}

fn node_for_address(addresses: &BTreeMap<NodeId, SocketAddr>, address: SocketAddr) -> NodeId {
    addresses
        .iter()
        .find_map(|(&id, &candidate)| (candidate == address).then_some(id))
        .unwrap_or_else(|| panic!("unknown node address {address}"))
}

fn appended_entry(message: &Message) -> Option<&Entry> {
    let Message::AppendEntries { entry, .. } = message else {
        return None;
    };
    entry.as_ref()
}

#[test]
fn clean_election_and_proposal_commit_and_apply() {
    let mut harness = Harness::new();

    harness.elect_one().unwrap();
    harness.propose(1, b"set x=1").unwrap();
    let append = harness.frame(1, 2, |message| appended_entry(message).is_some());
    assert_eq!(
        append.message,
        Message::AppendEntries {
            term: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            entry: Some(Entry {
                index: 1,
                term: 1,
                command: Bytes::from_static(b"set x=1"),
            }),
        }
    );
    harness.deliver(&append).unwrap();
    let acknowledgement = harness.frame(2, 1, |message| {
        let Message::AppendResponse {
            accepted,
            match_index,
            ..
        } = message
        else {
            return false;
        };
        *accepted && *match_index == 1
    });
    harness.deliver(&acknowledgement).unwrap();
    harness.drain().unwrap();

    for runtime in harness.nodes.values() {
        assert_eq!(runtime.node.commit_index(), 1);
        assert_eq!(runtime.node.applied_index(), 1);
    }
}

#[test]
fn restarted_leader_commits_a_prior_term_entry_only_after_a_current_term_entry() {
    let mut harness = Harness::new();
    harness.elect_one().unwrap();

    harness.propose(1, b"prior term").unwrap();
    harness.drain_partitioned(1).unwrap();
    assert_eq!(harness.nodes[&1].node.durable_index(), 1);
    assert_eq!(harness.nodes[&1].node.commit_index(), 0);

    harness.restart(1);
    harness.elect_one().unwrap();
    assert_eq!(harness.nodes[&1].node.hard_state().current_term, 2);
    for runtime in harness.nodes.values() {
        assert_eq!(runtime.node.durable_index(), 1);
        assert_eq!(runtime.node.commit_index(), 0);
        assert_eq!(runtime.node.applied_index(), 0);
    }

    harness.propose(1, b"current term").unwrap();
    harness.drain().unwrap();
    for runtime in harness.nodes.values() {
        assert_eq!(runtime.node.commit_index(), 2);
        assert_eq!(runtime.node.applied_index(), 2);
    }
}

#[test]
fn losing_the_live_group_still_allows_repair_group_commit() {
    let group = "239.192.0.1:19100".parse().unwrap();
    let repair_group = "239.192.0.2:19104".parse().unwrap();
    let mut harness =
        Harness::with_profile(TransportProfile::UdpMulticast { group }, Some(repair_group));
    harness.elect_one().unwrap();
    harness.propose(1, b"lost on the live stream").unwrap();

    let live = harness.network.pending();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].destination, group);
    harness.network.drop_datagram(live[0].id).unwrap();
    assert_eq!(harness.nodes[&1].node.commit_index(), 0);

    harness.heartbeat(1).unwrap();
    let repair = harness.network.pending();
    assert_eq!(repair.len(), 1);
    assert_eq!(repair[0].destination, repair_group);
    assert_eq!(repair[0].bytes, live[0].bytes);
    harness.network.deliver(repair[0].id).unwrap();
    harness.poll(2).unwrap();
    harness.poll(3).unwrap();
    harness.drain().unwrap();
    for runtime in harness.nodes.values() {
        assert_eq!(runtime.node.applied_index(), 1);
    }
}

#[test]
fn five_voters_repair_a_final_multicast_frame_after_partial_fanout_loss() {
    let group = "239.192.0.1:19100".parse().unwrap();
    let repair_group = "239.192.0.2:19104".parse().unwrap();
    let voters = [1, 2, 3, 4, 5];
    for (selective, missed) in [None, Some(false), Some(true)]
        .into_iter()
        .flat_map(|mode| (1..=4).map(move |missed| (mode, missed)))
    {
        let mut harness = Harness::with_voters(
            &voters,
            TransportProfile::UdpMulticast { group },
            Some(repair_group),
            selective,
        );
        harness.campaign(1).unwrap();
        harness.drain().unwrap();
        assert_eq!(harness.nodes[&1].node.role(), Role::Leader);

        harness.propose(1, b"last entry before idle").unwrap();
        let live = harness.network.pending();
        assert_eq!(live.len(), 1, "one live transmission for four followers");
        assert_eq!(live[0].destination, group);
        let excluded: Vec<_> = voters[voters.len() - missed..]
            .iter()
            .map(|id| harness.addresses[id])
            .collect();
        harness
            .network
            .deliver_except(live[0].id, &excluded)
            .unwrap();
        for id in voters {
            harness.poll(id).unwrap();
        }
        harness.drain().unwrap();
        assert_eq!(
            harness.nodes[&1].node.commit_index(),
            u64::from(missed <= 2),
            "the locally durable leader needs two matching durable followers"
        );
        for id in &voters[voters.len() - missed..] {
            assert_eq!(harness.nodes[id].node.durable_index(), 0);
        }

        // No subsequent proposal is needed to reveal the missing final entry.
        harness.heartbeat(1).unwrap();
        if selective.is_some() {
            let probes = harness.network.pending();
            assert!(
                probes
                    .iter()
                    .all(|packet| packet.destination != repair_group)
            );
            for packet in probes {
                harness.network.deliver(packet.id).unwrap();
            }
            for id in &voters[1..] {
                harness.poll(*id).unwrap();
            }
            for packet in harness.network.pending() {
                harness.network.deliver(packet.id).unwrap();
            }
            harness.poll(1).unwrap();
        }
        let repair_destination = if selective == Some(true) && missed == 1 {
            harness.addresses[&5]
        } else {
            repair_group
        };
        let repairs: Vec<_> = harness
            .network
            .pending()
            .into_iter()
            .filter(|packet| packet.destination == repair_destination)
            .collect();
        assert_eq!(repairs.len(), 1, "only one repair copy is needed");
        harness.network.drop_datagram(repairs[0].id).unwrap();
        harness.drain().unwrap();
        assert_eq!(
            harness.nodes[&1].node.commit_index(),
            u64::from(missed <= 2)
        );

        harness.heartbeat(1).unwrap();
        harness.drain().unwrap();
        if selective.is_some() {
            harness.heartbeat(1).unwrap();
            harness.drain().unwrap();
        }
        for runtime in harness.nodes.values() {
            assert_eq!(runtime.node.commit_index(), 1);
            assert_eq!(runtime.node.applied_index(), 1);
        }
    }
}

#[test]
fn selective_probe_recovers_lost_durable_ack_without_data_replay() {
    let voters = [1, 2, 3, 4, 5];
    let group = "239.192.0.1:19100".parse().unwrap();
    let repair = "239.192.0.2:19104".parse().unwrap();
    let mut harness = Harness::with_voters(
        &voters,
        TransportProfile::UdpMulticast { group },
        Some(repair),
        Some(true),
    );
    harness.campaign(1).unwrap();
    harness.drain().unwrap();
    harness.propose(1, b"lost ACK").unwrap();
    let live = harness.network.pending().pop().unwrap();
    harness.network.deliver(live.id).unwrap();
    for id in &voters[1..] {
        harness.poll(*id).unwrap();
        assert_eq!(harness.nodes[id].node.durable_index(), 1);
    }
    for ack in harness.pending() {
        harness.drop(&ack);
    }
    assert_eq!(harness.nodes[&1].node.commit_index(), 0);
    harness.heartbeat(1).unwrap();
    let control = harness.network.pending();
    assert!(
        control
            .iter()
            .all(|packet| packet.destination != group && packet.destination != repair)
    );
    for packet in control {
        harness.network.deliver(packet.id).unwrap();
    }
    for id in &voters[1..] {
        harness.poll(*id).unwrap();
    }
    assert!(harness.pending().iter().all(|frame| frame.message
        != Message::AppendGap {
            term: 1,
            first: 1,
            through: 1,
        }));
    harness.drain().unwrap();
    for node in harness.nodes.values() {
        assert_eq!(node.node.applied_index(), 1);
    }
}

#[test]
fn lost_multicast_range_is_repaired_in_one_packet_and_commits_after_delivery() {
    let entries = u64::from(Node::DEFAULT_REPLICATION_WINDOW.get());
    let group = "239.192.0.1:19100".parse().unwrap();
    let repair_group = "239.192.0.2:19104".parse().unwrap();
    let mut harness =
        Harness::with_profile(TransportProfile::UdpMulticast { group }, Some(repair_group));
    harness.elect_one().unwrap();
    for _ in 0..entries {
        harness.propose(1, &[0x5a; 32]).unwrap();
    }
    for packet in harness.network.pending() {
        assert_eq!(packet.destination, group);
        harness.network.drop_datagram(packet.id).unwrap();
    }
    assert_eq!(harness.nodes[&1].node.durable_index(), entries);
    assert_eq!(harness.nodes[&1].node.commit_index(), 0);

    harness.heartbeat(1).unwrap();
    let repair = harness.network.pending();
    assert_eq!(repair.len(), 1);
    assert_eq!(repair[0].destination, repair_group);
    let (first, rest) = protocol::decode_packet(repair[0].bytes.clone()).unwrap();
    assert!(
        std::iter::once(first)
            .chain(rest)
            .map(|message| { appended_entry(&message).unwrap().index })
            .eq(1..=entries)
    );
    harness.network.drop_datagram(repair[0].id).unwrap();
    assert_eq!(harness.nodes[&1].node.commit_index(), 0);
    harness.heartbeat(1).unwrap();
    let retry = harness.network.pending();
    assert_eq!(retry.len(), 1);
    assert_eq!(retry[0].destination, repair_group);
    assert_eq!(retry[0].bytes, repair[0].bytes);
    harness.network.deliver(retry[0].id).unwrap();
    harness.poll(2).unwrap();
    harness.poll(3).unwrap();
    harness.drain().unwrap();
    for runtime in harness.nodes.values() {
        assert_eq!(runtime.node.applied_index(), entries);
    }
}

#[test]
fn lost_append_is_retransmitted_on_heartbeat() {
    let mut harness = Harness::new();
    harness.elect_one().unwrap();
    harness.propose(1, b"retry").unwrap();

    let lost = harness.frame(1, 2, |message| appended_entry(message).is_some());
    harness.drop(&lost);
    let other = harness.frame(1, 3, |message| appended_entry(message).is_some());
    harness.drop(&other);
    assert!(harness.pending().is_empty());

    harness
        .nodes
        .get_mut(&1)
        .unwrap()
        .deliver(Event::HeartbeatKeepalive)
        .unwrap();
    assert_eq!(harness.pending().len(), 2);
    assert!(
        harness
            .pending()
            .iter()
            .all(|frame| appended_entry(&frame.message).is_none())
    );
    harness.drain().unwrap();
    assert_eq!(harness.nodes[&1].node.commit_index(), 0);

    harness.heartbeat(1).unwrap();
    let retry = harness.frame(1, 2, |message| {
        appended_entry(message).is_some_and(|entry| entry.index == 1)
    });
    harness.deliver(&retry).unwrap();
    harness.drain().unwrap();

    assert_eq!(harness.nodes[&1].node.commit_index(), 1);
    assert_eq!(harness.nodes[&2].node.log().len(), 1);
}

#[test]
fn pipeline_recovers_the_buffered_tail_when_only_the_gap_is_repaired() {
    let mut harness = Harness::new();
    harness.elect_one().unwrap();
    for command in [b"one", b"two", b"end"] {
        harness.propose(1, command).unwrap();
    }
    let lost = harness.frame(1, 2, |message| {
        appended_entry(message).is_some_and(|entry| entry.index == 2)
    });
    harness.drop(&lost);
    for frame in harness.pending().into_iter().filter(|frame| frame.to == 3) {
        harness.drop(&frame);
    }
    let first = harness.frame(1, 2, |message| {
        appended_entry(message).is_some_and(|entry| entry.index == 1)
    });
    harness.deliver(&first).unwrap();
    let ack = harness.frame(2, 1, |message| {
        let Message::AppendResponse {
            accepted,
            match_index,
            ..
        } = message
        else {
            return false;
        };
        *accepted && *match_index == 1
    });
    harness.deliver(&ack).unwrap();

    let ahead = harness.frame(1, 2, |message| {
        appended_entry(message).is_some_and(|entry| entry.index == 3)
    });
    harness.deliver(&ahead).unwrap();

    assert_eq!(harness.nodes[&1].node.commit_index(), 1);
    assert_eq!(harness.nodes[&2].node.durable_index(), 1);
    assert_eq!(harness.nodes[&3].node.durable_index(), 0);

    let gap = harness.frame(2, 1, |message| {
        *message
            == Message::AppendGap {
                term: 1,
                first: 2,
                through: 2,
            }
    });
    harness.deliver(&gap).unwrap();
    let repair = harness.frame(1, 2, |message| {
        appended_entry(message).is_some_and(|entry| entry.index == 2)
    });
    assert_eq!(
        harness
            .pending()
            .iter()
            .filter(|frame| appended_entry(&frame.message).is_some())
            .count(),
        1
    );
    harness.deliver(&repair).unwrap();
    assert_eq!(harness.nodes[&2].node.durable_index(), 3);
    harness.drain().unwrap();
    assert_eq!(harness.nodes[&1].node.commit_index(), 3);

    harness.heartbeat(1).unwrap();
    harness.drain().unwrap();
    for runtime in harness.nodes.values() {
        assert_eq!(runtime.node.durable_index(), 3);
        assert_eq!(runtime.node.applied_index(), 3);
    }
}

#[test]
fn duplicate_and_reordered_datagrams_are_idempotent() {
    let mut harness = Harness::new();
    harness.elect_one().unwrap();
    harness.propose(1, b"once").unwrap();

    let to_two = harness.frame(1, 2, |message| appended_entry(message).is_some());
    let duplicate = harness.duplicate(&to_two);
    let to_three = harness.frame(1, 3, |message| appended_entry(message).is_some());
    harness.deliver(&duplicate).unwrap();
    harness.deliver(&to_three).unwrap();
    harness.deliver(&to_two).unwrap();

    let mut responses = harness.pending();
    responses.sort_by_key(|frame| std::cmp::Reverse(frame.id));
    for response in responses {
        harness.deliver(&response).unwrap();
    }
    harness.drain().unwrap();

    for runtime in harness.nodes.values() {
        assert_eq!(runtime.node.log().len(), 1);
        assert_eq!(runtime.node.applied_index(), 1);
    }
}

#[test]
fn replaying_durable_entries_returns_one_cumulative_ack_per_receive_turn() {
    let mut harness = Harness::new();
    harness.elect_one().unwrap();
    for command in [b"one", b"two", b"end"] {
        harness.propose(1, command).unwrap();
    }
    harness.drain().unwrap();
    let leader = harness.nodes.get_mut(&1).unwrap();
    let append = |index: LogIndex| Message::AppendEntries {
        term: 1,
        prev_log_index: index - 1,
        prev_log_term: u64::from(index > 1),
        leader_commit: 3,
        entry: Some(leader.node.log()[usize::try_from(index - 1).unwrap()].clone()),
    };
    let mut batch = protocol::AppendBatch::new(append(1)).unwrap();
    assert!(batch.try_push(&append(2)));
    assert!(batch.try_push(&append(3)));
    let (frame, _) = batch.finish().next().unwrap();
    let replay = [Datagram {
        destination: harness.addresses[&2],
        bytes: &frame,
    }];
    assert_eq!(leader.transport.try_send(&replay).unwrap(), 1);
    assert_eq!(leader.transport.try_send(&replay).unwrap(), 1);
    for packet in harness.network.pending() {
        harness.network.deliver(packet.id).unwrap();
    }
    harness.poll(2).unwrap();

    let replies = harness.pending();
    assert_eq!(replies.len(), 1);
    assert_eq!(
        replies[0].message,
        Message::AppendResponse {
            term: 1,
            accepted: true,
            match_index: 3,
            retry_index: 4,
        }
    );
}

#[test]
fn minority_partition_allows_majority_commit_and_healed_catch_up() {
    let mut harness = Harness::new();
    harness.campaign(1).unwrap();
    harness.drain_partitioned(3).unwrap();
    assert_eq!(harness.nodes[&1].node.role(), Role::Leader);

    harness.propose(1, b"majority").unwrap();
    harness.drain_partitioned(3).unwrap();
    assert_eq!(harness.nodes[&1].node.commit_index(), 1);
    assert_eq!(harness.nodes[&2].node.commit_index(), 1);
    assert!(harness.nodes[&3].node.log().is_empty());

    harness.heartbeat(1).unwrap();
    harness.drain().unwrap();
    for runtime in harness.nodes.values() {
        assert_eq!(runtime.node.commit_index(), 1);
        assert_eq!(runtime.node.applied_index(), 1);
    }
}

#[test]
fn healed_leader_replaces_its_durable_uncommitted_suffix() {
    let mut harness = Harness::new();
    harness.elect_one().unwrap();
    harness.propose(1, b"committed prefix").unwrap();
    harness.drain().unwrap();

    harness.propose(1, b"old suffix").unwrap();
    harness.drain_partitioned(1).unwrap();
    harness.propose(1, b"old suffix tail").unwrap();
    harness.drain_partitioned(1).unwrap();
    assert_eq!(harness.nodes[&1].node.durable_index(), 3);
    assert_eq!(harness.nodes[&1].node.commit_index(), 1);

    harness.campaign(2).unwrap();
    harness.drain_partitioned(1).unwrap();
    assert_eq!(harness.nodes[&2].node.role(), Role::Leader);
    harness.propose(2, b"new suffix").unwrap();
    harness.drain_partitioned(1).unwrap();
    assert_eq!(harness.nodes[&2].node.commit_index(), 2);

    harness.heartbeat(2).unwrap();
    harness.drain().unwrap();
    let winner = harness.nodes[&2].node.log();
    for runtime in harness.nodes.values() {
        assert_eq!(runtime.node.log(), winner);
        assert_eq!(runtime.node.durable_index(), 2);
        assert_eq!(runtime.node.applied_index(), 2);
    }
    assert_eq!(winner[0].command, b"committed prefix".as_slice());
    assert_eq!(winner[1].command, b"new suffix".as_slice());

    harness.restart(1);
    assert_eq!(harness.nodes[&1].node.log(), harness.nodes[&2].node.log());
}

#[test]
fn crash_restart_recovers_durable_term_and_log() {
    let mut harness = Harness::new();
    harness.elect_one().unwrap();
    harness.propose(1, b"durable").unwrap();
    harness.drain().unwrap();
    let before = harness.nodes[&2].storage.recovered_state().unwrap();

    harness.restart(2);

    let restarted = &harness.nodes[&2];
    assert_eq!(restarted.node.hard_state(), before.hard_state);
    assert_eq!(restarted.node.log(), before.log);
    assert_eq!(restarted.node.durable_index(), 1);
    assert_eq!(restarted.node.commit_index(), 0);
    harness.heartbeat(1).unwrap();
    harness.drain().unwrap();
    assert_eq!(harness.nodes[&2].node.commit_index(), 1);
    assert_eq!(harness.nodes[&2].node.applied_index(), 1);
}

#[derive(Debug)]
enum InjectedStorageError {
    Injected(&'static str),
    Inner(skiff_storage::Error),
}

impl fmt::Display for InjectedStorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Injected(operation) => write!(formatter, "injected {operation} failure"),
            Self::Inner(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for InjectedStorageError {}

struct FailingStorage {
    inner: MemoryStorage,
    fail_hard_state: bool,
    fail_sync: bool,
    first_sync: Option<(Sender<()>, Receiver<()>)>,
}

impl Storage for FailingStorage {
    type Error = InjectedStorageError;

    fn recovered_state(&self) -> Result<skiff_core::RecoveredState, Self::Error> {
        self.inner
            .recovered_state()
            .map_err(InjectedStorageError::Inner)
    }

    fn persist_hard_state(&mut self, state: HardState) -> Result<(), Self::Error> {
        if self.fail_hard_state {
            return Err(InjectedStorageError::Injected("hard-state persistence"));
        }
        self.inner
            .persist_hard_state(state)
            .map_err(InjectedStorageError::Inner)
    }

    fn append_log(&mut self, entries: &[Entry]) -> Result<(), Self::Error> {
        self.inner
            .append_log(entries)
            .map_err(InjectedStorageError::Inner)
    }

    fn sync_log(&mut self) -> Result<LogIndex, Self::Error> {
        if let Some((started, release)) = self.first_sync.take() {
            started.send(()).unwrap();
            release.recv().unwrap();
        }
        if self.fail_sync {
            return Err(InjectedStorageError::Injected("log synchronization"));
        }
        self.inner.sync_log().map_err(InjectedStorageError::Inner)
    }

    fn replace_log_suffix(&mut self, entry: &Entry) -> Result<(), Self::Error> {
        if self.fail_sync {
            return Err(InjectedStorageError::Injected("log suffix replacement"));
        }
        self.inner
            .replace_log_suffix(entry)
            .map_err(InjectedStorageError::Inner)
    }

    fn entry(&self, index: LogIndex) -> Result<Option<Entry>, Self::Error> {
        self.inner.entry(index).map_err(InjectedStorageError::Inner)
    }

    fn entries(&self, range: Range<LogIndex>) -> Result<Vec<Entry>, Self::Error> {
        self.inner
            .entries(range)
            .map_err(InjectedStorageError::Inner)
    }
}

fn failing_runtime(
    network: &SimulatedNetwork,
    fail_hard_state: bool,
) -> Runtime<SimulatedTransport, FailingStorage> {
    let address: SocketAddr = "127.0.0.1:19201".parse().unwrap();
    let peer_two: SocketAddr = "127.0.0.1:19202".parse().unwrap();
    let peer_three: SocketAddr = "127.0.0.1:19203".parse().unwrap();
    let storage = FailingStorage {
        inner: MemoryStorage::default(),
        fail_hard_state,
        fail_sync: false,
        first_sync: None,
    };
    let node = Node::recover(1, [2, 3], storage.recovered_state().unwrap()).unwrap();
    Runtime::new(
        node,
        network.bind(address).unwrap(),
        storage,
        BTreeMap::from([(2, peer_two), (3, peer_three)]),
        runtime_config(),
        Telemetry::default(),
    )
    .unwrap()
}

#[test]
fn hard_state_failure_prevents_dependent_vote_requests() {
    let network = SimulatedNetwork::default();
    let mut runtime = failing_runtime(&network, true);

    let error = runtime.deliver(Event::Campaign).unwrap_err();

    assert!(error.to_string().contains("hard-state persistence failed"));
    assert!(network.pending().is_empty());
    assert_eq!(
        runtime.storage.recovered_state().unwrap().hard_state,
        HardState::default()
    );
}

#[test]
fn log_sync_failure_prevents_dependent_append_messages() {
    let network = SimulatedNetwork::default();
    let mut runtime = failing_runtime(&network, false);
    runtime.deliver(Event::Campaign).unwrap();
    let state = HardState {
        current_term: 1,
        voted_for: Some(1),
    };
    runtime
        .deliver(Event::Received {
            from: 2,
            message: Message::VoteResponse {
                term: state.current_term,
                granted: true,
            },
        })
        .unwrap();
    for datagram in network.pending() {
        network.drop_datagram(datagram.id).unwrap();
    }
    runtime.storage.fail_sync = true;

    let error = runtime
        .submit_proposal(Bytes::from_static(b"must-sync"))
        .unwrap_err();

    assert!(error.to_string().contains("log synchronization failed"));
    assert!(network.pending().is_empty());
    assert_eq!(runtime.node.durable_index(), 0);
    assert_eq!(runtime.node.log().len(), 1);
}

fn send_to_simulated_follower(
    network: &SimulatedNetwork,
    leader: &mut SimulatedTransport,
    follower: SocketAddr,
    frame: &Frame,
) {
    assert_eq!(
        leader
            .try_send(&[Datagram {
                destination: follower,
                bytes: frame
            }])
            .unwrap(),
        1
    );
    let packet = network
        .pending()
        .into_iter()
        .find(|packet| packet.destination == follower)
        .unwrap();
    network.deliver(packet.id).unwrap();
}

#[test]
fn receive_batch_reports_a_receipt_and_resumes_its_tail_after_sync() {
    let network = SimulatedNetwork::default();
    let inline = failing_runtime(&network, false);
    let (sync_started, started) = mpsc::channel();
    let (release, sync_release) = mpsc::channel();
    let storage = FailingStorage {
        first_sync: Some((sync_started, sync_release)),
        ..inline.storage
    };
    let follower = "127.0.0.1:19201".parse().unwrap();
    let mut leader = network.bind(inline.peers[&2]).unwrap();
    let mut runtime = Runtime::new(
        inline.node,
        inline.transport,
        Writer::spawn(
            storage,
            WriterLimits {
                queue_entries: 2_usize.try_into().unwrap(),
                group_entries: 2_usize.try_into().unwrap(),
                queue_bytes: 4096,
                group_bytes: 4096,
                prepare_ahead: true,
                batch_submissions: true,
            },
            Duration::ZERO,
        )
        .unwrap(),
        inline.peers,
        runtime_config(),
        Telemetry::default(),
    )
    .unwrap();
    let timeout = Duration::from_secs(5);
    let append = |index: LogIndex| Message::AppendEntries {
        term: 1,
        prev_log_index: index.saturating_sub(1),
        prev_log_term: u64::from(index > 1),
        leader_commit: 0,
        entry: (index != 0).then(|| Entry {
            index,
            term: 1,
            command: Bytes::from_static(&[0x5a; 96]),
        }),
    };
    runtime
        .deliver(Event::Received {
            from: 2,
            message: append(0),
        })
        .unwrap();
    assert!(runtime.poll_storage(timeout).unwrap());
    for packet in network.pending() {
        network.drop_datagram(packet.id).unwrap();
    }

    let mut batch = protocol::AppendBatch::new(append(1))
        .unwrap()
        .with_compression();
    assert!(batch.try_push(&append(2)));
    assert!(batch.try_push(&append(3)));
    let (frame, _) = batch.finish().next().unwrap();
    assert!(frame.len() < 96);
    send_to_simulated_follower(&network, &mut leader, follower, &frame);

    runtime.receive().unwrap();
    started.recv_timeout(timeout).unwrap();
    assert_eq!(runtime.node.durable_index(), 0);
    assert_eq!(runtime.node.log().len(), 2);
    let pending = network.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        protocol::decode(pending[0].bytes.clone()).unwrap(),
        Message::AppendReceipt {
            term: 1,
            through: 2
        }
    );

    let next = protocol::encode(&append(4)).unwrap();
    send_to_simulated_follower(&network, &mut leader, follower, &next);
    runtime.receive().unwrap();
    assert_eq!(runtime.inbound.len(), 1);
    assert_eq!(runtime.node.log().len(), 2);
    assert_eq!(runtime.node.durable_index(), 0);

    release.send(()).unwrap();
    while runtime.node.durable_index() < 2 {
        assert!(runtime.poll_storage(timeout).unwrap());
    }
    assert!(network.pending().into_iter().any(|packet| {
        protocol::decode(packet.bytes).unwrap()
            == Message::AppendResponse {
                term: 1,
                accepted: true,
                match_index: 2,
                retry_index: 3,
            }
    }));
    runtime.receive().unwrap();
    assert!(runtime.poll_storage(timeout).unwrap());
    assert_eq!(runtime.node.durable_index(), 4);
}

#[test]
fn blocked_writer_allows_heartbeats_and_bounds_pending_proposals() {
    const GROUP_ENTRIES: usize = 8;
    const QUEUE_ENTRIES: usize = 128;
    for fail_sync in [false, true] {
        let network = SimulatedNetwork::default();
        let inline = failing_runtime(&network, false);
        let (sync_started, started) = mpsc::channel();
        let (release, sync_release) = mpsc::channel();
        let storage = FailingStorage {
            fail_sync,
            first_sync: Some((sync_started, sync_release)),
            ..inline.storage
        };
        let mut runtime = Runtime::new(
            inline.node,
            inline.transport,
            Writer::spawn(
                storage,
                WriterLimits {
                    queue_entries: QUEUE_ENTRIES.try_into().unwrap(),
                    group_entries: GROUP_ENTRIES.try_into().unwrap(),
                    queue_bytes: 64 * 1024,
                    group_bytes: 64 * 1024,
                    prepare_ahead: true,
                    batch_submissions: true,
                },
                Duration::ZERO,
            )
            .unwrap(),
            inline.peers,
            runtime_config(),
            Telemetry::default(),
        )
        .unwrap();
        let timeout = Duration::from_secs(5);
        runtime.deliver(Event::Campaign).unwrap();
        assert!(runtime.poll_storage(timeout).unwrap());
        runtime
            .deliver(Event::Received {
                from: 2,
                message: Message::VoteResponse {
                    term: 1,
                    granted: true,
                },
            })
            .unwrap();
        for datagram in network.pending() {
            network.drop_datagram(datagram.id).unwrap();
        }

        let command = Bytes::from_static(b"pending");
        assert_eq!(runtime.submit_proposal(command.clone()).unwrap(), None);
        runtime.storage.flush().unwrap();
        started.recv_timeout(timeout).unwrap();
        for _ in 1..QUEUE_ENTRIES {
            assert_eq!(runtime.submit_proposal(command.clone()).unwrap(), None);
        }
        assert_eq!(
            runtime.submit_proposal(command.clone()).unwrap(),
            Some(command)
        );
        assert_eq!(runtime.node.log().len(), QUEUE_ENTRIES);
        assert_eq!(runtime.node.durable_index(), 0);

        runtime.heartbeat_deadline = Instant::now();
        let error = runtime
            .run(Some(Duration::from_millis(10)), vec![])
            .unwrap_err();
        assert!(error.to_string().contains("pending storage write(s)"));
        let heartbeats = network.pending();
        assert!(!heartbeats.is_empty());
        for datagram in heartbeats {
            let Message::AppendEntries {
                entry: None,
                prev_log_index: 0,
                ..
            } = protocol::decode(datagram.bytes).unwrap()
            else {
                panic!("an unsynced entry escaped the writer");
            };
            network.drop_datagram(datagram.id).unwrap();
        }

        release.send(()).unwrap();
        if fail_sync {
            let error = runtime.poll_storage(timeout).unwrap_err();
            assert!(
                std::error::Error::source(&error)
                    .unwrap()
                    .is::<InjectedStorageError>()
            );
            assert_eq!(runtime.node.durable_index(), 0);
            assert!(network.pending().is_empty());
        } else {
            assert!(runtime.poll_storage(timeout).unwrap());
            assert_eq!(runtime.node.durable_index(), 1);
            while runtime.node.durable_index() < QUEUE_ENTRIES as u64 {
                let before = runtime.node.durable_index();
                assert!(runtime.poll_storage(timeout).unwrap());
                let advanced = runtime.node.durable_index() - before;
                assert!((1..=GROUP_ENTRIES as u64).contains(&advanced));
            }
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
struct InjectedApplicationError;

impl fmt::Display for InjectedApplicationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("injected apply failure")
    }
}

struct FailingApplication {
    attempts: usize,
}

impl Application for FailingApplication {
    type Error = InjectedApplicationError;

    fn apply(&mut self, _entries: &[Entry]) -> Result<LogIndex, Self::Error> {
        self.attempts += 1;
        Err(InjectedApplicationError)
    }
}

#[test]
fn application_failure_does_not_complete_application() {
    let network = SimulatedNetwork::default();
    let follower_address: SocketAddr = "127.0.0.1:19302".parse().unwrap();
    let leader_address: SocketAddr = "127.0.0.1:19301".parse().unwrap();
    let storage = MemoryStorage::default();
    let node = Node::recover(2, [1], storage.recovered_state().unwrap()).unwrap();
    let mut runtime = Runtime::with_application(
        node,
        network.bind(follower_address).unwrap(),
        storage,
        BTreeMap::from([(1, leader_address)]),
        runtime_config(),
        Telemetry::default(),
        FailingApplication { attempts: 0 },
    )
    .unwrap();

    let error = runtime
        .deliver(Event::Received {
            from: 1,
            message: Message::AppendEntries {
                term: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                leader_commit: 1,
                entry: Some(Entry {
                    index: 1,
                    term: 1,
                    command: Bytes::from_static(b"fail-apply"),
                }),
            },
        })
        .unwrap_err();

    let RuntimeError::Application(message) = &error else {
        panic!("expected an application error, got {error}");
    };
    assert_eq!(message, "injected apply failure");
    assert_eq!(
        error.to_string(),
        "application failed: injected apply failure"
    );
    assert_eq!(runtime.application().attempts, 1);
    assert_eq!(runtime.node().durable_index(), 1);
    assert_eq!(runtime.node().commit_index(), 1);
    assert_eq!(runtime.node().apply_requested_index(), 1);
    assert_eq!(runtime.node().applied_index(), 0);
    assert_eq!(
        runtime
            .storage
            .recovered_state()
            .unwrap()
            .hard_state
            .current_term,
        1
    );
    assert_eq!(runtime.storage.recovered_state().unwrap().log.len(), 1);
}
