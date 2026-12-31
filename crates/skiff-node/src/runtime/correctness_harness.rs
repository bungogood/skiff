use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::Duration;

use bytes::Bytes;
use skiff_core::{Entry, Event, HardState, LogIndex, Message, Node, NodeId, Role, Term};
use skiff_storage::{Config, FileStorage, MemoryStorage, Storage};
use skiff_transport::protocol;
use skiff_transport::{
    Datagram, DatagramTransport, Frame, PendingDatagram, SendProgress, SimulatedNetwork,
    SimulatedTransport,
};

use super::persistence::{Persistence, max_wal_record_bytes, record_bytes};
use super::{
    Application, RECEIVE_BATCH, Runtime, RuntimeConfig, RuntimeError, Writer, WriterLimits,
};
use crate::telemetry::Telemetry;

mod seeded;

const NODE_IDS: [NodeId; 3] = [1, 2, 3];

fn encode_initial_appends(leader_commit: LogIndex, entries: &[Entry]) -> Frame {
    let (frame, count) = protocol::encode_append_prefix(
        1,
        skiff_core::LogPosition::default(),
        leader_commit,
        entries,
        protocol::MAX_DATAGRAM_BYTES,
    )
    .unwrap();
    assert_eq!(count, entries.len());
    frame
}

#[derive(Clone, Debug)]
struct PendingFrame {
    id: u64,
    from: NodeId,
    to: NodeId,
    message: Message,
}

trait SimulationDisk: Default + Persistence {
    fn stable(&self) -> &MemoryStorage;
    fn restart(self) -> Self;
}

impl SimulationDisk for MemoryStorage {
    fn stable(&self) -> &MemoryStorage {
        self
    }

    fn restart(self) -> Self {
        MemoryStorage::restart(self)
    }
}

struct Harness<S: SimulationDisk = MemoryStorage> {
    network: SimulatedNetwork,
    addresses: BTreeMap<NodeId, SocketAddr>,
    multicast_group: Option<SocketAddr>,
    nodes: BTreeMap<NodeId, Runtime<SimulatedTransport, S>>,
    leaders_by_term: BTreeMap<Term, NodeId>,
    committed_log: Vec<Entry>,
}

impl Harness {
    fn new() -> Self {
        Self::with_voters(&NODE_IDS, None)
    }

    fn with_voters(voters: &[NodeId], multicast_group: Option<SocketAddr>) -> Self {
        Self::with_disk(voters, multicast_group)
    }
}

impl<S: SimulationDisk> Harness<S> {
    fn with_disk(voters: &[NodeId], multicast_group: Option<SocketAddr>) -> Self {
        let mut harness = Self {
            network: SimulatedNetwork::default(),
            addresses: voters
                .iter()
                .copied()
                .zip((19101..).map(|port| SocketAddr::from(([127, 0, 0, 1], port))))
                .collect(),
            multicast_group,
            nodes: BTreeMap::new(),
            leaders_by_term: BTreeMap::new(),
            committed_log: Vec::new(),
        };
        harness.nodes = voters
            .iter()
            .copied()
            .map(|id| (id, harness.open(id, S::default())))
            .collect();
        harness
    }

    fn open(&self, id: NodeId, storage: S) -> Runtime<SimulatedTransport, S> {
        let peers = peer_map(id, &self.addresses);
        let node = Node::recover(
            id,
            peers.keys().copied(),
            storage.stable().recovered_state().unwrap(),
        )
        .unwrap();
        let mut transport = self.network.bind(self.addresses[&id]).unwrap();
        if let Some(group) = self.multicast_group {
            transport.join_multicast(group).unwrap();
        }
        Runtime::new(
            node,
            transport,
            storage,
            peers,
            RuntimeConfig {
                multicast_group: self.multicast_group,
                ..runtime_config()
            },
            Telemetry::default(),
        )
        .unwrap()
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

    fn solicit_multicast_repairs(&mut self) {
        self.heartbeat(1).unwrap();
        let mut saw_probe = false;
        for frame in self.pending() {
            match frame.message {
                Message::AppendProbe { .. } => saw_probe = true,
                Message::AppendEntries { entry: None, .. } => {}
                _ => panic!("expected only multicast retry control traffic"),
            }
            self.network.deliver(frame.id).unwrap();
        }
        assert!(saw_probe);
        for id in self
            .addresses
            .keys()
            .copied()
            .filter(|&id| id != 1)
            .collect::<Vec<_>>()
        {
            self.poll(id).unwrap();
        }
        // Deliver feedback in the same receive turn so overlapping gaps
        // can be served by a single group transmission.
        for frame in self.pending() {
            assert_eq!(frame.to, 1);
            self.network.deliver(frame.id).unwrap();
        }
        self.poll(1).unwrap();
    }

    fn propose(&mut self, id: NodeId, command: &'static [u8]) -> Result<(), RuntimeError> {
        let admitted = self
            .nodes
            .get_mut(&id)
            .unwrap()
            .submit_proposal(Bytes::from_static(command))?;
        assert!(admitted, "harness proposal was not admitted");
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
        let voters: Vec<_> = self.nodes.keys().copied().collect();
        self.drain_to(&voters)
    }

    fn drain_to(&mut self, voters: &[NodeId]) -> Result<(), RuntimeError> {
        let excluded: Vec<_> = self
            .addresses
            .iter()
            .filter_map(|(voter, &address)| (!voters.contains(voter)).then_some(address))
            .collect();
        for _ in 0..100 {
            let pending = self.network.pending();
            if pending.is_empty() {
                self.assert_invariants();
                return Ok(());
            }
            for frame in pending {
                if excluded.contains(&frame.source) {
                    self.network.drop_datagram(frame.id).unwrap();
                } else {
                    self.network.deliver_except(frame.id, &excluded).unwrap();
                }
            }
            for &id in voters {
                self.poll(id)?;
            }
        }
        panic!("network did not drain after 100 deterministic rounds");
    }

    fn drain_partitioned(&mut self, isolated: NodeId) -> Result<(), RuntimeError> {
        let voters: Vec<_> = self
            .nodes
            .keys()
            .copied()
            .filter(|&id| id != isolated)
            .collect();
        self.drain_to(&voters)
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
        let Runtime {
            storage, transport, ..
        } = self.nodes.remove(&id).unwrap();
        drop(transport);
        self.nodes.insert(id, self.open(id, storage.restart()));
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
            let applied_len = usize::try_from(applied).expect("applied index fits in the log");
            assert_eq!(
                runtime.application.applied_entries,
                node.log()[..applied_len],
                "node {id} applied different entries"
            );
            let durable_len = usize::try_from(durable).expect("durable index fits in the log");
            assert_eq!(
                runtime.storage.stable().recovered_state().unwrap().log,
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
        multicast_group: None,
        append_frame_bytes: protocol::MAX_DATAGRAM_BYTES,
        busy_poll: false,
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
fn losing_the_live_frame_at_every_follower_recovers_on_the_same_group() {
    let group = "239.192.0.1:19100".parse().unwrap();
    let mut harness = Harness::with_voters(&NODE_IDS, Some(group));
    harness.elect_one().unwrap();
    harness.propose(1, b"lost on the live stream").unwrap();

    let live = harness.network.pending();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].destination, group);
    harness.network.drop_datagram(live[0].id).unwrap();
    assert_eq!(harness.nodes[&1].node.commit_index(), 0);

    harness.solicit_multicast_repairs();
    let repair = harness.network.pending();
    assert_eq!(repair.len(), 1);
    assert_eq!(repair[0].destination, group);
    assert_eq!(repair[0].bytes, live[0].bytes);
    assert_eq!(harness.nodes[&1].node.commit_index(), 0);
    assert_eq!(harness.nodes[&2].node.durable_index(), 0);
    assert_eq!(harness.nodes[&3].node.durable_index(), 0);
    harness.network.deliver(repair[0].id).unwrap();
    harness.poll(2).unwrap();
    harness.poll(3).unwrap();
    harness.drain().unwrap();
    for runtime in harness.nodes.values() {
        assert_eq!(runtime.node.durable_index(), 1);
        assert_eq!(runtime.node.commit_index(), 1);
        assert_eq!(runtime.node.applied_index(), 1);
    }
}

#[test]
fn five_voters_repair_a_final_multicast_frame_after_partial_fanout_loss() {
    let group = "239.192.0.1:19100".parse().unwrap();
    let voters = [1, 2, 3, 4, 5];
    for missed in 1..=4 {
        let mut harness = Harness::with_voters(&voters, Some(group));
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
        harness.solicit_multicast_repairs();
        let repair_destination = if missed == 1 {
            harness.addresses[&5]
        } else {
            group
        };
        let repairs: Vec<_> = harness
            .network
            .pending()
            .into_iter()
            .filter(|packet| {
                let (first, _) = protocol::decode_packet(packet.bytes.clone()).unwrap();
                appended_entry(&first).is_some()
            })
            .collect();
        assert_eq!(repairs.len(), 1, "only one repair copy is needed");
        assert_eq!(repairs[0].destination, repair_destination);
        harness.network.drop_datagram(repairs[0].id).unwrap();
        harness.drain().unwrap();
        assert_eq!(
            harness.nodes[&1].node.commit_index(),
            u64::from(missed <= 2)
        );

        harness.heartbeat(1).unwrap();
        harness.drain().unwrap();
        harness.heartbeat(1).unwrap();
        harness.drain().unwrap();
        for runtime in harness.nodes.values() {
            assert_eq!(runtime.node.durable_index(), 1);
            assert_eq!(runtime.node.commit_index(), 1);
            assert_eq!(runtime.node.applied_index(), 1);
        }
    }
}

#[test]
fn selective_probe_recovers_lost_durable_ack_without_data_replay() {
    let voters = [1, 2, 3, 4, 5];
    let group = "239.192.0.1:19100".parse().unwrap();
    let mut harness = Harness::with_voters(&voters, Some(group));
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
    for frame in harness.pending() {
        let (Message::AppendProbe { .. } | Message::AppendEntries { entry: None, .. }) =
            frame.message
        else {
            panic!("a lost durable ACK should not trigger data replay");
        };
        harness.network.deliver(frame.id).unwrap();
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
    let mut harness = Harness::with_voters(&NODE_IDS, Some(group));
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

    harness.solicit_multicast_repairs();
    let repair = harness.network.pending();
    assert_eq!(repair.len(), 1);
    assert_eq!(repair[0].destination, group);
    let (first, rest) = protocol::decode_packet(repair[0].bytes.clone()).unwrap();
    assert!(
        std::iter::once(first)
            .chain(rest)
            .map(|message| { appended_entry(&message).unwrap().index })
            .eq(1..=entries)
    );
    harness.network.drop_datagram(repair[0].id).unwrap();
    assert_eq!(harness.nodes[&1].node.commit_index(), 0);
    harness.solicit_multicast_repairs();
    assert!(
        harness.network.pending().is_empty(),
        "retry waits for the handoff deadline"
    );
    harness.solicit_multicast_repairs();
    let retry = harness.network.pending();
    assert_eq!(retry.len(), 1);
    assert_eq!(retry[0].destination, group);
    assert_eq!(retry[0].bytes, repair[0].bytes);
    assert_eq!(harness.nodes[&1].node.commit_index(), 0);
    harness.network.deliver(retry[0].id).unwrap();
    harness.poll(2).unwrap();
    harness.poll(3).unwrap();
    harness.drain().unwrap();
    for runtime in harness.nodes.values() {
        assert_eq!(runtime.node.durable_index(), entries);
        assert_eq!(runtime.node.commit_index(), entries);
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
    let frame = encode_initial_appends(3, leader.node.log());
    let replay = [Datagram {
        destination: harness.addresses[&2],
        bytes: &frame,
    }];
    assert_eq!(
        leader.transport.try_send(&replay).unwrap(),
        SendProgress::Sent(1)
    );
    assert_eq!(
        leader.transport.try_send(&replay).unwrap(),
        SendProgress::Sent(1)
    );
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
    assert_eq!(harness.nodes[&3].node.log(), []);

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
    let group = "239.0.0.1:19100".parse().unwrap();
    for multicast_group in [None, Some(group)] {
        let mut harness = Harness::with_voters(&NODE_IDS, multicast_group);
        harness.elect_one().unwrap();
        harness.propose(1, b"durable").unwrap();
        harness.drain().unwrap();
        let before = harness.nodes[&2].storage.recovered_state().unwrap();

        harness.restart(2);

        let restarted = &harness.nodes[&2];
        assert_eq!(restarted.multicast_group, multicast_group);
        assert_eq!(restarted.node.hard_state(), before.hard_state);
        assert_eq!(restarted.node.log(), before.log);
        assert_eq!(restarted.node.durable_index(), 1);
        assert_eq!(restarted.node.commit_index(), 0);
        harness.heartbeat(1).unwrap();
        harness.drain().unwrap();
        assert_eq!(harness.nodes[&2].node.commit_index(), 1);
        assert_eq!(harness.nodes[&2].node.applied_index(), 1);
        harness.propose(1, b"after restart").unwrap();
        harness.drain().unwrap();
        assert_eq!(
            harness.nodes[&2].node.log()[1].command,
            b"after restart".as_slice()
        );
        assert_eq!(harness.nodes[&2].node.applied_index(), 2);
    }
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
    let node = Node::recover(1, [2, 3], storage.inner.recovered_state().unwrap()).unwrap();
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
    assert_eq!(network.pending(), [] as [PendingDatagram; 0]);
    assert_eq!(
        runtime.storage.inner.recovered_state().unwrap().hard_state,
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
    assert_eq!(network.pending(), [] as [PendingDatagram; 0]);
    assert_eq!(runtime.node.durable_index(), 0);
    assert_eq!(runtime.node.log().len(), 1);
}

fn send_simulated_frame(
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
        SendProgress::Sent(1)
    );
    let packet = network
        .pending()
        .into_iter()
        .find(|packet| packet.destination == follower)
        .unwrap();
    network.deliver(packet.id).unwrap();
}

fn recovered_disk_voter(last: LogIndex) -> (tempfile::TempDir, FileStorage, Node, Vec<Entry>) {
    let directory = tempfile::tempdir().unwrap();
    let config = Config {
        segment_bytes: 16 * 1024,
        ..Config::default()
    };
    let mut storage = FileStorage::open(directory.path(), config).unwrap();
    storage
        .persist_hard_state(HardState {
            current_term: 1,
            voted_for: None,
        })
        .unwrap();
    let entries: Vec<_> = (1..=last)
        .map(|index| Entry {
            index,
            term: 1,
            command: Bytes::copy_from_slice(&index.to_be_bytes()),
        })
        .collect();
    storage.append_log(&entries).unwrap();
    storage.sync_log().unwrap();
    drop(storage);

    let (storage, node) = FileStorage::open_node(directory.path(), config, 1, [2, 3]).unwrap();
    (directory, storage, node, entries)
}

#[test]
fn blocked_archived_replay_allows_a_durable_vote_before_application_resumes() {
    let (_directory, storage, node, entries) = recovered_disk_voter(1025);
    let mut read = storage.retained_reader();
    let (started, reading) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let timeout = Duration::from_secs(5);
    let network = SimulatedNetwork::default();
    let local = "127.0.0.1:19201".parse().unwrap();
    let peer_address = "127.0.0.1:19202".parse().unwrap();
    let mut peer = network.bind(peer_address).unwrap();
    let mut runtime = Runtime::new(
        node,
        network.bind(local).unwrap(),
        storage,
        BTreeMap::from([(2, peer_address), (3, "127.0.0.1:19203".parse().unwrap())]),
        runtime_config(),
        Telemetry::default(),
    )
    .unwrap()
    .with_history_reads(move |range| {
        started.send(range.clone()).unwrap();
        resume.recv_timeout(timeout).unwrap();
        let batch = read(range)?;
        assert_eq!(batch.1, entries[..1024]);
        Ok::<_, skiff_storage::Error>(batch)
    })
    .unwrap();

    let heartbeat = protocol::encode(&Message::AppendEntries {
        term: 1,
        prev_log_index: 1025,
        prev_log_term: 1,
        leader_commit: 1025,
        entry: None,
    })
    .unwrap();
    send_simulated_frame(&network, &mut peer, local, &heartbeat);
    runtime.receive().unwrap();
    assert_eq!(reading.recv_timeout(timeout).unwrap(), 1..1025);
    assert_eq!(runtime.node.commit_index(), 1025);
    assert_eq!(runtime.application.applied_index(), 0);

    let election_generation = runtime.timers.election_generation;
    send_simulated_frame(&network, &mut peer, local, &heartbeat);
    runtime.receive().unwrap();
    assert_eq!(runtime.timers.election_generation, election_generation + 1);

    let vote = protocol::encode(&Message::RequestVote {
        term: 2,
        last_log_index: 1025,
        last_log_term: 1,
    })
    .unwrap();
    send_simulated_frame(&network, &mut peer, local, &vote);
    runtime.receive().unwrap();
    assert_eq!(runtime.storage.hard_state().voted_for, Some(2));
    assert!(network.pending().iter().any(|packet| {
        protocol::decode(packet.bytes.clone()).unwrap()
            == Message::VoteResponse {
                term: 2,
                granted: true,
            }
    }));
    assert!(runtime.replay_in_flight());
    assert_eq!(runtime.node.applied_index(), 0);

    release.send(()).unwrap();
    let deadline = std::time::Instant::now() + timeout;
    while runtime.replay_in_flight() {
        runtime.poll_history().unwrap();
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
    }
    assert_eq!(runtime.application.applied_index(), 1024);
    runtime.deliver(Event::ResumeApplication).unwrap();
    assert_eq!(runtime.application.applied_index(), 1025);
}

#[test]
fn cold_follower_prefix_checks_allow_votes_and_fence_suffix_replacement() {
    let (_directory, storage, node, log) = recovered_disk_voter(8);
    let mut read = storage.retained_reader();
    let (started, reading) = mpsc::channel();
    let mut started = Some(started);
    let (release, resume) = mpsc::channel();
    let timeout = Duration::from_secs(5);
    let network = SimulatedNetwork::default();
    let local = "127.0.0.1:19201".parse().unwrap();
    let peer_address = "127.0.0.1:19202".parse().unwrap();
    let mut peer = network.bind(peer_address).unwrap();
    let mut runtime = Runtime::new(
        node.with_cold_append_reads(1500.try_into().unwrap()),
        network.bind(local).unwrap(),
        storage,
        BTreeMap::from([(2, peer_address), (3, "127.0.0.1:19203".parse().unwrap())]),
        runtime_config(),
        Telemetry::default(),
    )
    .unwrap()
    .with_history_reads(move |range| {
        assert_eq!(range, 1..3);
        if let Some(started) = started.take() {
            started.send(()).unwrap();
            resume.recv_timeout(timeout).unwrap();
        }
        read(range)
    })
    .unwrap();

    let append = |entry: Entry| Message::AppendEntries {
        term: entry.term,
        prev_log_index: 1,
        prev_log_term: 1,
        leader_commit: 0,
        entry: Some(entry),
    };
    let mut receive = |runtime: &mut Runtime<_, _>, message| {
        send_simulated_frame(
            &network,
            &mut peer,
            local,
            &protocol::encode(&message).unwrap(),
        );
        runtime.receive().unwrap();
    };
    receive(&mut runtime, append(log[1].clone()));
    reading.recv_timeout(timeout).unwrap();
    assert_eq!(network.pending(), [] as [PendingDatagram; 0]);

    for message in [
        Message::AppendEntries {
            term: 1,
            prev_log_index: 8,
            prev_log_term: 1,
            leader_commit: 0,
            entry: None,
        },
        Message::RequestVote {
            term: 2,
            last_log_index: 8,
            last_log_term: 1,
        },
    ] {
        receive(&mut runtime, message);
    }
    assert_eq!(runtime.storage.hard_state().voted_for, Some(2));
    let replies = network.pending();
    let ack = |term, match_index| Message::AppendResponse {
        term,
        accepted: true,
        match_index,
        retry_index: match_index + 1,
    };
    let decode = |packet: &PendingDatagram| protocol::decode(packet.bytes.clone()).unwrap();
    assert!(replies.iter().map(decode).eq([
        ack(1, 8),
        Message::VoteResponse {
            term: 2,
            granted: true
        }
    ]));

    release.send(()).unwrap();
    finish_prefix_read(&mut runtime);
    assert_eq!(network.pending(), replies);
    assert_eq!(runtime.storage.durable_index(), 8);

    let replacement = Entry {
        index: 2,
        term: 2,
        command: Bytes::from_static(b"replacement"),
    };
    receive(&mut runtime, append(replacement.clone()));
    assert_eq!(network.pending(), replies);
    finish_prefix_read(&mut runtime);
    assert_eq!(
        runtime.storage.entries(1..3).unwrap(),
        [log[0].clone(), replacement]
    );
    assert_eq!(runtime.node.durable_index(), 2);
    assert_eq!(runtime.node.take_history_read_stats().pages_loaded, 0);
    assert_eq!(network.pending().last().map(decode), Some(ack(2, 2)));
}

fn finish_prefix_read(runtime: &mut Runtime<SimulatedTransport, FileStorage>) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while runtime.node.prefix_read_pending() {
        runtime.poll_history().unwrap();
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
    }
}

#[test]
fn an_archived_range_can_finish_with_a_hot_entry_before_sync() {
    let (_directory, storage, node, _) = recovered_disk_voter(8);
    let mut read = storage.retained_reader();
    let network = SimulatedNetwork::default();
    let peer = "127.0.0.1:19202".parse().unwrap();
    let mut runtime = Runtime::new(
        node,
        network.bind("127.0.0.1:19201".parse().unwrap()).unwrap(),
        storage,
        BTreeMap::from([(2, peer), (3, "127.0.0.1:19203".parse().unwrap())]),
        runtime_config(),
        Telemetry::default(),
    )
    .unwrap()
    .with_history_reads(move |range| {
        assert_eq!(range, 3..9, "only the durable portion comes from disk");
        read(range)
    })
    .unwrap();
    runtime.deliver(Event::Campaign).unwrap();
    runtime
        .deliver(Event::Received {
            from: 2,
            message: Message::VoteResponse {
                term: 2,
                granted: true,
            },
        })
        .unwrap();
    let (revision, entry) = runtime
        .node
        .propose(Bytes::from_static(b"unsynced"))
        .unwrap();
    let entry = entry.clone();
    runtime
        .execute_effects(
            [skiff_core::Effect::SendAppend(skiff_core::AppendRange {
                route: skiff_core::AppendRoute::Peer(2),
                term: 2,
                revision,
                leader_commit: 0,
                after: 3,
                through: entry.index,
                previous_term: None,
            })]
            .into(),
        )
        .unwrap();
    runtime.start_cold_repair().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while runtime.history.as_ref().unwrap().in_flight() {
        runtime.poll_history().unwrap();
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
    }
    let entries: Vec<_> = network
        .pending()
        .into_iter()
        .filter(|packet| packet.destination == peer)
        .flat_map(|packet| {
            let (first, tail) = protocol::decode_packet(packet.bytes).unwrap();
            std::iter::once(first).chain(tail)
        })
        .filter_map(|message| appended_entry(&message).cloned())
        .collect();
    assert!(entries.iter().map(|entry| entry.index).eq(4..=9));
    assert_eq!(entries.last(), Some(&entry));
    assert_eq!(runtime.storage.durable_index(), 8);
}

#[test]
fn cold_repair_leaves_control_live_and_discards_a_result_after_step_down() {
    let (_directory, storage, node, log) = recovered_disk_voter(8);
    let mut read = storage.retained_reader();
    let (started, reading) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let timeout = Duration::from_secs(5);
    let network = SimulatedNetwork::default();
    let local = "127.0.0.1:19201".parse().unwrap();
    let peer = "127.0.0.1:19202".parse().unwrap();
    let other = "127.0.0.1:19203".parse().unwrap();
    let mut runtime = Runtime::new(
        node.with_cold_append_reads(1500.try_into().unwrap()),
        network.bind(local).unwrap(),
        storage,
        BTreeMap::from([(2, peer), (3, other)]),
        runtime_config(),
        Telemetry::default(),
    )
    .unwrap()
    .with_history_reads(move |range| {
        started.send(range.clone()).unwrap();
        resume.recv_timeout(timeout).unwrap();
        read(range)
    })
    .unwrap();
    let receive = |runtime: &mut Runtime<_, _>, message| {
        runtime
            .deliver(Event::Received { from: 2, message })
            .unwrap();
    };
    runtime.deliver(Event::Campaign).unwrap();
    receive(
        &mut runtime,
        Message::VoteResponse {
            term: 2,
            granted: true,
        },
    );
    receive(
        &mut runtime,
        Message::AppendResponse {
            term: 2,
            accepted: false,
            match_index: 0,
            retry_index: 4,
        },
    );
    runtime.start_cold_repair().unwrap();
    assert_eq!(reading.recv_timeout(timeout).unwrap(), 3..5);
    runtime.deliver(Event::HeartbeatTimeout).unwrap();
    assert!(network.pending().into_iter().any(|packet| {
        packet.destination == other
            && matches!(
                protocol::decode(packet.bytes).unwrap(),
                Message::AppendEntries {
                    term: 2,
                    entry: None,
                    ..
                }
            )
    }));
    assert_eq!(runtime.node.take_history_read_stats().pages_loaded, 0);

    for step_down in [false, true] {
        if step_down {
            runtime.start_cold_repair().unwrap();
            assert_eq!(reading.recv_timeout(timeout).unwrap(), 3..5);
            receive(
                &mut runtime,
                Message::AppendResponse {
                    term: 3,
                    accepted: false,
                    match_index: 0,
                    retry_index: 1,
                },
            );
            assert_eq!(runtime.node.role(), Role::Follower);
        }
        release.send(()).unwrap();
        let deadline = std::time::Instant::now() + timeout;
        while runtime.history.as_ref().unwrap().in_flight() {
            runtime.poll_history().unwrap();
            assert!(std::time::Instant::now() < deadline);
            std::thread::yield_now();
        }
        let mut sent = Vec::new();
        for packet in network.pending() {
            let message = protocol::decode(packet.bytes).unwrap();
            if packet.destination == peer
                && let Some(entry) = appended_entry(&message)
            {
                sent.push(entry.clone());
            }
            network.drop_datagram(packet.id).unwrap();
        }
        if step_down {
            assert_eq!(sent, []);
        } else {
            assert_eq!(sent, log[3..4]);
            runtime.deliver(Event::HeartbeatTimeout).unwrap();
        }
    }
}

#[test]
fn receive_batch_reports_a_receipt_and_resumes_its_tail_after_sync() {
    let network = SimulatedNetwork::default();
    let (mut runtime, started, release) =
        runtime_with_stalled_sync(&network, max_wal_record_bytes() + record_bytes(96));
    let follower = "127.0.0.1:19201".parse().unwrap();
    let mut leader = network.bind(runtime.peers[&2]).unwrap();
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

    let entries = [1, 2, 3].map(|index| appended_entry(&append(index)).unwrap().clone());
    let frame = encode_initial_appends(0, &entries);
    send_simulated_frame(&network, &mut leader, follower, &frame);

    let generation = runtime.timers.election_generation;
    runtime.receive().unwrap();
    started.recv_timeout(timeout).unwrap();
    assert_eq!(runtime.timers.election_generation, generation + 1);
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
    for _ in 0..=RECEIVE_BATCH {
        send_simulated_frame(&network, &mut leader, follower, &next);
    }
    runtime.receive().unwrap();
    runtime.receive().unwrap();
    assert_eq!(runtime.inbound.deferred_appends.len(), RECEIVE_BATCH);
    assert_eq!(runtime.node.log().len(), 2);
    assert_eq!(runtime.node.durable_index(), 0);

    let generation = runtime.timers.election_generation;
    let heartbeat = protocol::encode(&append(0)).unwrap();
    send_simulated_frame(&network, &mut leader, follower, &heartbeat);
    runtime.receive().unwrap();
    assert_eq!(runtime.timers.election_generation, generation + 1);
    assert!(runtime.inbound.appends.is_some());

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
fn blocked_writer_allows_replication_but_bounds_proposals_and_blocks_commit() {
    const GROUP_ENTRIES: usize = 8;
    const QUEUE_ENTRIES: usize = 128;
    let command = Bytes::from_static(b"pending");
    let record = record_bytes(command.len());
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
                    queue_bytes: max_wal_record_bytes() + (QUEUE_ENTRIES - 1) * record,
                    group_bytes: GROUP_ENTRIES * record,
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
        assert!(runtime.submit_proposal(command.clone()).unwrap());
        started.recv_timeout(timeout).unwrap();
        for _ in 1..QUEUE_ENTRIES {
            assert!(runtime.submit_proposal(command.clone()).unwrap());
        }
        assert!(!runtime.submit_proposal(command.clone()).unwrap());
        assert_eq!(runtime.node.log().len(), QUEUE_ENTRIES);
        assert_eq!(runtime.node.durable_index(), 0);

        runtime.deliver(Event::HeartbeatTimeout).unwrap();
        assert!(network.pending().into_iter().any(|datagram| {
            datagram.destination == runtime.peers[&2]
                && appended_entry(&protocol::decode(datagram.bytes).unwrap())
                    .is_some_and(|entry| entry.index == 1)
        }));
        let mut peer = network.bind(runtime.peers[&2]).unwrap();
        let ack = protocol::encode(&Message::AppendResponse {
            term: 1,
            accepted: true,
            match_index: 1,
            retry_index: 2,
        })
        .unwrap();
        let local = "127.0.0.1:19201".parse().unwrap();
        send_simulated_frame(&network, &mut peer, local, &ack);
        runtime.receive().unwrap();
        assert_eq!(runtime.node.peer_match_index(2), Some(1));
        assert_eq!(runtime.node.commit_index(), 0);
        assert_eq!(runtime.node.applied_index(), 0);
        for datagram in network.pending() {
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
            assert_eq!(network.pending(), [] as [PendingDatagram; 0]);
        } else {
            assert!(runtime.poll_storage(timeout).unwrap());
            assert_eq!(runtime.node.durable_index(), 1);
            assert_eq!(runtime.node.applied_index(), 1);
            while runtime.node.durable_index() < QUEUE_ENTRIES as u64 {
                let before = runtime.node.durable_index();
                assert!(runtime.poll_storage(timeout).unwrap());
                let advanced = runtime.node.durable_index() - before;
                assert!((1..=GROUP_ENTRIES as u64).contains(&advanced));
            }
        }
    }
}

fn runtime_with_stalled_sync(
    network: &SimulatedNetwork,
    queue_bytes: usize,
) -> (
    Runtime<SimulatedTransport, Writer>,
    Receiver<()>,
    Sender<()>,
) {
    let inline = failing_runtime(network, false);
    let (sync_started, started) = mpsc::channel();
    let (release, sync_release) = mpsc::channel();
    let storage = FailingStorage {
        first_sync: Some((sync_started, sync_release)),
        ..inline.storage
    };
    let runtime = Runtime::new(
        inline.node,
        inline.transport,
        Writer::spawn(
            storage,
            WriterLimits {
                queue_bytes,
                group_bytes: max_wal_record_bytes(),
            },
            Duration::ZERO,
        )
        .unwrap(),
        inline.peers,
        runtime_config(),
        Telemetry::default(),
    )
    .unwrap();
    (runtime, started, release)
}

#[test]
fn a_vote_waits_behind_a_full_append_queue_without_reserving_record_bytes() {
    let network = SimulatedNetwork::default();
    let (mut runtime, started, release) =
        runtime_with_stalled_sync(&network, max_wal_record_bytes());
    let follower = "127.0.0.1:19201".parse().unwrap();
    let mut peer = network.bind(runtime.peers[&2]).unwrap();
    let timeout = Duration::from_secs(5);
    let append = protocol::encode(&Message::AppendEntries {
        term: 1,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entry: Some(Entry {
            index: 1,
            term: 1,
            command: Bytes::from_static(b"pending"),
        }),
    })
    .unwrap();
    send_simulated_frame(&network, &mut peer, follower, &append);
    runtime.receive().unwrap();
    assert!(runtime.poll_storage(timeout).unwrap());
    runtime.storage.flush().unwrap();
    started.recv_timeout(timeout).unwrap();
    assert_eq!(runtime.storage.blocked_reason(), Some("byte_credit"));

    let request = protocol::encode(&Message::RequestVote {
        term: 2,
        last_log_index: 1,
        last_log_term: 1,
    })
    .unwrap();
    send_simulated_frame(&network, &mut peer, follower, &request);
    runtime.receive().unwrap();
    assert_eq!(runtime.storage.blocked_reason(), Some("barrier"));
    assert_eq!(runtime.node.hard_state().current_term, 1);
    let granted = || {
        network.pending().into_iter().any(|packet| {
            protocol::decode(packet.bytes).unwrap()
                == Message::VoteResponse {
                    term: 2,
                    granted: true,
                }
        })
    };
    assert!(!granted());

    release.send(()).unwrap();
    assert!(runtime.poll_storage(timeout).unwrap());
    assert_eq!(runtime.node.durable_index(), 1);
    assert!(!granted());
    assert!(runtime.poll_storage(timeout).unwrap());
    assert_eq!(runtime.node.hard_state().voted_for, Some(2));
    assert!(granted());
}

#[test]
fn a_new_term_append_replaces_a_full_backlog_without_acknowledging_early() {
    let network = SimulatedNetwork::default();
    let (mut runtime, started, release) =
        runtime_with_stalled_sync(&network, max_wal_record_bytes());
    let follower = "127.0.0.1:19201".parse().unwrap();
    let mut peer = network.bind(runtime.peers[&2]).unwrap();
    let timeout = Duration::from_secs(5);
    let old = [1, 2].map(|index| Entry {
        index,
        term: 1,
        command: Bytes::from_static(b"old term"),
    });
    let frame = encode_initial_appends(0, &old);
    send_simulated_frame(&network, &mut peer, follower, &frame);
    runtime.receive().unwrap();
    assert!(runtime.poll_storage(timeout).unwrap()); // Term 1 is durable; entry 1 is staged.
    runtime.storage.flush().unwrap();
    started.recv_timeout(timeout).unwrap();
    for _ in 0..RECEIVE_BATCH {
        send_simulated_frame(&network, &mut peer, follower, &frame);
    }
    runtime.receive().unwrap();
    assert_eq!(runtime.storage.blocked_reason(), Some("byte_credit"));
    assert_eq!(runtime.inbound.deferred_appends.len(), RECEIVE_BATCH);
    assert!(runtime.inbound.appends.is_some());

    let new = [2, 3].map(|index| Entry {
        index,
        term: 2,
        command: Bytes::from_static(b"new term"),
    });
    let (frame, count) =
        protocol::encode_append_prefix(2, old[0].position(), 0, &new, protocol::MAX_DATAGRAM_BYTES)
            .unwrap();
    assert_eq!(count, 2);
    let mut corrupt = frame.to_vec();
    *corrupt.last_mut().unwrap() ^= 1;
    send_simulated_frame(&network, &mut peer, follower, &corrupt.into());
    runtime.receive().unwrap();
    assert_eq!(runtime.storage.blocked_reason(), Some("byte_credit"));
    assert_eq!(runtime.inbound.deferred_appends.len(), RECEIVE_BATCH);

    send_simulated_frame(&network, &mut peer, follower, &frame);
    runtime.receive().unwrap();
    assert_eq!(runtime.storage.blocked_reason(), Some("barrier"));
    assert_eq!(runtime.node.hard_state().current_term, 1);
    assert_eq!(runtime.node.log(), &old[..1]);
    assert_eq!(runtime.inbound.deferred_appends, []);
    assert!(runtime.inbound.appends.is_some());

    let acknowledged = || {
        network.pending().into_iter().any(|packet| {
            matches!(
                protocol::decode(packet.bytes).unwrap(),
                Message::AppendResponse {
                    term: 2,
                    accepted: true,
                    match_index: 3,
                    ..
                }
            )
        })
    };
    assert!(!acknowledged());
    release.send(()).unwrap();
    assert!(runtime.poll_storage(timeout).unwrap()); // Entry 1 syncs before the term write.
    assert_eq!(runtime.node.hard_state().current_term, 1);
    assert!(runtime.poll_storage(timeout).unwrap());
    assert_eq!(runtime.node.hard_state().current_term, 2);
    assert_eq!(runtime.node.durable_index(), 1);
    assert!(!acknowledged());
    for index in 2..=3 {
        assert!(runtime.poll_storage(timeout).unwrap());
        assert_eq!(runtime.node.durable_index(), index);
        runtime.receive().unwrap();
    }
    assert_eq!(&runtime.node.log()[1..], &new);
    assert!(acknowledged());
}

#[derive(Debug, Eq, PartialEq)]
struct InjectedApplicationError;

impl fmt::Display for InjectedApplicationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("injected apply failure")
    }
}

impl std::error::Error for InjectedApplicationError {}

struct FailingApplication {
    attempts: usize,
}

impl Application for FailingApplication {
    type Error = InjectedApplicationError;
    type SnapshotState = ();

    fn accepts(&mut self, command: &[u8]) -> bool {
        command != b"invalid-append"
    }

    fn apply(&mut self, _entries: &[Entry]) -> Result<LogIndex, Self::Error> {
        self.attempts += 1;
        Err(InjectedApplicationError)
    }
}

#[test]
fn an_invalid_command_stops_the_append_range_at_its_predecessor() {
    let network = SimulatedNetwork::default();
    let local = "127.0.0.1:19302".parse().unwrap();
    let remote = "127.0.0.1:19301".parse().unwrap();
    let mut peer = network.bind(remote).unwrap();
    let mut runtime = Runtime::with_application(
        Node::new(2, [1]).unwrap(),
        network.bind(local).unwrap(),
        MemoryStorage::default(),
        BTreeMap::from([(1, remote)]),
        runtime_config(),
        Telemetry::default(),
        FailingApplication { attempts: 0 },
    )
    .unwrap();
    let make_entry = |index, command| Entry {
        index,
        term: 1,
        command: Bytes::from_static(command),
    };
    let first = make_entry(1, b"first");
    let third = make_entry(3, b"third");
    let frame = encode_initial_appends(
        0,
        &[
            first.clone(),
            make_entry(2, b"invalid-append"),
            third.clone(),
        ],
    );
    runtime
        .deliver(Event::Received {
            from: 1,
            message: Message::AppendEntries {
                term: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                leader_commit: 0,
                entry: None,
            },
        })
        .unwrap();
    send_simulated_frame(&network, &mut peer, local, &frame);
    runtime.receive().unwrap();
    assert_eq!(
        runtime.storage.recovered_state().unwrap().log.as_slice(),
        std::slice::from_ref(&first)
    );

    let second = make_entry(2, b"second");
    let frame = protocol::encode(&Message::AppendEntries {
        term: 1,
        prev_log_index: 1,
        prev_log_term: 1,
        leader_commit: 0,
        entry: Some(second.clone()),
    })
    .unwrap();
    send_simulated_frame(&network, &mut peer, local, &frame);
    runtime.receive().unwrap();
    assert_eq!(
        runtime.storage.recovered_state().unwrap().log,
        [first, second, third]
    );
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

    assert!(
        std::error::Error::source(&error)
            .unwrap()
            .is::<InjectedApplicationError>()
    );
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
