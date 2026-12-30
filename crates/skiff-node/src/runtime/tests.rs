use std::collections::{BTreeMap, VecDeque};
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use skiff_core::{
    AppendRange, AppendRoute, Effect, Entry, Event, HardState, LogRevision, Message, Node,
    RecoveredState, Write,
};
use skiff_storage::MemoryStorage;
use skiff_transport::protocol::{self, MAX_DATAGRAM_BYTES};
use skiff_transport::{
    Datagram, DatagramTransport, Error as TransportError, Frame, ReceivedDatagram, SendProgress,
    SimulatedNetwork, UdpTransport,
};

use super::{
    Persistence, Runtime, RuntimeConfig, RuntimeError,
    outbound::{CONTROL_RESERVE, MAX_OUTBOUND_BYTES, Outbound, OutboundKind, SEND_BATCH},
    persistence::Completion,
};
use crate::telemetry::Telemetry;

const BLOCKED: PartialThenBlockedTransport = PartialThenBlockedTransport {
    dropped_prefix: 0,
    sent_prefix: 0,
};
const TEST_CONFIG: RuntimeConfig = RuntimeConfig {
    election_timeout: (Duration::from_millis(100), Duration::from_millis(200)),
    heartbeat_interval: Duration::from_millis(25),
    multicast_group: None,
    append_frame_bytes: MAX_DATAGRAM_BYTES,
    busy_poll: false,
};

struct PartialThenBlockedTransport {
    dropped_prefix: usize,
    sent_prefix: usize,
}

impl DatagramTransport for PartialThenBlockedTransport {
    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<SendProgress, TransportError> {
        assert!(datagrams.len() <= SEND_BATCH);
        if self.dropped_prefix != 0 {
            let dropped = self.dropped_prefix.min(datagrams.len());
            self.dropped_prefix -= dropped;
            return Ok(SendProgress::Dropped(dropped));
        }
        if self.sent_prefix == 0 {
            return Err(TransportError::WouldBlock);
        }
        let sent = self.sent_prefix.min(datagrams.len());
        self.sent_prefix -= sent;
        Ok(SendProgress::Sent(sent))
    }

    fn try_receive(
        &mut self,
        _max_datagrams: usize,
        received: &mut VecDeque<ReceivedDatagram>,
    ) -> Result<usize, TransportError> {
        received.clear();
        Ok(0)
    }
}

fn runtime<T: DatagramTransport>(transport: T) -> Runtime<T, MemoryStorage> {
    let storage = MemoryStorage::default();
    let node = Node::recover(1, [2], storage.recovered_state().unwrap()).unwrap();
    Runtime::new(
        node,
        transport,
        storage,
        BTreeMap::from([(2, "127.0.0.1:9102".parse().unwrap())]),
        TEST_CONFIG,
        Telemetry::default(),
    )
    .unwrap()
}

#[test]
fn busy_poll_never_blocks_on_storage_when_the_socket_is_empty() {
    struct NonblockingStorage;

    impl Persistence for NonblockingStorage {
        fn submit(&mut self, _write: Write) -> Result<Option<Completion>, RuntimeError> {
            Ok(None)
        }

        fn append(
            &mut self,
            _revision: LogRevision,
            _entries: &[Entry],
        ) -> Result<Option<Completion>, RuntimeError> {
            Ok(None)
        }

        fn poll(&mut self, timeout: Duration) -> Result<Option<Completion>, RuntimeError> {
            assert!(timeout.is_zero());
            Ok(None)
        }
    }

    let mut runtime = Runtime::new(
        Node::new(1, [2]).unwrap(),
        BLOCKED,
        NonblockingStorage,
        BTreeMap::from([(2, "127.0.0.1:9102".parse().unwrap())]),
        RuntimeConfig {
            election_timeout: (Duration::from_secs(1), Duration::from_secs(2)),
            heartbeat_interval: Duration::from_millis(100),
            busy_poll: true,
            ..TEST_CONFIG
        },
        Telemetry::default(),
    )
    .unwrap();
    runtime
        .turn(&AtomicBool::new(false), &mut Instant::now())
        .unwrap();
}

#[test]
fn executes_persistence_and_send_effects_through_shared_interfaces() {
    let network = SimulatedNetwork::default();
    let local_address = "127.0.0.1:9101".parse().unwrap();
    let peer_address = "127.0.0.1:9102".parse().unwrap();
    let local = network.bind(local_address).unwrap();
    let _peer = network.bind(peer_address).unwrap();
    let storage = MemoryStorage::default();
    let node = Node::recover(1, [2], storage.recovered_state().unwrap()).unwrap();
    let mut runtime = Runtime::new(
        node,
        local,
        storage,
        BTreeMap::from([(2, peer_address)]),
        TEST_CONFIG,
        Telemetry::default(),
    )
    .unwrap();

    runtime.deliver(Event::ElectionTimeout).unwrap();

    assert_eq!(
        runtime.storage.recovered_state().unwrap().hard_state,
        HardState {
            current_term: 1,
            voted_for: Some(1),
        }
    );
    let pending = network.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].destination, peer_address);
    assert_eq!(
        protocol::decode(pending[0].bytes.clone()).unwrap(),
        Message::RequestVote {
            term: 1,
            last_log_index: 0,
            last_log_term: 0,
        }
    );

    let mut received = VecDeque::new();
    assert_eq!(runtime.transport.try_receive(1, &mut received).unwrap(), 0);
    assert_eq!(received, []);
}

#[test]
fn mismatched_budget_cannot_cast_a_vote() {
    let network = SimulatedNetwork::default();
    let address = "127.0.0.1:9101".parse().unwrap();
    let mut runtime = runtime(network.bind(address).unwrap());
    let mut peer = network.bind("127.0.0.1:9102".parse().unwrap()).unwrap();
    runtime.deliver(Event::ElectionTimeout).unwrap();
    let vote = Message::VoteResponse {
        term: 1,
        granted: true,
    };
    for (budget, expected_leadership) in [(512, false), (MAX_DATAGRAM_BYTES, true)] {
        let frame = protocol::encode_with_frame_limit(&vote, budget).unwrap();
        peer.try_send(&[Datagram {
            destination: address,
            bytes: &frame,
        }])
        .unwrap();
        let packet = network
            .pending()
            .into_iter()
            .find(|packet| packet.destination == address)
            .unwrap();
        network.deliver(packet.id).unwrap();
        runtime.receive().unwrap();
        assert_eq!(
            runtime.node.role() == skiff_core::Role::Leader,
            expected_leadership
        );
    }
}

#[test]
fn outbound_queue_charges_payload_and_metadata_while_transport_blocks() {
    let destination: SocketAddr = "127.0.0.1:9102".parse().unwrap();
    for size in [1, MAX_DATAGRAM_BYTES] {
        let mut runtime = runtime(BLOCKED);
        let fits = (MAX_OUTBOUND_BYTES - CONTROL_RESERVE) / Outbound::queued_bytes(size, 1);
        let frame: Frame = vec![0; size].into();
        for _ in 0..fits {
            runtime
                .enqueue_packet(destination, frame.clone(), OutboundKind::Append, None)
                .unwrap();
        }
        runtime.flush_outbound().unwrap();
        assert_eq!(runtime.outbound.frames.len(), fits);
        assert_eq!(runtime.outbound.bytes, fits * size);
        runtime
            .enqueue_packet(destination, frame, OutboundKind::Append, None)
            .unwrap();
        assert_eq!(runtime.outbound.frames.len(), fits);
    }
}

#[test]
fn saturated_data_queue_reserves_space_and_hands_control_off_first() {
    let destination = "127.0.0.1:9102".parse().unwrap();
    let mut runtime = runtime(BLOCKED);
    let frame: Frame = vec![0; MAX_DATAGRAM_BYTES].into();
    let bulk = (MAX_OUTBOUND_BYTES - CONTROL_RESERVE) / Outbound::queued_bytes(frame.len(), 1);
    for _ in 0..=bulk {
        runtime
            .enqueue_packet(destination, frame.clone(), OutboundKind::Append, None)
            .unwrap();
    }
    assert_eq!(runtime.outbound.frames.len(), bulk);
    for _ in 0..SEND_BATCH {
        runtime
            .enqueue_packet(destination, frame.clone(), OutboundKind::Control, None)
            .unwrap();
    }
    runtime.transport.sent_prefix = SEND_BATCH;
    runtime.flush_outbound().unwrap();
    assert_eq!(runtime.outbound.urgent, 0);
    assert_eq!(runtime.outbound.frames.len(), bulk);
    assert_eq!(runtime.outbound.bytes, bulk * frame.len());
}

#[test]
fn partial_send_removes_only_sent_datagram_bytes() {
    let destination: SocketAddr = "127.0.0.1:9102".parse().unwrap();
    let mut runtime = runtime(PartialThenBlockedTransport {
        dropped_prefix: 0,
        sent_prefix: SEND_BATCH + 2,
    });
    for size in std::iter::repeat_n(1, SEND_BATCH).chain([10, 20, 30]) {
        runtime
            .enqueue_packet(
                destination,
                vec![0; size].into(),
                OutboundKind::Append,
                None,
            )
            .unwrap();
    }

    runtime.flush_outbound().unwrap();

    assert_eq!(runtime.outbound.frames.len(), 1);
    assert_eq!(runtime.outbound.bytes, 30);
}

#[test]
fn a_dropped_prefix_does_not_stop_the_rest_of_a_send_batch() {
    let mut runtime = runtime(PartialThenBlockedTransport {
        dropped_prefix: 1,
        sent_prefix: 1,
    });
    for (port, size) in [(9101, 10), (9102, 20), (9102, 30)] {
        runtime
            .enqueue_packet(
                SocketAddr::from(([127, 0, 0, 1], port)),
                vec![0; size].into(),
                OutboundKind::Append,
                None,
            )
            .unwrap();
    }
    runtime.flush_outbound().unwrap();
    assert_eq!(runtime.outbound.frames.len(), 1);
    assert_eq!(runtime.outbound.bytes, 30);
}

#[test]
fn an_mtu_error_does_not_stop_outbound_progress() {
    let local = "127.0.0.1:0";
    let healthy = UdpSocket::bind(local).unwrap();
    healthy
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let mut runtime = runtime(UdpTransport::bind(local.parse().unwrap()).unwrap());
    for (destination, bytes) in [
        (
            "127.0.0.1:9102".parse().unwrap(),
            Frame::from(vec![0; 65_536]),
        ),
        (
            healthy.local_addr().unwrap(),
            Frame::from_static(b"healthy"),
        ),
    ] {
        runtime
            .enqueue_packet(destination, bytes, OutboundKind::Append, None)
            .unwrap();
    }
    runtime.flush_outbound().unwrap();
    let mut reply = [0; 7];
    assert_eq!(healthy.recv(&mut reply).unwrap(), reply.len());
    assert_eq!(&reply, b"healthy");
    assert!(runtime.outbound.frames.is_empty());
}

#[test]
fn heartbeats_coalesce_without_displacing_other_control_or_data() {
    let destination = "127.0.0.1:9102".parse().unwrap();
    let mut runtime = runtime(BLOCKED);
    for (value, kind) in [
        (1, OutboundKind::Heartbeat),
        (2, OutboundKind::Control),
        (3, OutboundKind::Heartbeat),
        (4, OutboundKind::Append),
    ] {
        runtime
            .enqueue_packet(destination, vec![value].into(), kind, None)
            .unwrap();
    }
    assert_eq!(runtime.outbound.urgent, 2);
    assert!(
        runtime
            .outbound
            .frames
            .iter()
            .map(|packet| packet.frame.as_ref()[0])
            .eq([3, 2, 4])
    );
}

#[test]
fn draining_saved_receive_work_requests_one_more_socket_poll() {
    let mut runtime = runtime(BLOCKED);
    runtime.inbound.datagrams.push_back(ReceivedDatagram {
        source: "127.0.0.1:9102".parse().unwrap(),
        bytes: vec![0].into(),
    });
    assert!(runtime.receive().unwrap());
    assert!(!runtime.receive().unwrap());
}

fn fanout_runtime(
    multicast_group: Option<SocketAddr>,
) -> Runtime<PartialThenBlockedTransport, MemoryStorage> {
    let storage = MemoryStorage::default();
    let peers = BTreeMap::from([
        (2, "192.0.2.2:9100".parse().unwrap()),
        (3, "192.0.2.3:9100".parse().unwrap()),
        (4, "192.0.2.4:9100".parse().unwrap()),
    ]);
    let mut node = Node::recover(
        1,
        peers.keys().copied(),
        RecoveredState {
            hard_state: HardState {
                current_term: 1,
                voted_for: None,
            },
            log: Vec::new(),
        },
    )
    .unwrap();
    node.step(Event::Campaign);
    node.step(Event::HardStatePersisted(HardState {
        current_term: 2,
        voted_for: Some(1),
    }));
    for from in [2, 3] {
        node.step(Event::Received {
            from,
            message: Message::VoteResponse {
                term: 2,
                granted: true,
            },
        });
    }
    for _ in 0..50 {
        node.propose(bytes::Bytes::from_static(&[0; 32])).unwrap();
    }
    Runtime::new(
        node,
        BLOCKED,
        storage,
        peers,
        RuntimeConfig {
            multicast_group,
            ..TEST_CONFIG
        },
        Telemetry::default(),
    )
    .unwrap()
}

fn append(index: u64) -> Message {
    Message::AppendEntries {
        term: 2,
        prev_log_index: index.saturating_sub(1),
        prev_log_term: if index > 1 { 2 } else { 0 },
        leader_commit: 0,
        entry: Some(Entry {
            index,
            term: 2,
            command: bytes::Bytes::from_static(&[0; 32]),
        }),
    }
}

fn append_range(route: AppendRoute, after: u64, through: u64) -> Effect {
    Effect::SendAppend(AppendRange {
        route,
        term: 2,
        revision: LogRevision::INITIAL,
        leader_commit: 0,
        after,
        through,
        previous_term: Some(if after == 0 { 0 } else { 2 }),
    })
}

#[test]
fn udp_unicast_aligned_append_queues_one_datagram_per_peer() {
    let mut runtime = fanout_runtime(None);
    runtime
        .execute_effects(
            [2, 3, 4]
                .map(|peer| append_range(AppendRoute::Peer(peer), 0, 1))
                .into(),
        )
        .unwrap();

    assert_eq!(runtime.outbound.frames.len(), 3);
    assert!(
        runtime
            .outbound
            .frames
            .iter()
            .zip(runtime.peers.values())
            .all(|(item, peer)| {
                item.destination == *peer && protocol::decode(item.frame.clone()).is_ok()
            })
    );
    let frames = runtime
        .outbound
        .frames
        .iter()
        .map(|item| item.frame.as_ref().as_ptr())
        .collect::<Vec<_>>();
    assert!(frames.windows(2).all(|pair| pair[0] == pair[1]));
}

#[test]
fn contiguous_appends_share_packets_without_dropping_entries() {
    let mut runtime = fanout_runtime(None);
    let effects = [2, 3, 4]
        .map(|peer| append_range(AppendRoute::Peer(peer), 0, 50))
        .into();
    runtime.execute_effects(effects).unwrap();

    assert_eq!(runtime.outbound.frames.len(), 6);
    for (packet, count) in runtime.outbound.frames.iter().zip([41, 41, 41, 9, 9, 9]) {
        assert_eq!(
            protocol::decode_packet(packet.frame.clone())
                .unwrap()
                .1
                .len(),
            count - 1
        );
    }
}

#[test]
fn udp_multicast_live_append_queues_one_group_datagram_for_all_peers() {
    let group = "239.192.0.1:9100".parse().unwrap();
    let mut runtime = fanout_runtime(Some(group));

    runtime
        .execute_effects(VecDeque::from([append_range(
            AppendRoute::MulticastLive,
            0,
            1,
        )]))
        .unwrap();

    assert_eq!(runtime.outbound.frames.len(), 1);
    let item = runtime.outbound.frames.front().unwrap();
    assert_eq!(item.destination, group);
    assert_eq!(protocol::decode(item.frame.clone()).unwrap(), append(1));
}

#[test]
fn udp_multicast_routes_shared_and_directed_gap_repairs() {
    let group = "239.192.0.1:9100".parse().unwrap();
    let mut runtime = fanout_runtime(Some(group));
    runtime
        .execute_effects(VecDeque::from([
            append_range(AppendRoute::GapRepair(None), 0, 1),
            append_range(AppendRoute::GapRepair(Some(2)), 1, 2),
        ]))
        .unwrap();
    assert_eq!(runtime.outbound.frames.len(), 2);
    let repair = runtime.outbound.frames.front().unwrap();
    assert_eq!(repair.destination, group);
    assert!(repair.kind == OutboundKind::GapRepair);
    assert_eq!(protocol::decode(repair.frame.clone()).unwrap(), append(1));
    assert!(repair.append_range.is_some());
    let directed = &runtime.outbound.frames[1];
    assert_eq!(directed.destination, runtime.peers[&2]);
    assert!(directed.kind == OutboundKind::GapRepair);
    assert_eq!(protocol::decode(directed.frame.clone()).unwrap(), append(2));
    assert!(directed.append_range.is_some());
}

#[test]
fn udp_multicast_keeps_election_messages_unicast() {
    let group = "239.192.0.1:9100".parse().unwrap();
    let vote = Message::RequestVote {
        term: 2,
        last_log_index: 0,
        last_log_term: 0,
    };
    let frame = protocol::encode(&vote).unwrap();
    let mut runtime = fanout_runtime(Some(group));

    runtime
        .execute_effects(
            [2, 3, 4]
                .into_iter()
                .map(|recipient| Effect::Send {
                    recipient,
                    message: vote.clone(),
                })
                .collect(),
        )
        .unwrap();

    assert_eq!(runtime.outbound.frames.len(), 3);
    assert!(
        runtime
            .outbound
            .frames
            .iter()
            .all(|item| !item.destination.ip().is_multicast())
    );
    assert!(
        runtime
            .outbound
            .frames
            .iter()
            .all(|item| item.frame == frame)
    );
}
