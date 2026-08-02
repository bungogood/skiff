use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use skiff_core::{Effect, Entry, Event, LogIndex, Node, NodeId, Role, Timer};
use skiff_storage::Storage;
use skiff_transport::protocol::{self, MAX_COMMAND_BYTES, MAX_DATAGRAM_BYTES};
use skiff_transport::{Datagram, DatagramTransport, Error as TransportError, Frame};

use crate::telemetry::Telemetry;

const RECEIVE_BATCH: usize = 64;
const MAX_OUTBOUND_DATAGRAMS: usize = 1024;
const MAX_OUTBOUND_BYTES: usize = 1024 * 1024;
const IDLE_SLEEP: Duration = Duration::from_millis(1);

#[derive(Debug)]
pub(crate) struct RuntimeError(String);

impl RuntimeError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for RuntimeError {}

/// Minimal state-machine boundary until commands acquire application semantics.
#[derive(Debug, Default)]
pub(crate) struct ContiguousApplication {
    applied_index: LogIndex,
}

impl ContiguousApplication {
    pub(crate) fn apply(&mut self, entries: &[Entry]) -> Result<LogIndex, RuntimeError> {
        let mut expected = self.applied_index.saturating_add(1);
        for entry in entries {
            if entry.index != expected {
                return Err(RuntimeError::new(format!(
                    "application expected log index {expected}, received {}",
                    entry.index
                )));
            }
            expected = expected
                .checked_add(1)
                .ok_or_else(|| RuntimeError::new("application index overflow"))?;
        }
        let completed = entries
            .last()
            .map_or(self.applied_index, |entry| entry.index);
        self.applied_index = completed;
        Ok(completed)
    }

    pub(crate) fn applied_index(&self) -> LogIndex {
        self.applied_index
    }
}

struct Outbound {
    destination: SocketAddr,
    frame: Frame,
    heartbeat: bool,
}

pub(crate) struct Runtime<T: DatagramTransport, S: Storage> {
    node: Node,
    transport: T,
    storage: S,
    peers: BTreeMap<NodeId, SocketAddr>,
    sources: BTreeMap<SocketAddr, NodeId>,
    application: ContiguousApplication,
    outbound: VecDeque<Outbound>,
    outbound_bytes: usize,
    election_min: Duration,
    election_span_ms: u128,
    heartbeat_interval: Duration,
    election_generation: u64,
    election_deadline: Instant,
    heartbeat_deadline: Instant,
    telemetry: Telemetry,
}

impl<T: DatagramTransport, S: Storage> Runtime<T, S> {
    pub(crate) fn new(
        node: Node,
        transport: T,
        storage: S,
        peers: BTreeMap<NodeId, SocketAddr>,
        election_timeout: (Duration, Duration),
        heartbeat_interval: Duration,
        telemetry: Telemetry,
    ) -> Result<Self, RuntimeError> {
        let (election_min, election_max) = election_timeout;
        if election_min.is_zero()
            || election_min > election_max
            || election_max > Duration::from_secs(60)
            || heartbeat_interval.is_zero()
            || heartbeat_interval >= election_min
        {
            return Err(RuntimeError::new("invalid runtime timer configuration"));
        }
        if peers
            .keys()
            .copied()
            .ne(node.voters().iter().copied().filter(|id| *id != node.id()))
        {
            return Err(RuntimeError::new("runtime peers do not match node voters"));
        }
        let sources = peers
            .iter()
            .map(|(&id, &address)| (address, id))
            .collect::<BTreeMap<_, _>>();
        if sources.len() != peers.len() {
            return Err(RuntimeError::new("peer source addresses must be unique"));
        }

        let now = Instant::now();
        let election_span_ms = (election_max - election_min).as_millis().saturating_add(1);
        let mut runtime = Self {
            node,
            transport,
            storage,
            peers,
            sources,
            application: ContiguousApplication::default(),
            outbound: VecDeque::new(),
            outbound_bytes: 0,
            election_min,
            election_span_ms,
            heartbeat_interval,
            election_generation: 0,
            election_deadline: now,
            heartbeat_deadline: now + heartbeat_interval,
            telemetry,
        };
        runtime.reset_election_timer(now);
        runtime
            .telemetry
            .node_state(&runtime.node, runtime.application.applied_index());
        runtime.telemetry.outbound_queue(0, 0);
        Ok(runtime)
    }

    pub(crate) fn run(
        &mut self,
        duration: Option<Duration>,
        mut proposals: Vec<Bytes>,
    ) -> Result<(), RuntimeError> {
        if let Some((index, proposal)) = proposals
            .iter()
            .enumerate()
            .find(|(_, proposal)| proposal.len() > MAX_COMMAND_BYTES)
        {
            return Err(RuntimeError::new(format!(
                "proposal {} is {} bytes; maximum is {MAX_COMMAND_BYTES} bytes",
                index + 1,
                proposal.len()
            )));
        }
        let started = Instant::now();
        let end = duration
            .map(|duration| {
                started
                    .checked_add(duration)
                    .ok_or_else(|| RuntimeError::new("run duration exceeds the clock range"))
            })
            .transpose()?;
        loop {
            if end.is_some_and(|deadline| Instant::now() >= deadline) {
                if proposals.is_empty() && self.outbound.is_empty() {
                    return Ok(());
                }
                return Err(RuntimeError::new(format!(
                    "timed shutdown with {} pending proposal(s) and {} outbound datagram(s) ({} bytes)",
                    proposals.len(),
                    self.outbound.len(),
                    self.outbound_bytes
                )));
            }

            self.flush_outbound()?;
            self.receive()?;
            let now = Instant::now();
            if self.node.role() == Role::Leader {
                if now >= self.heartbeat_deadline {
                    self.deliver(Event::HeartbeatTimeout)?;
                }
                if !proposals.is_empty() {
                    for proposal in std::mem::take(&mut proposals) {
                        self.deliver(Event::Propose(proposal))?;
                    }
                }
            } else if now >= self.election_deadline {
                self.deliver(Event::ElectionTimeout)?;
            }
            thread::sleep(IDLE_SLEEP);
        }
    }

    pub(crate) fn node(&self) -> &Node {
        &self.node
    }

    pub(crate) fn application(&self) -> &ContiguousApplication {
        &self.application
    }

    fn receive(&mut self) -> Result<(), RuntimeError> {
        let received = match self
            .transport
            .try_receive(RECEIVE_BATCH, MAX_DATAGRAM_BYTES)
        {
            Ok(received) => received,
            Err(TransportError::WouldBlock) => return Ok(()),
            Err(error) => return Err(RuntimeError::new(format!("receive failed: {error}"))),
        };
        for datagram in received {
            if datagram.truncated {
                self.telemetry.malformed_datagram();
                continue;
            }
            let Some(&from) = self.sources.get(&datagram.source) else {
                self.telemetry.unauthenticated_datagram();
                continue;
            };
            let Ok(message) = protocol::decode(datagram.bytes) else {
                self.telemetry.malformed_datagram();
                continue;
            };
            self.telemetry.message_received();
            self.deliver(Event::Received { from, message })?;
        }
        Ok(())
    }

    fn deliver(&mut self, event: Event) -> Result<(), RuntimeError> {
        if matches!(event, Event::Propose(_)) {
            self.telemetry.proposal();
        }
        let mut effects = VecDeque::from(self.node.step(event));
        self.observe_node_state();
        while let Some(effect) = effects.pop_front() {
            match effect {
                Effect::PersistHardState(state) => {
                    let started = Instant::now();
                    self.storage.persist_hard_state(state).map_err(|error| {
                        RuntimeError::new(format!("hard-state persistence failed: {error}"))
                    })?;
                    self.telemetry.hard_state_persisted(started.elapsed());
                    effects.extend(self.node.step(Event::HardStatePersisted(state)));
                    self.observe_node_state();
                }
                Effect::PersistLog(entry) => {
                    let started = Instant::now();
                    self.storage
                        .append_log(std::slice::from_ref(&entry))
                        .map_err(|error| {
                            RuntimeError::new(format!("log append failed: {error}"))
                        })?;
                    let durable = self.storage.sync_log().map_err(|error| {
                        RuntimeError::new(format!("log synchronization failed: {error}"))
                    })?;
                    self.telemetry.log_persisted(started.elapsed(), durable);
                    effects.extend(self.node.step(Event::LogDurable(durable)));
                    self.observe_node_state();
                }
                Effect::Send { recipient, message } => {
                    let destination = self.peers.get(&recipient).copied().ok_or_else(|| {
                        RuntimeError::new(format!("effect targeted unknown peer {recipient}"))
                    })?;
                    let heartbeat = matches!(
                        &message,
                        skiff_core::Message::AppendEntries { entry, .. } if entry.is_none()
                    );
                    let frame = protocol::encode(&message).map_err(|error| {
                        RuntimeError::new(format!("message encoding failed: {error}"))
                    })?;
                    self.enqueue_outbound(destination, frame, heartbeat)?;
                }
                Effect::ResetTimer(Timer::Election) => {
                    self.reset_election_timer(Instant::now());
                }
                Effect::ResetTimer(Timer::Heartbeat) => {
                    self.heartbeat_deadline = Instant::now() + self.heartbeat_interval;
                }
                Effect::Apply(entries) => {
                    let completed = self.application.apply(&entries)?;
                    effects.extend(self.node.step(Event::ApplicationCompleted(completed)));
                    self.observe_node_state();
                }
            }
        }
        self.flush_outbound()
    }

    fn flush_outbound(&mut self) -> Result<(), RuntimeError> {
        while !self.outbound.is_empty() {
            let datagrams = self
                .outbound
                .iter()
                .map(|outbound| Datagram {
                    destination: outbound.destination,
                    bytes: &outbound.frame,
                })
                .collect::<Vec<_>>();
            let sent = match self.transport.try_send(&datagrams) {
                Ok(0) | Err(TransportError::WouldBlock) => return Ok(()),
                Ok(sent) if sent <= datagrams.len() => sent,
                Ok(_) => {
                    return Err(RuntimeError::new(
                        "transport returned an invalid send count",
                    ));
                }
                Err(error) => return Err(RuntimeError::new(format!("send failed: {error}"))),
            };
            let sent_bytes = self
                .outbound
                .iter()
                .take(sent)
                .map(|outbound| outbound.frame.len())
                .sum::<usize>();
            self.outbound.drain(..sent);
            self.outbound_bytes = self
                .outbound_bytes
                .checked_sub(sent_bytes)
                .expect("outbound byte accounting remains consistent");
            self.telemetry.messages_sent(sent);
            self.observe_outbound_queue();
        }
        Ok(())
    }

    fn enqueue_outbound(
        &mut self,
        destination: SocketAddr,
        frame: Frame,
        heartbeat: bool,
    ) -> Result<(), RuntimeError> {
        if heartbeat
            && let Some(existing) = self
                .outbound
                .iter_mut()
                .rev()
                .find(|outbound| outbound.destination == destination)
            && existing.heartbeat
        {
            let next_bytes = self
                .outbound_bytes
                .checked_sub(existing.frame.len())
                .and_then(|total| total.checked_add(frame.len()))
                .ok_or_else(|| RuntimeError::new("outbound byte count overflow"))?;
            if next_bytes > MAX_OUTBOUND_BYTES {
                return Err(RuntimeError::new(format!(
                    "outbound byte limit exceeded: {next_bytes} > {MAX_OUTBOUND_BYTES}"
                )));
            }
            existing.frame = frame;
            self.outbound_bytes = next_bytes;
            self.observe_outbound_queue();
            return Ok(());
        }

        if self.outbound.len() >= MAX_OUTBOUND_DATAGRAMS {
            return Err(RuntimeError::new(format!(
                "outbound datagram limit exceeded: {} >= {MAX_OUTBOUND_DATAGRAMS}",
                self.outbound.len()
            )));
        }
        let next_bytes = self
            .outbound_bytes
            .checked_add(frame.len())
            .ok_or_else(|| RuntimeError::new("outbound byte count overflow"))?;
        if next_bytes > MAX_OUTBOUND_BYTES {
            return Err(RuntimeError::new(format!(
                "outbound byte limit exceeded: {next_bytes} > {MAX_OUTBOUND_BYTES}"
            )));
        }
        self.outbound.push_back(Outbound {
            destination,
            frame,
            heartbeat,
        });
        self.outbound_bytes = next_bytes;
        self.observe_outbound_queue();
        Ok(())
    }

    fn observe_node_state(&self) {
        self.telemetry
            .node_state(&self.node, self.application.applied_index());
    }

    fn observe_outbound_queue(&self) {
        self.telemetry
            .outbound_queue(self.outbound.len(), self.outbound_bytes);
    }

    fn reset_election_timer(&mut self, now: Instant) {
        self.election_generation = self.election_generation.wrapping_add(1);
        let mixed = u64::from(self.node.id())
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .wrapping_add(self.election_generation.wrapping_mul(0xbf58_476d_1ce4_e5b9));
        let jitter_ms = u128::from(mixed) % self.election_span_ms;
        let jitter = Duration::from_millis(u64::try_from(jitter_ms).unwrap_or(u64::MAX));
        self.election_deadline = now + self.election_min + jitter;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::net::SocketAddr;
    use std::time::Duration;

    use skiff_core::{Event, HardState, Message, Node};
    use skiff_storage::{MemoryStorage, Storage};
    use skiff_transport::protocol::{self, MAX_COMMAND_BYTES, MAX_DATAGRAM_BYTES};
    use skiff_transport::{
        Datagram, DatagramTransport, Error as TransportError, ReceivedDatagram, SimulatedNetwork,
    };

    use super::{MAX_OUTBOUND_BYTES, MAX_OUTBOUND_DATAGRAMS, Runtime};
    use crate::telemetry::Telemetry;

    struct WouldBlockTransport;

    impl DatagramTransport for WouldBlockTransport {
        fn try_send(&mut self, _datagrams: &[Datagram<'_>]) -> Result<usize, TransportError> {
            Err(TransportError::WouldBlock)
        }

        fn try_receive(
            &mut self,
            _max_datagrams: usize,
            _max_datagram_bytes: usize,
        ) -> Result<Vec<ReceivedDatagram>, TransportError> {
            Err(TransportError::WouldBlock)
        }
    }

    struct PartialThenBlockedTransport {
        sent_prefix: usize,
    }

    impl DatagramTransport for PartialThenBlockedTransport {
        fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<usize, TransportError> {
            if self.sent_prefix == 0 {
                return Err(TransportError::WouldBlock);
            }
            let sent = self.sent_prefix.min(datagrams.len());
            self.sent_prefix = 0;
            Ok(sent)
        }

        fn try_receive(
            &mut self,
            _max_datagrams: usize,
            _max_datagram_bytes: usize,
        ) -> Result<Vec<ReceivedDatagram>, TransportError> {
            Err(TransportError::WouldBlock)
        }
    }

    fn runtime<T: DatagramTransport>(transport: T) -> Runtime<T, MemoryStorage> {
        let storage = MemoryStorage::default();
        let node = Node::recover(1, [2], storage.recovered_state()).unwrap();
        Runtime::new(
            node,
            transport,
            storage,
            BTreeMap::from([(2, "127.0.0.1:9102".parse().unwrap())]),
            (Duration::from_millis(100), Duration::from_millis(200)),
            Duration::from_millis(25),
            Telemetry::default(),
        )
        .unwrap()
    }

    #[test]
    fn executes_persistence_and_send_effects_through_shared_interfaces() {
        let network = SimulatedNetwork::default();
        let local_address = "127.0.0.1:9101".parse().unwrap();
        let peer_address = "127.0.0.1:9102".parse().unwrap();
        let local = network.bind(local_address).unwrap();
        let _peer = network.bind(peer_address).unwrap();
        let storage = MemoryStorage::default();
        let node = Node::recover(1, [2], storage.recovered_state()).unwrap();
        let mut runtime = Runtime::new(
            node,
            local,
            storage,
            BTreeMap::from([(2, peer_address)]),
            (Duration::from_millis(100), Duration::from_millis(200)),
            Duration::from_millis(25),
            Telemetry::default(),
        )
        .unwrap();

        runtime.deliver(Event::ElectionTimeout).unwrap();

        assert_eq!(
            runtime.storage.recovered_state().hard_state,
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

        // Keep the trait in the test path: the executable and simulator use it identically.
        assert!(matches!(
            runtime.transport.try_receive(1, MAX_DATAGRAM_BYTES),
            Err(skiff_transport::Error::WouldBlock)
        ));
    }

    #[test]
    fn rejects_oversized_proposal_before_mutating_node() {
        let mut runtime = runtime(WouldBlockTransport);

        let error = runtime
            .run(None, vec![vec![0; MAX_COMMAND_BYTES + 1].into()])
            .unwrap_err();

        assert_eq!(runtime.node().hard_state().current_term, 0);
        assert_eq!(
            error.to_string(),
            format!(
                "proposal 1 is {} bytes; maximum is {MAX_COMMAND_BYTES} bytes",
                MAX_COMMAND_BYTES + 1
            )
        );
    }

    #[test]
    fn outbound_queue_enforces_count_and_byte_limits_while_transport_blocks() {
        let destination: SocketAddr = "127.0.0.1:9102".parse().unwrap();
        let mut count_runtime = runtime(WouldBlockTransport);
        for _ in 0..MAX_OUTBOUND_DATAGRAMS {
            count_runtime
                .enqueue_outbound(destination, vec![0].into(), false)
                .unwrap();
        }
        count_runtime.flush_outbound().unwrap();
        assert_eq!(count_runtime.outbound.len(), MAX_OUTBOUND_DATAGRAMS);
        assert_eq!(count_runtime.outbound_bytes, MAX_OUTBOUND_DATAGRAMS);
        assert!(
            count_runtime
                .enqueue_outbound(destination, vec![0].into(), false)
                .unwrap_err()
                .to_string()
                .contains("outbound datagram limit exceeded")
        );

        let mut byte_runtime = runtime(WouldBlockTransport);
        for _ in 0..MAX_OUTBOUND_BYTES / MAX_DATAGRAM_BYTES {
            byte_runtime
                .enqueue_outbound(destination, vec![0; MAX_DATAGRAM_BYTES].into(), false)
                .unwrap();
        }
        byte_runtime.flush_outbound().unwrap();
        let retained_bytes = (MAX_OUTBOUND_BYTES / MAX_DATAGRAM_BYTES) * MAX_DATAGRAM_BYTES;
        assert_eq!(byte_runtime.outbound_bytes, retained_bytes);
        assert!(
            byte_runtime
                .enqueue_outbound(destination, vec![0; MAX_DATAGRAM_BYTES].into(), false)
                .unwrap_err()
                .to_string()
                .contains("outbound byte limit exceeded")
        );
    }

    #[test]
    fn partial_send_removes_only_sent_datagram_bytes() {
        let destination: SocketAddr = "127.0.0.1:9102".parse().unwrap();
        let mut runtime = runtime(PartialThenBlockedTransport { sent_prefix: 2 });
        for size in [10, 20, 30] {
            runtime
                .enqueue_outbound(destination, vec![0; size].into(), false)
                .unwrap();
        }

        runtime.flush_outbound().unwrap();

        assert_eq!(runtime.outbound.len(), 1);
        assert_eq!(runtime.outbound_bytes, 30);
    }

    #[test]
    fn coalesces_only_consecutive_per_recipient_heartbeats() {
        let destination: SocketAddr = "127.0.0.1:9102".parse().unwrap();
        let mut runtime = runtime(WouldBlockTransport);
        runtime
            .enqueue_outbound(destination, vec![1; 64].into(), true)
            .unwrap();
        runtime
            .enqueue_outbound(destination, vec![2; 72].into(), true)
            .unwrap();
        assert_eq!(runtime.outbound.len(), 1);
        assert_eq!(runtime.outbound_bytes, 72);
        assert_eq!(runtime.outbound.front().unwrap().frame.as_ref()[0], 2);

        runtime
            .enqueue_outbound(destination, vec![3; 84].into(), false)
            .unwrap();
        runtime
            .enqueue_outbound(destination, vec![4; 64].into(), true)
            .unwrap();
        runtime
            .enqueue_outbound(destination, vec![5; 64].into(), false)
            .unwrap();

        assert_eq!(runtime.outbound.len(), 4);
        assert_eq!(runtime.outbound_bytes, 72 + 84 + 64 + 64);
    }

    #[test]
    fn timed_run_errors_when_initial_proposal_is_still_pending() {
        let mut runtime = runtime(WouldBlockTransport);

        let error = runtime
            .run(
                Some(Duration::from_millis(2)),
                vec![bytes::Bytes::from_static(b"pending")],
            )
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "timed shutdown with 1 pending proposal(s) and 0 outbound datagram(s) (0 bytes)"
        );
    }
}
