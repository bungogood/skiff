use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use skiff_core::{
    ColdAppend, Effect, Entry, Event, LogIndex, Message, Node, NodeId, ProposalError, Role, Term,
    Timer, Write,
};
use skiff_transport::protocol::{self, AppendBatch, MAX_DATAGRAM_BYTES};
use skiff_transport::{
    Datagram, DatagramTransport, Error as TransportError, Frame, ReceivedDatagram,
};

use crate::{
    snapshot::{Checkpoint, Incoming, Offer, SnapshotDecoder, Transfer},
    telemetry::Telemetry,
};

mod history;
mod persistence;
use history::{HistoryReads, ReadKind};
pub(crate) use persistence::{Persistence, Writer, WriterLimits, max_wal_record_bytes};

const RECEIVE_BATCH: usize = 64;
const RECEIVE_WORK: usize = 256;
const WAL_COMPLETIONS_PER_TURN: usize = 64;
const MAX_OUTBOUND_BYTES: usize = 1024 * 1024;
const SEND_BATCH: usize = 64;
const CONTROL_RESERVE: usize = Outbound::queued_bytes(SEND_BATCH * MAX_DATAGRAM_BYTES, SEND_BATCH);
const IDLE_SLEEP: Duration = Duration::from_millis(1);
const METRICS_SNAPSHOT_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug)]
pub(crate) struct RuntimeConfig {
    pub(crate) election_timeout: (Duration, Duration),
    pub(crate) heartbeat_interval: Duration,
    pub(crate) multicast_group: Option<SocketAddr>,
    pub(crate) append_frame_bytes: usize,
}

#[derive(Debug)]
pub(crate) struct RuntimeError {
    message: String,
    source: Option<Box<dyn std::error::Error + Send + Sync>>,
}

impl RuntimeError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            source: None,
        }
    }

    fn caused_by(
        operation: &'static str,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            message: format!("{operation} failed: {source}"),
            source: Some(Box::new(source)),
        }
    }
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for RuntimeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.as_deref().map(|source| source as _)
    }
}

impl From<protocol::Error> for RuntimeError {
    fn from(error: protocol::Error) -> Self {
        Self::caused_by("message encoding", error)
    }
}

pub(crate) trait Application {
    type Error: std::error::Error + Send + Sync + 'static;
    type SnapshotState: Send + 'static;

    fn accepts(&mut self, _command: &[u8]) -> bool {
        true
    }

    fn next_proposal(&mut self, _node: &Node) -> Option<Bytes> {
        None
    }

    fn proposal_admission(&mut self, _entry: Option<&Entry>) {}

    fn take_checkpoint(&mut self) -> Option<Checkpoint> {
        None
    }

    fn snapshot_decoder(&self) -> Option<SnapshotDecoder<Self::SnapshotState>> {
        None
    }

    fn install_snapshot(
        &mut self,
        _position: skiff_core::LogPosition,
        _state: Self::SnapshotState,
    ) -> Self::SnapshotState {
        unreachable!("only snapshot-capable applications install images")
    }

    fn apply(&mut self, entries: &[Entry]) -> Result<LogIndex, Self::Error>;
}

/// The deterministic harness checks the exact application order.
#[derive(Debug, Default)]
pub(crate) struct ContiguousApplication {
    applied: LogIndex,
}

impl Application for ContiguousApplication {
    type Error = RuntimeError;
    type SnapshotState = ();

    fn apply(&mut self, entries: &[Entry]) -> Result<LogIndex, Self::Error> {
        let mut expected = self.applied.saturating_add(1);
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
        if let Some(entry) = entries.last() {
            self.applied = entry.index;
        }
        Ok(self.applied)
    }
}

impl ContiguousApplication {
    #[cfg(test)]
    pub(crate) fn applied_index(&self) -> LogIndex {
        self.applied
    }
}

struct Outbound {
    destination: SocketAddr,
    frame: Frame,
    kind: OutboundKind,
    queued_at: Option<Instant>,
    append_range: Option<AppendRange>,
}

#[derive(Clone, Copy)]
struct AppendRange {
    term: Term,
    first: LogIndex,
    through: LogIndex,
}

struct CommitSample {
    term: Term,
    index: LogIndex,
    admitted: Instant,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum OutboundKind {
    Append,
    GapRepair,
    MulticastLive,
    MulticastReplay,
    Heartbeat,
    Control,
}

impl Outbound {
    // Charge every queued destination, even if encoding shares its frame.
    const fn queued_bytes(frame_bytes: usize, frames: usize) -> usize {
        frame_bytes.saturating_add(frames.saturating_mul(size_of::<Self>()))
    }

    fn directed_repair(&self) -> bool {
        self.kind == OutboundKind::GapRepair && !self.destination.ip().is_multicast()
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Destination {
    Peer(NodeId),
    Group,
}

#[derive(Default)]
struct AppendPackets {
    pending: Option<(OutboundKind, AppendBatch)>,
    targets: Vec<Destination>,
    next_targets: Vec<Destination>,
}

type AppendReply = (NodeId, Message);

pub(crate) struct Runtime<
    T: DatagramTransport,
    S: Persistence,
    A: Application = ContiguousApplication,
> {
    node: Node,
    transport: T,
    storage: S,
    peers: BTreeMap<NodeId, SocketAddr>,
    sources: BTreeMap<SocketAddr, NodeId>,
    application: A,
    snapshots: Option<Transfer<A::SnapshotState>>,
    commit_sample: Option<CommitSample>,
    inbound: VecDeque<ReceivedDatagram>,
    deferred_appends: VecDeque<ReceivedDatagram>,
    inbound_appends: VecDeque<Message>,
    inbound_append_source: NodeId,
    effects: VecDeque<Effect>,
    history: Option<HistoryReads>,
    replay_entries: Vec<Entry>,
    busy_poll: bool,
    append_frame_bytes: usize,
    append_packets: AppendPackets,
    outbound: VecDeque<Outbound>,
    outbound_bytes: usize,
    urgent_outbound: usize,
    multicast_group: Option<SocketAddr>,
    election_min: Duration,
    election_span_ms: u128,
    heartbeat_interval: Duration,
    election_generation: u64,
    election_deadline: Instant,
    heartbeat_deadline: Instant,
    telemetry: Telemetry,
}

impl<T: DatagramTransport, A: Application> Runtime<T, Writer, A> {
    pub(crate) fn finish(self) -> Result<(), RuntimeError> {
        self.observe_metrics();
        drop(self.application);
        self.storage.finish()
    }
}

#[cfg(test)]
impl<T: DatagramTransport, S: Persistence> Runtime<T, S> {
    pub(crate) fn new(
        node: Node,
        transport: T,
        storage: S,
        peers: BTreeMap<NodeId, SocketAddr>,
        config: RuntimeConfig,
        telemetry: Telemetry,
    ) -> Result<Self, RuntimeError> {
        Self::with_application(
            node,
            transport,
            storage,
            peers,
            config,
            telemetry,
            ContiguousApplication::default(),
        )
    }
}

impl<T: DatagramTransport, S: Persistence, A: Application> Runtime<T, S, A> {
    pub(crate) fn with_application(
        node: Node,
        transport: T,
        storage: S,
        peers: BTreeMap<NodeId, SocketAddr>,
        config: RuntimeConfig,
        telemetry: Telemetry,
        application: A,
    ) -> Result<Self, RuntimeError> {
        let (election_min, election_max) = config.election_timeout;
        let heartbeat_interval = config.heartbeat_interval;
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

        let node = if config.multicast_group.is_some() {
            node.with_multicast_stream()
        } else {
            node
        };
        let now = Instant::now();
        let election_span_ms = election_max
            .saturating_sub(election_min)
            .as_millis()
            .saturating_add(1);
        let mut runtime = Self {
            node,
            transport,
            storage,
            peers,
            sources,
            application,
            snapshots: None,
            commit_sample: None,
            inbound: VecDeque::new(),
            deferred_appends: VecDeque::new(),
            inbound_appends: VecDeque::new(),
            inbound_append_source: 0,
            effects: VecDeque::new(),
            history: None,
            replay_entries: Vec::new(),
            busy_poll: false,
            append_frame_bytes: config.append_frame_bytes,
            append_packets: AppendPackets::default(),
            outbound: VecDeque::new(),
            outbound_bytes: 0,
            urgent_outbound: 0,
            multicast_group: config.multicast_group,
            election_min,
            election_span_ms,
            heartbeat_interval,
            election_generation: 0,
            election_deadline: now,
            heartbeat_deadline: now + heartbeat_interval,
            telemetry,
        };
        runtime.reset_election_timer(now);
        runtime.observe_metrics();
        Ok(runtime)
    }

    pub(crate) fn with_busy_poll(mut self, enabled: bool) -> Self {
        self.busy_poll = enabled;
        self
    }

    pub(crate) fn with_history_reads<E: fmt::Display>(
        mut self,
        read: impl FnMut(std::ops::Range<LogIndex>) -> Result<Vec<Entry>, E> + Send + 'static,
    ) -> std::io::Result<Self> {
        self.history = Some(HistoryReads::spawn(read)?);
        Ok(self)
    }

    pub(crate) fn with_snapshot_transfer(mut self, transfer: Transfer<A::SnapshotState>) -> Self {
        self.snapshots = Some(transfer);
        self
    }

    pub(crate) fn run(&mut self, stop: &AtomicBool) -> Result<(), RuntimeError> {
        let mut next_snapshot = Instant::now();
        while !stop.load(Ordering::Relaxed) {
            self.turn(stop, &mut next_snapshot)?;
        }
        if self.snapshots.is_some() {
            self.storage.finish_staging()?;
            self.activate_local_checkpoint()?;
        }
        Ok(())
    }

    fn turn(&mut self, stop: &AtomicBool, next_snapshot: &mut Instant) -> Result<(), RuntimeError> {
        let replay_pending = self.node.applied_index() < self.node.commit_index();
        for _ in 0..WAL_COMPLETIONS_PER_TURN {
            if !self.poll_storage(Duration::ZERO)? {
                break;
            }
        }
        self.poll_history()?;
        self.poll_snapshots()?;
        self.flush_outbound()?;
        let receive_needs_poll = self.receive()?;
        let now = Instant::now();
        if !stop.load(Ordering::Relaxed) {
            self.poll_proposal()?;
            if let Some(checkpoint) = self.application.take_checkpoint() {
                self.storage.submit_checkpoint(checkpoint)?;
            }
        }
        if self.node.role() == Role::Leader {
            if now >= self.heartbeat_deadline {
                self.deliver(Event::HeartbeatTimeout)?;
            }
        } else if now >= self.election_deadline && self.storage.control_ready() {
            self.deliver(Event::ElectionTimeout)?;
        }
        if replay_pending && !self.replay_in_flight() && !stop.load(Ordering::Relaxed) {
            self.deliver(Event::ResumeApplication)?;
        }
        self.start_cold_repair()?;
        if self.telemetry.enabled() && now >= *next_snapshot {
            self.observe_metrics();
            *next_snapshot = now + METRICS_SNAPSHOT_INTERVAL;
        }
        if self.node.applied_index() < self.node.commit_index() && !self.replay_in_flight()
            || receive_needs_poll && self.storage.control_ready()
        {
            return Ok(());
        }
        if self.busy_poll {
            std::hint::spin_loop();
            return Ok(());
        }
        self.poll_storage(IDLE_SLEEP)?;
        Ok(())
    }

    fn poll_proposal(&mut self) -> Result<(), RuntimeError> {
        if let Some(command) = self.application.next_proposal(&self.node) {
            let retry = self.submit_with(command, |application, entry| {
                application.proposal_admission(Some(entry));
            })?;
            if retry.is_some() {
                self.application.proposal_admission(None);
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn node(&self) -> &Node {
        &self.node
    }

    #[cfg(test)]
    fn application(&self) -> &A {
        &self.application
    }

    fn receive(&mut self) -> Result<bool, RuntimeError> {
        let polled_socket = self.storage.control_ready()
            && self.inbound.is_empty()
            && (!self.storage.ready()
                || self.inbound_appends.is_empty() && self.deferred_appends.is_empty());
        if polled_socket {
            self.poll_inbound()?;
        }
        let full = self.inbound.len() == RECEIVE_BATCH;
        let mut saw_append = false;
        let mut saw_gap = false;
        let mut processed = 0;
        let mut reply = None;
        while self.storage.control_ready() && processed < RECEIVE_WORK {
            let append_ready = self.storage.ready();
            if append_ready && self.node.resume_append_into(&mut self.effects) {
                processed += 1;
                saw_append = true;
                self.queue_effects(Some(&mut reply))?;
                continue;
            }
            if append_ready && let Some(message) = self.inbound_appends.pop_front() {
                processed += 1;
                saw_append = true;
                self.receive_message(self.inbound_append_source, message, &mut reply)?;
                continue;
            }
            let deferred = if append_ready {
                self.deferred_appends.pop_front()
            } else {
                None
            };
            let Some(datagram) = deferred.or_else(|| self.inbound.pop_front()) else {
                break;
            };
            processed += 1;
            if datagram.truncated {
                self.telemetry.rejected_input("truncated_frame", 1);
                continue;
            }
            let Some(&from) = self.sources.get(&datagram.source) else {
                self.telemetry.rejected_input("unknown_source", 1);
                continue;
            };
            if !append_ready && protocol::append_data_frame(&datagram.bytes) {
                // Keep one batch for later without hiding control traffic
                // behind an unlimited append backlog. Raft repairs overflow.
                if self.deferred_appends.len() < RECEIVE_BATCH {
                    self.deferred_appends.push_back(datagram);
                } else {
                    self.telemetry.rejected_input("append_backpressure", 1);
                }
                continue;
            }
            let Some(message) = self.decode_inbound(datagram.bytes, append_ready) else {
                continue;
            };
            if append_ready {
                self.inbound_append_source = from;
            }
            if let Message::AppendEntries { .. } = message {
                saw_append = true;
            }
            if let Message::AppendGap { .. } = message {
                saw_gap = true;
            }
            self.receive_message(from, message, &mut reply)?;
        }
        self.storage.flush()?;
        if saw_append {
            self.step(Event::ReportAppendProgress);
            self.queue_effects(Some(&mut reply))?;
        }
        if saw_gap {
            self.step(Event::FlushRepairs);
            self.queue_effects(Some(&mut reply))?;
        }
        self.flush_append_reply(&mut reply)?;
        self.flush_outbound()?;
        // A turn that drained a saved tail did not check the socket. Poll
        // again before waiting on storage, which UDP arrivals cannot wake.
        let drained_saved_work = !polled_socket && self.inbound.is_empty();
        Ok(full || processed == RECEIVE_WORK || drained_saved_work)
    }

    fn decode_inbound(&mut self, frame: Frame, append_ready: bool) -> Option<Message> {
        // A control frame must not clear the saved tail of an earlier batch.
        let mut no_tail = VecDeque::new();
        let tail = if append_ready {
            &mut self.inbound_appends
        } else {
            &mut no_tail
        };
        match protocol::decode_packet_into(frame, Some(self.append_frame_bytes), tail) {
            Ok(message) => Some(message),
            Err(error) => {
                let reason = if matches!(error, protocol::Error::FrameBudgetMismatch { .. }) {
                    "cluster_frame_budget_mismatch"
                } else {
                    "malformed_frame"
                };
                self.telemetry.rejected_input(reason, 1);
                None
            }
        }
    }

    fn poll_inbound(&mut self) -> Result<(), RuntimeError> {
        match self
            .transport
            .try_receive_into(RECEIVE_BATCH, MAX_DATAGRAM_BYTES, &mut self.inbound)
        {
            Ok(()) | Err(TransportError::WouldBlock) => Ok(()),
            Err(error) => Err(RuntimeError::new(format!("receive failed: {error}"))),
        }
    }

    fn receive_message(
        &mut self,
        from: NodeId,
        message: Message,
        reply: &mut Option<AppendReply>,
    ) -> Result<(), RuntimeError> {
        if let Message::AppendEntries {
            entry: Some(entry), ..
        } = &message
            && !self.application.accepts(&entry.command)
        {
            self.telemetry.rejected_input("invalid_append_payload", 1);
            return Ok(());
        }
        self.step(Event::Received { from, message });
        self.queue_effects(Some(reply))
    }

    fn deliver(&mut self, event: Event) -> Result<(), RuntimeError> {
        self.step(event);
        self.queue_effects(None)?;
        self.flush_outbound()
    }

    fn step(&mut self, event: Event) {
        let serving_term = self
            .snapshots
            .as_ref()
            .filter(|_| self.node.role() == Role::Leader)
            .map(|_| self.node.hard_state().current_term);
        self.node.step_into(event, &mut self.effects);
        if let Some(previous_term) = serving_term
            && (self.node.role() != Role::Leader
                || self.node.hard_state().current_term != previous_term)
            && let Some(snapshots) = &self.snapshots
        {
            snapshots.withdraw();
        }
        if let Some(sample) = &self.commit_sample {
            // Only the admitting leader can identify this entry from its
            // term and index without reading the log after a suffix change.
            if self.node.role() != Role::Leader
                || self.node.hard_state().current_term != sample.term
            {
                self.commit_sample = None;
            } else if self.node.commit_index() >= sample.index {
                self.telemetry.proposal_committed(sample.admitted.elapsed());
                self.commit_sample = None;
            }
        }
    }

    #[cfg(test)]
    fn submit_proposal(&mut self, command: Bytes) -> Result<Option<Bytes>, RuntimeError> {
        self.submit_with(command, |_, _| {})
    }

    fn submit_with(
        &mut self,
        command: Bytes,
        on_admission: impl FnOnce(&mut A, &Entry),
    ) -> Result<Option<Bytes>, RuntimeError> {
        if !self.storage.ready() {
            self.telemetry
                .proposal_deferred(self.storage.blocked_reason().unwrap_or("wal"));
            return Ok(Some(command));
        }
        match self.node.propose(command) {
            Ok((revision, entry)) => {
                let through = entry.index;
                if self.telemetry.enabled() {
                    // One client can have one outstanding call; do not track
                    // an unbounded list of timed-out proposals.
                    self.commit_sample = Some(CommitSample {
                        term: entry.term,
                        index: through,
                        admitted: Instant::now(),
                    });
                }
                on_admission(&mut self.application, &entry);
                if let Some(completion) = self.storage.submit(Write::Append(revision, entry))? {
                    self.deliver(completion.report(&self.telemetry))?;
                } else {
                    self.storage.flush()?;
                    self.deliver(Event::LogSubmitted { revision, through })?;
                }
                Ok(None)
            }
            Err(ProposalError::Retry(command)) => {
                self.telemetry.proposal_deferred("raft_retry");
                Ok(Some(command))
            }
            Err(ProposalError::NotLeader { command, .. }) => {
                self.telemetry.proposal_deferred("not_leader");
                Ok(Some(command))
            }
            Err(ProposalError::LogFull) => Err(RuntimeError::new("log index is exhausted")),
            Err(ProposalError::HistoryReadFailed(error)) => Err(RuntimeError::new(format!(
                "durable log read failed: {error}"
            ))),
        }
    }

    fn poll_storage(&mut self, timeout: Duration) -> Result<bool, RuntimeError> {
        let Some(completion) = self.storage.poll(timeout)? else {
            return Ok(false);
        };
        let event = completion.report(&self.telemetry);
        self.deliver(event)?;
        Ok(true)
    }

    fn poll_snapshots(&mut self) -> Result<(), RuntimeError> {
        // Keep the requested application range stable until it completes.
        // In particular, don't wait for reclamation while its reader is busy.
        if self.history.as_ref().is_some_and(HistoryReads::in_flight) {
            return Ok(());
        }
        if let Some(snapshots) = &mut self.snapshots
            && let Some(incoming) = snapshots
                .poll()
                .map_err(|error| RuntimeError::caused_by("snapshot reception", error))?
        {
            self.install_snapshot(incoming)?;
        }
        self.activate_local_checkpoint()
    }

    fn replay_in_flight(&self) -> bool {
        self.history
            .as_ref()
            .is_some_and(|history| history.replay_pending)
    }

    fn start_cold_repair(&mut self) -> Result<(), RuntimeError> {
        if let Some(history) = &mut self.history {
            history.start_repair(|repair| self.node.accepts_cold_append(repair))?;
        }
        Ok(())
    }

    fn poll_history(&mut self) -> Result<(), RuntimeError> {
        let Some(history) = &mut self.history else {
            return Ok(());
        };
        let Some(result) = history.poll()? else {
            return Ok(());
        };
        if let ReadKind::Repair(repair) = result.kind {
            self.telemetry.repair_read(result.duration);
            if !self.node.accepts_cold_append(repair) {
                return Ok(());
            }
            let entries = result.entries.map_err(|error| {
                RuntimeError::new(format!("cold replication read failed: {error}"))
            })?;
            return self.send_cold_append(repair, entries);
        }
        self.telemetry.replay_read(result.duration);
        let entries = result
            .entries
            .map_err(|error| RuntimeError::new(format!("committed log read failed: {error}")))?;
        let completed = self
            .application
            .apply(&entries)
            .map_err(|error| RuntimeError::caused_by("application", error))?;
        self.deliver(Event::ApplicationCompleted(completed))
    }

    fn send_cold_append(
        &mut self,
        repair: ColdAppend,
        entries: Vec<Entry>,
    ) -> Result<(), RuntimeError> {
        let mut entries = entries.into_iter();
        let mut previous_term = repair
            .anchor_term
            .or_else(|| entries.next().map(|entry| entry.term))
            .ok_or_else(|| RuntimeError::new("missing cold append predecessor"))?;
        if repair.after == repair.through {
            self.effects
                .push_back(repair.route.effect(Message::AppendEntries {
                    term: repair.term,
                    prev_log_index: repair.after,
                    prev_log_term: previous_term,
                    leader_commit: repair.leader_commit,
                    entry: None,
                }));
        }
        for entry in entries {
            let term = entry.term;
            self.effects
                .push_back(repair.route.effect(Message::AppendEntries {
                    term: repair.term,
                    prev_log_index: entry.index - 1,
                    prev_log_term: previous_term,
                    leader_commit: repair.leader_commit,
                    entry: Some(entry),
                }));
            previous_term = term;
        }
        self.queue_effects(None)?;
        self.flush_outbound()
    }

    fn apply_range(&mut self, after: LogIndex, through: LogIndex) -> Result<(), RuntimeError> {
        if self.node.application_uses_history(after)
            && let Some(history) = &mut self.history
        {
            return history.request_replay(after, through);
        }
        let entries = self
            .node
            .application_entries(after, through, &mut self.replay_entries)
            .map_err(|error| RuntimeError::new(format!("committed log read failed: {error}")))?;
        let completed = self
            .application
            .apply(entries)
            .map_err(|error| RuntimeError::caused_by("application", error))?;
        self.replay_entries.clear();
        self.step(Event::ApplicationCompleted(completed));
        Ok(())
    }

    fn drain_snapshot_writes(&mut self) -> Result<(), RuntimeError> {
        while !self.storage.snapshot_idle() {
            self.poll_storage(IDLE_SLEEP)?;
        }
        Ok(())
    }

    fn activate_local_checkpoint(&mut self) -> Result<(), RuntimeError> {
        let Some(checkpoint) = self.storage.take_prepared_checkpoint() else {
            return Ok(());
        };
        let position = checkpoint.prepared.position();
        if position == self.node.retained_floor() {
            checkpoint.request.complete(Ok(position));
            return Ok(());
        }
        let result: Result<bool, RuntimeError> = (|| {
            self.drain_snapshot_writes()?;
            if let Some(plan) = self.node.plan_local_snapshot(position) {
                self.storage
                    .activate_snapshot(checkpoint.prepared, plan.keep_suffix())?;
                self.node.activate_snapshot(plan);
                if let Some(transfer) = &self.snapshots {
                    transfer.withdraw();
                }
                Ok(true)
            } else {
                Ok(false)
            }
        })();
        checkpoint.request.complete(match &result {
            Ok(true) => Ok(position),
            Ok(false) => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "checkpoint is no longer ahead of the retained log boundary",
            )),
            Err(error) => Err(std::io::Error::other(error.to_string())),
        });
        result.map(|_| ())
    }

    fn install_snapshot(
        &mut self,
        incoming: Incoming<A::SnapshotState>,
    ) -> Result<(), RuntimeError> {
        self.drain_snapshot_writes()?;
        let Incoming {
            leader,
            offer,
            prepared,
            state,
        } = incoming;
        let transfer = self
            .snapshots
            .as_ref()
            .expect("snapshot receiver is configured");
        let Some(plan) = self
            .node
            .plan_snapshot_install(leader, offer.term, offer.position)
        else {
            transfer.release(state);
            return Ok(());
        };
        if let Err(error) = self.storage.activate_snapshot(prepared, plan.keep_suffix()) {
            transfer.release(state);
            return Err(error);
        }
        self.node.activate_snapshot(plan);
        let previous = self.application.install_snapshot(offer.position, state);
        transfer.release(previous);
        self.inbound.clear();
        self.deferred_appends.clear();
        self.inbound_appends.clear();
        self.outbound.clear();
        self.outbound_bytes = 0;
        self.urgent_outbound = 0;
        self.reset_election_timer(Instant::now());
        // Only the ordinary AppendEntries anchor probe may acknowledge the
        // snapshot. Publication itself carries no peer match credit.
        Ok(())
    }

    #[cfg(test)]
    fn execute_effects(&mut self, effects: VecDeque<Effect>) -> Result<(), RuntimeError> {
        self.effects = effects;
        self.queue_effects(None)?;
        self.flush_outbound()
    }

    fn queue_effects(
        &mut self,
        receive_reply: Option<&mut Option<AppendReply>>,
    ) -> Result<(), RuntimeError> {
        // Only the recipient buffers survive an effect batch, including a turn
        // that contains multiple decoded messages or synchronous completions.
        let mut packets = std::mem::take(&mut self.append_packets);
        self.packetize_effects(receive_reply, &mut packets)?;
        self.append_packets = packets;
        Ok(())
    }

    fn packetize_effects(
        &mut self,
        mut receive_reply: Option<&mut Option<AppendReply>>,
        packets: &mut AppendPackets,
    ) -> Result<(), RuntimeError> {
        while let Some(effect) = self.effects.pop_front() {
            match &effect {
                Effect::Send {
                    message: Message::AppendEntries { entry: Some(_), .. },
                    ..
                }
                | Effect::MulticastAppend(_)
                | Effect::MulticastReplay(_)
                | Effect::Repair { .. } => {}
                _ => self.finish_append_packet(packets)?,
            }
            let write = match effect {
                Effect::HistoryReadFailed(error) => {
                    return Err(RuntimeError::new(format!(
                        "durable log read failed: {error}"
                    )));
                }
                Effect::Persist(write) => write,
                Effect::ReadColdAppend(append) => {
                    let history = self.history.as_mut().ok_or_else(|| {
                        RuntimeError::new("cold append requires a history worker")
                    })?;
                    if !history.enqueue_repair(append) {
                        self.telemetry.rejected_input("cold_repair_backpressure", 1);
                    }
                    continue;
                }
                Effect::Send { recipient, message } => {
                    let message = if let Some(reply) = receive_reply.as_deref_mut() {
                        let Some(message) = self.defer_append_reply(reply, recipient, message)?
                        else {
                            continue;
                        };
                        message
                    } else {
                        message
                    };
                    self.queue_unicast(recipient, message, packets)?;
                    continue;
                }
                Effect::SnapshotRequired {
                    recipient,
                    term,
                    position,
                } => {
                    self.offer_snapshot(recipient, Offer { term, position })?;
                    continue;
                }
                Effect::ReceiveSnapshot {
                    leader,
                    term,
                    position,
                } => {
                    if let Some(transfer) = &mut self.snapshots {
                        transfer.fetch(leader, Offer { term, position });
                    }
                    continue;
                }
                Effect::MulticastAppend(_) | Effect::MulticastReplay(_) | Effect::Repair { .. } => {
                    if let Some(reply) = receive_reply.as_deref_mut() {
                        self.flush_append_reply(reply)?;
                    }
                    self.queue_planned_append(effect, packets)?;
                    continue;
                }
                Effect::ResetTimer(Timer::Election) => {
                    self.reset_election_timer(Instant::now());
                    continue;
                }
                Effect::ResetTimer(Timer::Heartbeat) => {
                    self.heartbeat_deadline = Instant::now() + self.heartbeat_interval;
                    continue;
                }
                Effect::Apply { after, through } => {
                    self.apply_range(after, through)?;
                    continue;
                }
            };
            if write.is_barrier()
                && let Some(reply) = receive_reply.as_deref_mut()
            {
                self.flush_append_reply(reply)?;
            }
            if let Some(completion) = self.storage.submit(write)? {
                self.step(completion.report(&self.telemetry));
            }
        }
        self.finish_append_packet(packets)
    }

    fn offer_snapshot(&mut self, recipient: NodeId, offer: Offer) -> Result<(), RuntimeError> {
        let Some(transfer) = &self.snapshots else {
            return Ok(());
        };
        transfer.advertise(recipient, offer);
        self.queue_control(
            recipient,
            &Message::SnapshotOffer {
                term: offer.term,
                position: offer.position,
            },
        )
    }

    fn defer_append_reply(
        &mut self,
        reply: &mut Option<AppendReply>,
        recipient: NodeId,
        message: Message,
    ) -> Result<Option<Message>, RuntimeError> {
        let Message::AppendResponse {
            term,
            accepted,
            match_index,
            ..
        } = &message
        else {
            self.flush_append_reply(reply)?;
            return Ok(Some(message));
        };
        if let Some((peer, previous @ Message::AppendResponse { .. })) = reply
            && *peer == recipient
        {
            // Replays can produce one reply per entry. Keep identical replies
            // once and retain the highest already-durable success in this term.
            if *previous == message {
                return Ok(None);
            }
            if let Message::AppendResponse {
                term: previous_term,
                accepted: true,
                match_index: previous_match,
                ..
            } = previous
                && *accepted
                && *previous_term == *term
            {
                if match_index > previous_match {
                    *previous = message;
                }
                return Ok(None);
            }
        }
        self.flush_append_reply(reply)?;
        *reply = Some((recipient, message));
        Ok(None)
    }

    fn flush_append_reply(&mut self, reply: &mut Option<AppendReply>) -> Result<(), RuntimeError> {
        if let Some((recipient, message)) = reply.take() {
            self.queue_control(recipient, &message)?;
        }
        Ok(())
    }

    fn queue_control(&mut self, recipient: NodeId, message: &Message) -> Result<(), RuntimeError> {
        self.enqueue_packet(
            self.peer_address(recipient)?,
            protocol::encode_with_frame_limit(message, self.append_frame_bytes)?,
            OutboundKind::Control,
            None,
        )
    }

    fn queue_unicast(
        &mut self,
        recipient: NodeId,
        message: Message,
        packets: &mut AppendPackets,
    ) -> Result<(), RuntimeError> {
        let Message::AppendEntries { entry, .. } = &message else {
            return self.queue_control(recipient, &message);
        };
        packets.next_targets.push(Destination::Peer(recipient));
        while let Some(Effect::Send { message: next, .. }) = self.effects.front() {
            if next != &message {
                break;
            }
            let Some(Effect::Send { recipient, .. }) = self.effects.pop_front() else {
                unreachable!("matched send effect")
            };
            packets.next_targets.push(Destination::Peer(recipient));
        }
        if entry.is_none() {
            self.route_packet(
                &packets.next_targets,
                protocol::encode_with_frame_limit(&message, self.append_frame_bytes)?,
                OutboundKind::Heartbeat,
                None,
            )?;
            packets.next_targets.clear();
            return Ok(());
        }
        self.queue_append(message, OutboundKind::Append, packets)
    }

    fn queue_append(
        &mut self,
        message: Message,
        kind: OutboundKind,
        packets: &mut AppendPackets,
    ) -> Result<(), RuntimeError> {
        // Only co-pack consecutive appends with identical routing and semantics.
        if let Some((current, batch)) = &mut packets.pending
            && *current == kind
            && packets.targets == packets.next_targets
            && batch.try_push(&message)
        {
            packets.next_targets.clear();
            return Ok(());
        }
        self.finish_append_packet(packets)?;
        packets.pending = Some((
            kind,
            AppendBatch::with_frame_limit(message, self.append_frame_bytes)?,
        ));
        std::mem::swap(&mut packets.targets, &mut packets.next_targets);
        Ok(())
    }

    fn queue_planned_append(
        &mut self,
        effect: Effect,
        packets: &mut AppendPackets,
    ) -> Result<(), RuntimeError> {
        let (recipient, kind, message) = match effect {
            Effect::MulticastAppend(message) => (None, OutboundKind::MulticastLive, message),
            Effect::MulticastReplay(message) => (None, OutboundKind::MulticastReplay, message),
            Effect::Repair { recipient, message } => (recipient, OutboundKind::GapRepair, message),
            _ => unreachable!("matched a planned append"),
        };
        let target = match recipient {
            Some(peer) => Destination::Peer(peer),
            None if self.multicast_group.is_some() => Destination::Group,
            None => {
                return Err(RuntimeError::new(
                    "multicast append requires a multicast group",
                ));
            }
        };
        packets.next_targets.push(target);
        self.queue_append(message, kind, packets)
    }

    fn finish_append_packet(&mut self, packets: &mut AppendPackets) -> Result<(), RuntimeError> {
        let Some((kind, batch)) = packets.pending.take() else {
            return Ok(());
        };
        let (term, first) = batch.start_position();
        let (frame, entries) = batch.finish();
        let range = (self.multicast_group.is_some()
            && matches!(kind, OutboundKind::GapRepair | OutboundKind::MulticastLive))
        .then(|| AppendRange {
            term,
            first,
            through: first + (entries as u64 - 1),
        });
        self.route_packet(&packets.targets, frame, kind, range)?;
        packets.targets.clear();
        Ok(())
    }

    fn route_packet(
        &mut self,
        targets: &[Destination],
        frame: Frame,
        kind: OutboundKind,
        range: Option<AppendRange>,
    ) -> Result<(), RuntimeError> {
        // Share the encoding across peers, moving it into the final slot.
        let (&last, others) = targets.split_last().expect("packet has a destination");
        let address = |runtime: &Self, target| match target {
            Destination::Peer(peer) => runtime.peer_address(peer),
            Destination::Group => Ok(runtime.multicast_group.expect("validated multicast group")),
        };
        for &target in others {
            self.enqueue_packet(address(self, target)?, frame.clone(), kind, range)?;
        }
        self.enqueue_packet(address(self, last)?, frame, kind, range)
    }

    fn peer_address(&self, recipient: NodeId) -> Result<SocketAddr, RuntimeError> {
        self.peers
            .get(&recipient)
            .copied()
            .ok_or_else(|| RuntimeError::new(format!("effect targeted unknown peer {recipient}")))
    }

    fn flush_outbound(&mut self) -> Result<(), RuntimeError> {
        let multicast = self.multicast_group.is_some();
        while !self.outbound.is_empty() {
            let sent = self.handoff_outbound()?;
            if sent == 0 {
                return Ok(());
            }
            let observe = self.telemetry.enabled();
            let mut sent_bytes = 0;
            let (mut live_bytes, mut gap_bytes, mut replay_bytes) = (0, 0, 0);
            let mut udp_repair_bytes = 0;
            let mut oldest = None::<Instant>;
            for outbound in self.outbound.drain(..sent) {
                let bytes = outbound.frame.len();
                sent_bytes += bytes;
                if observe {
                    if let Some(queued_at) = outbound.queued_at {
                        oldest = Some(oldest.map_or(queued_at, |time| time.min(queued_at)));
                    }
                    match outbound.kind {
                        OutboundKind::MulticastLive => live_bytes += bytes,
                        _ if multicast && outbound.directed_repair() => {
                            udp_repair_bytes += bytes;
                        }
                        OutboundKind::GapRepair if outbound.destination.ip().is_multicast() => {
                            gap_bytes += bytes;
                        }
                        OutboundKind::MulticastReplay => replay_bytes += bytes,
                        _ => {}
                    }
                }
                if let Some(range) = outbound.append_range {
                    if outbound.kind == OutboundKind::MulticastLive {
                        self.node.live_send_resolved(range.term, range.through);
                    } else {
                        let peer = self.sources.get(&outbound.destination).copied();
                        self.node
                            .repair_handed_off(range.term, peer, range.first, range.through);
                    }
                }
            }
            self.telemetry.multicast_bytes_sent(
                live_bytes,
                gap_bytes,
                replay_bytes,
                udp_repair_bytes,
            );
            if let Some(queued_at) = oldest {
                self.telemetry.oldest_sent_frame_age(queued_at.elapsed());
            }
            self.urgent_outbound = self.urgent_outbound.saturating_sub(sent);
            self.outbound_bytes = self
                .outbound_bytes
                .checked_sub(sent_bytes)
                .expect("outbound byte accounting remains consistent");
            self.telemetry.handoff(sent, sent_bytes);
        }
        Ok(())
    }

    fn handoff_outbound(&mut self) -> Result<usize, RuntimeError> {
        let count = self.outbound.len().min(SEND_BATCH);
        let mut datagrams = self.outbound.range(..count).map(|item| Datagram {
            destination: item.destination,
            bytes: &item.frame,
        });
        let Some(first) = datagrams.next() else {
            return Ok(0);
        };
        let mut batch = [first; SEND_BATCH];
        for (slot, datagram) in batch[1..count].iter_mut().zip(datagrams) {
            *slot = datagram;
        }
        match self.transport.try_send(&batch[..count]) {
            Err(TransportError::WouldBlock) => Ok(0),
            Ok(sent) if sent <= count => Ok(sent),
            Ok(_) => Err(RuntimeError::new(
                "transport returned an invalid send count",
            )),
            Err(error) => Err(RuntimeError::new(format!("send failed: {error}"))),
        }
    }

    fn enqueue_packet(
        &mut self,
        destination: SocketAddr,
        frame: Frame,
        kind: OutboundKind,
        append_range: Option<AppendRange>,
    ) -> Result<(), RuntimeError> {
        let urgent = matches!(kind, OutboundKind::Control | OutboundKind::Heartbeat);
        let max_bytes = if urgent {
            MAX_OUTBOUND_BYTES
        } else {
            MAX_OUTBOUND_BYTES - CONTROL_RESERVE
        };
        let replace = if kind == OutboundKind::Heartbeat {
            (0..self.urgent_outbound).rev().find(|&index| {
                let packet = &self.outbound[index];
                packet.destination == destination && packet.kind == OutboundKind::Heartbeat
            })
        } else {
            None
        };
        let charge = |runtime: &Self| {
            let old_bytes = replace.map_or(0, |index| runtime.outbound[index].frame.len());
            let next_bytes = (runtime.outbound_bytes - old_bytes).saturating_add(frame.len());
            let frames = runtime.outbound.len() + usize::from(replace.is_none());
            (next_bytes, Outbound::queued_bytes(next_bytes, frames))
        };
        let (mut next_bytes, mut queued_bytes) = charge(self);
        // Large effects may cross the limit even on a writable socket.
        if queued_bytes > max_bytes && replace.is_none() {
            self.flush_outbound()?;
            (next_bytes, queued_bytes) = charge(self);
        }
        if queued_bytes > max_bytes && (replace.is_none() || next_bytes > self.outbound_bytes) {
            self.telemetry.outbound_queue_drop();
            // Keep the live watermark moving so the dropped packet is repairable.
            if kind == OutboundKind::MulticastLive
                && let Some(range) = append_range
            {
                self.node.live_send_resolved(range.term, range.through);
            }
            return Ok(());
        }

        let outbound = Outbound {
            destination,
            frame,
            kind,
            queued_at: self.telemetry.enabled().then(Instant::now),
            append_range,
        };
        if let Some(index) = replace {
            let existing = &mut self.outbound[index];
            existing.frame = outbound.frame;
            existing.queued_at = outbound.queued_at;
        } else if urgent {
            self.outbound.insert(self.urgent_outbound, outbound);
            self.urgent_outbound += 1;
        } else {
            self.outbound.push_back(outbound);
        }
        self.outbound_bytes = next_bytes;
        Ok(())
    }

    fn observe_metrics(&self) {
        if !self.telemetry.enabled() {
            return;
        }
        self.telemetry
            .node_state(&self.node, self.node.applied_index());
        for peer in self.peers.keys().copied() {
            if let Some(index) = self.node.peer_match_index(peer) {
                self.telemetry.peer_durable_match(peer, index);
            }
        }
        self.telemetry.queue_charge(
            Outbound::queued_bytes(self.outbound_bytes, self.outbound.len()),
            self.storage.pending_bytes(),
        );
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
mod correctness_harness;

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};
    use std::net::SocketAddr;
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};

    use skiff_core::{Effect, Entry, Event, HardState, Message, Node, Write};
    use skiff_storage::MemoryStorage;
    use skiff_transport::protocol::{self, MAX_DATAGRAM_BYTES};
    use skiff_transport::{
        Datagram, DatagramTransport, Error as TransportError, Frame, ReceivedDatagram,
        SimulatedNetwork,
    };

    use super::{
        CONTROL_RESERVE, MAX_OUTBOUND_BYTES, Outbound, OutboundKind, Persistence, Runtime,
        RuntimeConfig, RuntimeError, SEND_BATCH, persistence::Completion,
    };
    use crate::telemetry::Telemetry;

    const BLOCKED: PartialThenBlockedTransport = PartialThenBlockedTransport { sent_prefix: 0 };
    const TEST_CONFIG: RuntimeConfig = RuntimeConfig {
        election_timeout: (Duration::from_millis(100), Duration::from_millis(200)),
        heartbeat_interval: Duration::from_millis(25),
        multicast_group: None,
        append_frame_bytes: MAX_DATAGRAM_BYTES,
    };

    struct PartialThenBlockedTransport {
        sent_prefix: usize,
    }

    impl DatagramTransport for PartialThenBlockedTransport {
        fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<usize, TransportError> {
            assert!(datagrams.len() <= SEND_BATCH);
            if self.sent_prefix == 0 {
                return Err(TransportError::WouldBlock);
            }
            let sent = self.sent_prefix.min(datagrams.len());
            self.sent_prefix -= sent;
            Ok(sent)
        }

        fn try_receive_into(
            &mut self,
            _max_datagrams: usize,
            _max_datagram_bytes: usize,
            received: &mut VecDeque<ReceivedDatagram>,
        ) -> Result<(), TransportError> {
            received.clear();
            Err(TransportError::WouldBlock)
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
                ..TEST_CONFIG
            },
            Telemetry::default(),
        )
        .unwrap()
        .with_busy_poll(true);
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

        // Keep the trait in the test path: the executable and simulator use it identically.
        let Err(skiff_transport::Error::WouldBlock) =
            runtime.transport.try_receive(1, MAX_DATAGRAM_BYTES)
        else {
            panic!("expected the empty transport to block");
        };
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
            assert_eq!(runtime.outbound.len(), fits);
            assert_eq!(runtime.outbound_bytes, fits * size);
            runtime
                .enqueue_packet(destination, frame, OutboundKind::Append, None)
                .unwrap();
            assert_eq!(runtime.outbound.len(), fits);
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
        assert_eq!(runtime.outbound.len(), bulk);
        for _ in 0..SEND_BATCH {
            runtime
                .enqueue_packet(destination, frame.clone(), OutboundKind::Control, None)
                .unwrap();
        }
        runtime.transport.sent_prefix = SEND_BATCH;
        runtime.flush_outbound().unwrap();
        assert_eq!(runtime.urgent_outbound, 0);
        assert_eq!(runtime.outbound.len(), bulk);
        assert_eq!(runtime.outbound_bytes, bulk * frame.len());
    }

    #[test]
    fn partial_send_removes_only_sent_datagram_bytes() {
        let destination: SocketAddr = "127.0.0.1:9102".parse().unwrap();
        let mut runtime = runtime(PartialThenBlockedTransport {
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

        assert_eq!(runtime.outbound.len(), 1);
        assert_eq!(runtime.outbound_bytes, 30);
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
        assert_eq!(runtime.urgent_outbound, 2);
        assert!(
            runtime
                .outbound
                .iter()
                .map(|packet| packet.frame.as_ref()[0])
                .eq([3, 2, 4])
        );
    }

    #[test]
    fn draining_saved_receive_work_requests_one_more_socket_poll() {
        let mut runtime = runtime(BLOCKED);
        runtime.inbound.push_back(ReceivedDatagram {
            source: "127.0.0.1:9102".parse().unwrap(),
            bytes: vec![0].into(),
            truncated: true,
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
        let node =
            Node::recover(1, peers.keys().copied(), storage.recovered_state().unwrap()).unwrap();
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
                command: bytes::Bytes::from_static(b"command"),
            }),
        }
    }

    fn sends(recipients: &[u32], messages: &[Message]) -> VecDeque<Effect> {
        recipients
            .iter()
            .copied()
            .zip(messages.iter().cloned())
            .map(|(recipient, message)| Effect::Send { recipient, message })
            .collect()
    }

    #[test]
    fn udp_unicast_aligned_append_queues_one_datagram_per_peer() {
        let message = append(1);
        let mut runtime = fanout_runtime(None);

        runtime
            .execute_effects(sends(
                &[2, 3, 4],
                &[message.clone(), message.clone(), message],
            ))
            .unwrap();

        assert_eq!(runtime.outbound.len(), 3);
        assert!(
            runtime
                .outbound
                .iter()
                .zip(runtime.peers.values())
                .all(|(item, peer)| {
                    item.destination == *peer && protocol::decode(item.frame.clone()).is_ok()
                })
        );
        let frames = runtime
            .outbound
            .iter()
            .map(|item| item.frame.as_ref().as_ptr())
            .collect::<Vec<_>>();
        assert!(frames.windows(2).all(|pair| pair[0] == pair[1]));
    }

    #[test]
    fn contiguous_appends_share_packets_without_dropping_entries() {
        let mut runtime = fanout_runtime(None);
        let effects = (1..=50)
            .flat_map(|index| {
                let mut message = append(index);
                let Message::AppendEntries {
                    entry: Some(entry), ..
                } = &mut message
                else {
                    unreachable!();
                };
                entry.command = bytes::Bytes::from_static(&[0; 32]);
                [2, 3, 4].map(|recipient| Effect::Send {
                    recipient,
                    message: message.clone(),
                })
            })
            .collect();
        runtime.execute_effects(effects).unwrap();

        assert_eq!(runtime.outbound.len(), 6);
        for (packet, count) in runtime.outbound.iter().zip([41, 41, 41, 9, 9, 9]) {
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
        let message = append(1);
        let mut runtime = fanout_runtime(Some(group));

        runtime
            .execute_effects(VecDeque::from([Effect::MulticastAppend(message)]))
            .unwrap();

        assert_eq!(runtime.outbound.len(), 1);
        let item = runtime.outbound.front().unwrap();
        assert_eq!(item.destination, group);
        assert_eq!(protocol::decode(item.frame.clone()).unwrap(), append(1));
    }

    #[test]
    fn udp_multicast_routes_shared_and_directed_gap_repairs() {
        let group = "239.192.0.1:9100".parse().unwrap();
        let mut runtime = fanout_runtime(Some(group));
        runtime
            .execute_effects(VecDeque::from([
                Effect::Repair {
                    recipient: None,
                    message: append(1),
                },
                Effect::Repair {
                    recipient: Some(2),
                    message: append(2),
                },
            ]))
            .unwrap();
        assert_eq!(runtime.outbound.len(), 2);
        let repair = runtime.outbound.front().unwrap();
        assert_eq!(repair.destination, group);
        assert!(repair.kind == OutboundKind::GapRepair);
        assert_eq!(protocol::decode(repair.frame.clone()).unwrap(), append(1));
        assert!(repair.append_range.is_some());
        let directed = &runtime.outbound[1];
        assert_eq!(directed.destination, runtime.peers[&2]);
        assert!(directed.directed_repair());
        assert_eq!(protocol::decode(directed.frame.clone()).unwrap(), append(2));
        assert!(directed.append_range.is_some());
    }

    #[test]
    fn udp_multicast_keeps_live_and_replay_accounting_separate_on_one_group() {
        let group = "239.192.0.1:9100".parse().unwrap();
        let mut runtime = fanout_runtime(Some(group));
        runtime
            .execute_effects(VecDeque::from([
                Effect::MulticastAppend(append(1)),
                Effect::MulticastReplay(append(2)),
            ]))
            .unwrap();
        assert!(
            runtime
                .outbound
                .iter()
                .map(|item| item.kind)
                .eq([OutboundKind::MulticastLive, OutboundKind::MulticastReplay])
        );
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
            .execute_effects(sends(&[2, 3, 4], &[vote.clone(), vote.clone(), vote]))
            .unwrap();

        assert_eq!(runtime.outbound.len(), 3);
        assert!(
            runtime
                .outbound
                .iter()
                .all(|item| !item.destination.ip().is_multicast())
        );
        assert!(runtime.outbound.iter().all(|item| item.frame == frame));
    }
}
