use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use skiff_core::{Effect, Entry, Event, LogIndex, Node, NodeId, ProposalError, Role, Term};
use skiff_transport::DatagramTransport;
use skiff_transport::protocol;

use crate::{
    snapshot::{Checkpoint, SnapshotDecoder, Transfer},
    telemetry::Telemetry,
};

mod checkpoints;
mod effects;
mod history;
mod inbound;
mod outbound;
mod persistence;
mod timers;
use history::{HistoryReads, ReadKind};
use inbound::Inbound;
#[cfg(test)]
use inbound::RECEIVE_BATCH;
use outbound::OutboundQueue;
pub(crate) use persistence::{Persistence, Writer, WriterLimits, max_wal_record_bytes};
use timers::Timers;

const WAL_COMPLETIONS_PER_TURN: usize = 64;
const IDLE_SLEEP: Duration = Duration::from_millis(1);
const METRICS_SNAPSHOT_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug)]
pub(crate) struct RuntimeConfig {
    pub(crate) election_timeout: (Duration, Duration),
    pub(crate) heartbeat_interval: Duration,
    pub(crate) multicast_group: Option<SocketAddr>,
    pub(crate) append_frame_bytes: usize,
    pub(crate) busy_poll: bool,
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

    fn next_proposal(&mut self, _node: &Node) -> Option<(u64, Bytes)> {
        None
    }

    fn proposal_admission(&mut self, _id: u64, _entry: Option<&Entry>) {}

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
    #[cfg(test)]
    applied_entries: Vec<Entry>,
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
        #[cfg(test)]
        self.applied_entries.extend_from_slice(entries);
        Ok(self.applied)
    }
}

impl ContiguousApplication {
    #[cfg(test)]
    pub(crate) fn applied_index(&self) -> LogIndex {
        self.applied
    }
}

struct CommitSample {
    term: Term,
    index: LogIndex,
    admitted: Instant,
}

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
    inbound: Inbound,
    effects: VecDeque<Effect>,
    history: Option<HistoryReads>,
    replay_entries: Vec<Entry>,
    busy_poll: bool,
    append_frame_bytes: usize,
    outbound: OutboundQueue,
    multicast_group: Option<SocketAddr>,
    timers: Timers,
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
        let timers = Timers::new(config, node.id())?;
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
        let runtime = Self {
            node,
            transport,
            storage,
            peers,
            sources,
            application,
            snapshots: None,
            commit_sample: None,
            inbound: Inbound::default(),
            effects: VecDeque::new(),
            history: None,
            replay_entries: Vec::new(),
            busy_poll: config.busy_poll,
            append_frame_bytes: config.append_frame_bytes,
            outbound: OutboundQueue::default(),
            multicast_group: config.multicast_group,
            timers,
            telemetry,
        };
        runtime.observe_metrics();
        Ok(runtime)
    }

    pub(crate) fn with_history_reads<E: fmt::Display>(
        mut self,
        read: impl FnMut(std::ops::Range<LogIndex>) -> Result<(u64, Vec<Entry>), E> + Send + 'static,
    ) -> std::io::Result<Self> {
        self.history = Some(HistoryReads::spawn(read)?);
        Ok(self)
    }

    pub(crate) fn with_snapshot_transfer(
        mut self,
        transfer: Option<Transfer<A::SnapshotState>>,
    ) -> Self {
        self.snapshots = transfer;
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
            if now >= self.timers.heartbeat_deadline {
                self.deliver(Event::HeartbeatTimeout)?;
            }
        } else if now >= self.timers.election_deadline && self.storage.control_ready() {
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
        if let Some((id, command)) = self.application.next_proposal(&self.node) {
            let admitted = self.submit_with(command, |application, entry| {
                application.proposal_admission(id, Some(entry));
            })?;
            if !admitted {
                self.application.proposal_admission(id, None);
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

    fn deliver(&mut self, event: Event) -> Result<(), RuntimeError> {
        self.step(event);
        self.queue_effects(None)?;
        self.flush_outbound()
    }

    fn step(&mut self, event: Event) {
        let serving_term = self.serving_term();
        self.node.step_into(event, &mut self.effects);
        self.after_step(serving_term);
    }

    fn serving_term(&self) -> Option<Term> {
        self.snapshots
            .as_ref()
            .filter(|_| self.node.role() == Role::Leader)
            .map(|_| self.node.hard_state().current_term)
    }

    fn after_step(&mut self, serving_term: Option<Term>) {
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
    fn submit_proposal(&mut self, command: Bytes) -> Result<bool, RuntimeError> {
        self.submit_with(command, |_, _| {})
    }

    fn submit_with(
        &mut self,
        command: Bytes,
        on_admission: impl FnOnce(&mut A, &Entry),
    ) -> Result<bool, RuntimeError> {
        if !self.storage.ready() {
            self.telemetry
                .proposal_deferred(self.storage.blocked_reason().unwrap_or("wal"));
            return Ok(false);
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
                on_admission(&mut self.application, entry);
                if let Some(completion) =
                    self.storage.append(revision, std::slice::from_ref(entry))?
                {
                    self.deliver(completion.report(&self.telemetry))?;
                } else {
                    self.storage.flush()?;
                    self.deliver(Event::LogSubmitted { revision, through })?;
                }
                Ok(true)
            }
            Err(ProposalError::Retry(_)) => {
                self.telemetry.proposal_deferred("raft_retry");
                Ok(false)
            }
            Err(ProposalError::NotLeader { .. }) => {
                self.telemetry.proposal_deferred("not_leader");
                Ok(false)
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

    fn replay_in_flight(&self) -> bool {
        self.history
            .as_ref()
            .is_some_and(|history| history.replay_pending)
    }

    fn start_cold_repair(&mut self) -> Result<(), RuntimeError> {
        if let Some(history) = &mut self.history {
            history.start_repair(|repair| {
                self.node
                    .accepts_append(repair)
                    .then(|| repair.through.min(self.node.durable_index()))
            })?;
        }
        Ok(())
    }

    fn poll_history(&mut self) -> Result<(), RuntimeError> {
        let Some(history) = &mut self.history else {
            return Ok(());
        };
        if !history.in_flight() && !self.node.prefix_read_pending() {
            return Ok(());
        }
        let Some(result) = history.poll()? else {
            return Ok(());
        };
        match result.kind {
            ReadKind::Repair(repair) => {
                self.telemetry.repair_read(result.duration);
                if !self.node.accepts_append(repair) {
                    return Ok(());
                }
                let (_, entries) = result.entries.map_err(|error| {
                    RuntimeError::new(format!("cold replication read failed: {error}"))
                })?;
                self.send_cold_append(repair, &entries)
            }
            ReadKind::Prefix => {
                self.node
                    .complete_prefix_read(result.entries, &mut self.effects);
                self.queue_effects(None)?;
                self.flush_outbound()
            }
            ReadKind::Replay => {
                self.telemetry.replay_read(result.duration);
                let (_, entries) = result.entries.map_err(|error| {
                    RuntimeError::new(format!("committed log read failed: {error}"))
                })?;
                let completed = self
                    .application
                    .apply(&entries)
                    .map_err(|error| RuntimeError::caused_by("application", error))?;
                self.deliver(Event::ApplicationCompleted(completed))
            }
        }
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
        self.telemetry
            .queue_charge(self.outbound.charge(), self.storage.pending_bytes());
    }
}

#[cfg(test)]
mod correctness_harness;

#[cfg(test)]
mod tests;
