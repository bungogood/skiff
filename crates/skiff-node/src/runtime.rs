use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::net::SocketAddr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use skiff_core::{
    Effect, Entry, Event, LogIndex, Message, Node, NodeId, ProposalError, Role, Term, Timer,
};
use skiff_transport::protocol::{
    self, APPEND_OVERHEAD_BYTES, AppendBatch, MAX_DATAGRAM_BYTES, WireDomain,
};
use skiff_transport::{
    Datagram, DatagramTransport, Error as TransportError, Frame, ReceivedDatagram, TcpTransport,
};

use crate::telemetry::Telemetry;

mod persistence;
mod pipeline_trace;
use persistence::Write;
pub(crate) use persistence::{
    DEFAULT_QUEUE_ENTRIES, LabPersistence, MAX_QUEUE_ENTRIES, Persistence, Writer, WriterLimits,
    max_wal_record_bytes,
};
use pipeline_trace::PipelineTrace;

const RECEIVE_BATCH: usize = 64;
const RECEIVE_WORK: usize = 256;
const PROPOSAL_BATCH: usize = 256;
const MAX_OUTBOUND_DATAGRAMS: usize = 1024;
const MAX_OUTBOUND_BYTES: usize = 1024 * 1024;
const MAX_PACED_OUTBOUND_BYTES: usize = 32 * 1024 * 1024;
const MAX_PACED_OUTBOUND_DATAGRAMS: usize = 32_768;
const PACED_SEND_BATCH: usize = 32;
const PACED_PRIORITY_REPAIRS: usize = PACED_SEND_BATCH / 4;
const PACED_FRAME_OVERHEAD: usize = 70;
const MAX_DEFERRED_RETRIES: u8 = 3;
const IDLE_SLEEP: Duration = Duration::from_millis(1);
const METRICS_SNAPSHOT_INTERVAL: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TransportProfile {
    UdpUnicast,
    UdpMulticast { group: SocketAddr },
    Tcp,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RuntimeConfig {
    pub(crate) election_timeout: (Duration, Duration),
    pub(crate) heartbeat_interval: Duration,
    pub(crate) transport_profile: TransportProfile,
    pub(crate) replicate_before_sync: bool,
    pub(crate) append_frame_bytes: usize,
}

impl TransportProfile {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::UdpUnicast => "udp-unicast",
            Self::UdpMulticast { .. } => "udp-multicast",
            Self::Tcp => "tcp",
        }
    }
}

#[derive(Debug)]
pub(crate) enum RuntimeError {
    Runtime(String),
    Application(String),
    Storage {
        operation: &'static str,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl RuntimeError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self::Runtime(message.into())
    }

    fn application(error: impl fmt::Display) -> Self {
        Self::Application(error.to_string())
    }

    fn storage(
        operation: &'static str,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Storage {
            operation,
            source: Box::new(source),
        }
    }
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Runtime(message) => formatter.write_str(message),
            Self::Application(message) => write!(formatter, "application failed: {message}"),
            Self::Storage { operation, source } => {
                write!(formatter, "{operation} failed: {source}")
            }
        }
    }
}

impl std::error::Error for RuntimeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage { source, .. } => Some(source.as_ref()),
            _ => None,
        }
    }
}

pub(crate) trait Application {
    type Error: fmt::Display;

    fn accepts(&self, _command: &[u8]) -> bool {
        true
    }

    fn command_progress(&self) -> Option<(u64, u64)> {
        None
    }

    fn apply(&mut self, entries: &[Entry]) -> Result<LogIndex, Self::Error>;
}

/// Minimal state-machine boundary until commands acquire application semantics.
#[derive(Debug, Default)]
pub(crate) struct ContiguousApplication {
    applied_index: LogIndex,
}

impl Application for ContiguousApplication {
    type Error = RuntimeError;

    fn apply(&mut self, entries: &[Entry]) -> Result<LogIndex, Self::Error> {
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
}

impl ContiguousApplication {
    pub(crate) fn applied_index(&self) -> LogIndex {
        self.applied_index
    }
}

struct Outbound {
    destination: SocketAddr,
    frame: Frame,
    kind: OutboundKind,
    logical_deliveries: usize,
    queued_at: Option<Instant>,
    append_range: Option<AppendRange>,
}

#[derive(Clone, Copy)]
struct AppendRange {
    term: Term,
    first: LogIndex,
    through: LogIndex,
}

#[derive(Default)]
struct GapTrace {
    reports: u8,
    live: Option<AppendRange>,
    last_live_skip: Option<(LogIndex, LogIndex)>,
}

impl GapTrace {
    fn handed_off(&mut self, range: AppendRange) {
        if let Some(previous) = self.live
            && previous.term == range.term
            && range.first > previous.through.saturating_add(1)
        {
            self.last_live_skip = Some((previous.through + 1, range.first - 1));
        }
        self.live = Some(range);
    }

    fn report(&mut self, direction: &str, peer: NodeId, message: &Message) {
        if self.reports == 8 {
            return;
        }
        let Message::AppendGap {
            term,
            first,
            through,
        } = message
        else {
            return;
        };
        self.reports += 1;
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let live_through = self
            .live
            .filter(|range| range.term == *term)
            .map(|range| range.through);
        let udp = std::fs::read_to_string("/proc/net/snmp").unwrap_or_default();
        let mut fields = udp.lines().filter_map(|line| line.strip_prefix("Udp: "));
        let rcvbuf_errors = fields
            .next()
            .zip(fields.next())
            .and_then(|(header, values)| {
                header
                    .split_whitespace()
                    .zip(values.split_whitespace())
                    .find_map(|(name, value)| (name == "RcvbufErrors").then_some(value))
            });
        eprintln!(
            "gap_trace unix_ns={time} direction={direction} peer={peer} term={term} first={first} through={through} live_through={live_through:?} last_live_skip={:?} udp_rcvbuf_errors={rcvbuf_errors:?}",
            self.last_live_skip,
        );
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum OutboundKind {
    Append,
    GapRepair,
    MulticastLive,
    MulticastReplay,
    Heartbeat,
    Keepalive,
    Control,
}

impl OutboundKind {
    fn is_heartbeat(self) -> bool {
        self == Self::Heartbeat || self == Self::Keepalive
    }
}

impl Outbound {
    fn directed_repair(&self) -> bool {
        (self.kind == OutboundKind::GapRepair || self.kind == OutboundKind::Append)
            && !self.destination.ip().is_multicast()
    }
}

struct UdpPacing {
    megabits_per_second: std::num::NonZeroU32,
    next_send: Instant,
    catch_up: bool,
    deferred_retries: u8,
    priority_repairs_sent: usize,
}

impl UdpPacing {
    fn send_time(&self, bytes: usize, datagrams: usize) -> Duration {
        let wire_bytes = bytes + datagrams * PACED_FRAME_OVERHEAD;
        let ns = (wire_bytes as u64 * 8_000).div_ceil(u64::from(self.megabits_per_second.get()));
        Duration::from_nanos(ns)
    }

    fn sent(&mut self, now: Instant, bytes: usize, datagrams: usize) {
        let interval = self.send_time(bytes, datagrams);
        let start = if self.catch_up {
            // Preserve the existing schedule when a wake is slightly late.
            // After a long idle or stall, recover at most half a batch's
            // service time so the next batch still has to wait.
            self.next_send
                .max(now.checked_sub(interval / 2).unwrap_or(now))
        } else {
            now
        };
        self.next_send = start + interval;
    }

    fn heartbeat(&mut self, backlog: bool) -> Event {
        if backlog && self.deferred_retries < MAX_DEFERRED_RETRIES {
            self.deferred_retries += 1;
            Event::HeartbeatKeepalive
        } else {
            // A lagging peer must get a retry opportunity even if another
            // peer keeps the send queue continuously busy.
            self.deferred_retries = 0;
            Event::HeartbeatTimeout
        }
    }
}

#[derive(PartialEq)]
enum AppendRoute {
    Peers(Vec<NodeId>),
    Group(SocketAddr, OutboundKind),
}

type AppendReply = (NodeId, Message);

struct TcpRepair {
    transport: TcpTransport,
    prefer_read: bool,
}

pub(crate) struct Runtime<
    T: DatagramTransport,
    S: Persistence,
    A: Application = ContiguousApplication,
> {
    node: Node,
    transport: T,
    tcp_repair: Option<TcpRepair>,
    storage: S,
    wire_domain: WireDomain,
    peers: BTreeMap<NodeId, SocketAddr>,
    sources: BTreeMap<SocketAddr, NodeId>,
    repair_sources: BTreeMap<SocketAddr, NodeId>,
    repair_group: Option<SocketAddr>,
    application: A,
    inbound: VecDeque<ReceivedDatagram>,
    inbound_tcp_repair: bool,
    inbound_appends: VecDeque<Message>,
    inbound_append_source: NodeId,
    submitted_log: Option<Event>,
    replicate_before_sync: bool,
    append_frame_bytes: usize,
    outbound: VecDeque<Outbound>,
    outbound_bytes: usize,
    outbound_logical_deliveries: usize,
    urgent_outbound: usize,
    priority_repair_outbound: usize,
    udp_pacing: Option<UdpPacing>,
    profile: TransportProfile,
    election_min: Duration,
    election_span_ms: u128,
    heartbeat_interval: Duration,
    election_generation: u64,
    election_deadline: Instant,
    heartbeat_deadline: Instant,
    telemetry: Telemetry,
    gap_trace: Option<GapTrace>,
    pipeline_trace: Option<PipelineTrace>,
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

        let node = match config.transport_profile {
            TransportProfile::UdpMulticast { .. } => node.with_multicast_stream(),
            TransportProfile::UdpUnicast | TransportProfile::Tcp => node,
        };
        let now = Instant::now();
        let election_span_ms = (election_max - election_min).as_millis().saturating_add(1);
        let wire_domain = storage.wire_domain();
        let mut runtime = Self {
            node,
            transport,
            tcp_repair: None,
            storage,
            wire_domain,
            peers,
            sources,
            repair_sources: BTreeMap::new(),
            repair_group: None,
            application,
            inbound: VecDeque::new(),
            inbound_tcp_repair: false,
            inbound_appends: VecDeque::new(),
            inbound_append_source: 0,
            submitted_log: None,
            replicate_before_sync: config.replicate_before_sync,
            append_frame_bytes: config.append_frame_bytes,
            outbound: VecDeque::new(),
            outbound_bytes: 0,
            outbound_logical_deliveries: 0,
            urgent_outbound: 0,
            priority_repair_outbound: 0,
            udp_pacing: None,
            profile: config.transport_profile,
            election_min,
            election_span_ms,
            heartbeat_interval,
            election_generation: 0,
            election_deadline: now,
            heartbeat_deadline: now + heartbeat_interval,
            telemetry,
            gap_trace: std::env::var_os("SKIFF_TRACE_FIRST_GAPS").map(|_| GapTrace::default()),
            pipeline_trace: std::env::var_os("SKIFF_TRACE_PIPELINE")
                .map(|_| PipelineTrace::default()),
        };
        runtime.reset_election_timer(now);
        runtime.observe_metrics();
        Ok(runtime)
    }

    pub(crate) fn with_udp_pacing(
        mut self,
        megabits_per_second: std::num::NonZeroU32,
        catch_up: bool,
    ) -> Self {
        self.udp_pacing = Some(UdpPacing {
            megabits_per_second,
            next_send: Instant::now(),
            catch_up,
            deferred_retries: 0,
            priority_repairs_sent: 0,
        });
        self
    }

    pub(crate) fn with_tcp_repair(mut self, transport: TcpTransport) -> Self {
        self.tcp_repair = Some(TcpRepair {
            transport,
            prefer_read: false,
        });
        self
    }

    pub(crate) fn with_repair_group(
        mut self,
        group: SocketAddr,
        sources: BTreeMap<SocketAddr, NodeId>,
    ) -> Self {
        self.repair_group = Some(group);
        self.repair_sources = sources;
        self
    }

    pub(crate) fn run(
        &mut self,
        duration: Option<Duration>,
        proposals: Vec<Bytes>,
    ) -> Result<(), RuntimeError> {
        if let Some((index, proposal)) = proposals
            .iter()
            .enumerate()
            .find(|(_, proposal)| proposal.len() > self.append_frame_bytes - APPEND_OVERHEAD_BYTES)
        {
            return Err(RuntimeError::new(format!(
                "proposal {} is {} bytes; maximum is {} bytes",
                index + 1,
                proposal.len(),
                self.append_frame_bytes - APPEND_OVERHEAD_BYTES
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
        let mut proposals = VecDeque::from(proposals);
        let mut next_snapshot = started;
        loop {
            while self.poll_storage(Duration::ZERO)? {}
            if end.is_some_and(|deadline| Instant::now() >= deadline) {
                let writes = self.storage.pending();
                if writes != 0 {
                    return Err(RuntimeError::new(format!(
                        "timed shutdown with {writes} pending storage write(s), {} pending proposal(s) and {} outbound datagram(s)",
                        proposals.len(),
                        self.outbound.len()
                    )));
                }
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
            let receive_needs_poll = self.receive()?;
            let now = Instant::now();
            let mut proposal_batch_full = false;
            if self.node.role() == Role::Leader {
                if now >= self.heartbeat_deadline {
                    self.heartbeat()?;
                }
                let available = proposals.len();
                for _ in 0..available.min(PROPOSAL_BATCH) {
                    let proposal = proposals.pop_front().expect("proposal is queued");
                    if let Some(retry) = self.submit_proposal(proposal)? {
                        proposals.push_front(retry);
                        break;
                    }
                }
                self.storage.flush()?;
                if let Some(submitted) = self.submitted_log.take() {
                    self.deliver(submitted)?;
                }
                let admitted = available - proposals.len();
                self.telemetry.proposals_admitted(admitted);
                proposal_batch_full = admitted == PROPOSAL_BATCH;
            } else if now >= self.election_deadline && self.storage.ready() {
                self.deliver(Event::ElectionTimeout)?;
            }
            if self.telemetry.enabled() && now >= next_snapshot {
                self.observe_metrics();
                next_snapshot = now + METRICS_SNAPSHOT_INTERVAL;
            }
            if (receive_needs_poll || (proposal_batch_full && !proposals.is_empty()))
                && self.storage.ready()
            {
                continue;
            }
            let mut wait = end.map_or(IDLE_SLEEP, |deadline| {
                IDLE_SLEEP.min(deadline.saturating_duration_since(Instant::now()))
            });
            if let Some(pacing) = &self.udp_pacing
                && self.outbound.len() > self.urgent_outbound
                && let Some(until_send) = pacing.next_send.checked_duration_since(Instant::now())
            {
                wait = wait.min(until_send);
            }
            self.poll_storage(wait)?;
        }
    }

    fn heartbeat(&mut self) -> Result<(), RuntimeError> {
        let backlog = self.udp_pacing.as_ref().is_some_and(|pacing| {
            self.outbound.len() > self.urgent_outbound
                && pacing.send_time(self.outbound_bytes, self.outbound.len())
                    >= self.heartbeat_interval / 4
        });
        let heartbeat = self
            .udp_pacing
            .as_mut()
            .map_or(Event::HeartbeatTimeout, |pacing| pacing.heartbeat(backlog));
        if backlog && heartbeat == Event::HeartbeatTimeout {
            self.deliver(Event::HeartbeatKeepalive)?;
        }
        self.deliver(heartbeat)
    }

    pub(crate) fn node(&self) -> &Node {
        &self.node
    }

    pub(crate) fn application(&self) -> &A {
        &self.application
    }

    fn receive(&mut self) -> Result<bool, RuntimeError> {
        let polled_socket =
            self.inbound.is_empty() && (self.inbound_appends.is_empty() || !self.storage.ready());
        // Keep one raw batch in userspace even if the writer is full or
        // has paused a decoded packet partway through. Only delivery into
        // the Raft core is allowed to consume writer credit.
        if polled_socket {
            self.poll_inbound()?;
        }
        let full = self.inbound.len() == RECEIVE_BATCH;
        let mut saw_append = false;
        let mut saw_gap = false;
        let mut processed = 0;
        let mut decoded = 0;
        let mut reply = None;
        let mut reset_election = false;
        while self.storage.ready() && processed < RECEIVE_WORK {
            if let Some(effects) = self.node.resume_append() {
                processed += 1;
                saw_append = true;
                self.trace_follower_admission();
                self.execute_receive_effects(effects, &mut reply)?;
                continue;
            }
            if let Some(message) = self.inbound_appends.pop_front() {
                processed += 1;
                decoded += 1;
                saw_append = true;
                self.receive_message(
                    self.inbound_append_source,
                    message,
                    &mut reply,
                    &mut reset_election,
                )?;
                continue;
            }
            let Some(datagram) = self.inbound.pop_front() else {
                break;
            };
            processed += 1;
            if datagram.truncated {
                self.telemetry.malformed_datagram();
                continue;
            }
            let primary_source = self.sources.get(&datagram.source);
            let Some(&from) = primary_source.or_else(|| self.repair_sources.get(&datagram.source))
            else {
                self.telemetry.unauthenticated_datagram();
                continue;
            };
            let Ok(message) = protocol::decode_plain_packet_in(
                datagram.bytes,
                &mut self.inbound_appends,
                self.wire_domain,
            ) else {
                self.telemetry.malformed_datagram();
                continue;
            };
            if primary_source.is_none() || self.inbound_tcp_repair {
                let Message::AppendEntries { entry: Some(_), .. } = &message else {
                    self.inbound_appends.clear();
                    self.telemetry.malformed_datagram();
                    continue;
                };
            }
            self.inbound_append_source = from;
            if let Message::AppendEntries { .. } = message {
                saw_append = true;
            }
            if let Message::AppendGap { .. } = message {
                saw_gap = true;
            }
            decoded += 1;
            self.receive_message(from, message, &mut reply, &mut reset_election)?;
        }
        self.telemetry.messages_received(decoded);
        if reset_election {
            self.reset_election_timer(Instant::now());
        }
        self.storage.flush()?;
        if saw_append {
            let effects = self.node.step(Event::ReportAppendProgress);
            self.execute_receive_effects(effects, &mut reply)?;
        }
        if saw_gap {
            let effects = self.node.step(Event::FlushRepairs);
            self.queue_effects(effects.into(), Some(&mut reply), OutboundKind::GapRepair)?;
        }
        self.flush_append_reply(&mut reply)?;
        self.flush_outbound()?;
        // A turn that drained a saved tail did not check the socket. Poll
        // again before waiting on storage, which UDP arrivals cannot wake.
        let drained_saved_work =
            !polled_socket && self.inbound.is_empty() && self.inbound_appends.is_empty();
        Ok(full || processed == RECEIVE_WORK || drained_saved_work)
    }

    fn poll_inbound(&mut self) -> Result<(), RuntimeError> {
        let udp = &mut self.transport as &mut dyn DatagramTransport;
        let poll =
            |transport: &mut dyn DatagramTransport, inbound: &mut VecDeque<_>| match transport
                .try_receive_into(RECEIVE_BATCH, MAX_DATAGRAM_BYTES, inbound)
            {
                Ok(()) | Err(TransportError::WouldBlock) => Ok(()),
                Err(error) => Err(RuntimeError::new(format!("receive failed: {error}"))),
            };
        self.inbound_tcp_repair = false;
        let Some(tcp) = self.tcp_repair.as_mut() else {
            return poll(udp, &mut self.inbound);
        };
        // Bound each turn and alternate first choice so a repair stream
        // cannot starve live traffic or Raft control.
        tcp.prefer_read = !tcp.prefer_read;
        let prefer_tcp = tcp.prefer_read;
        let tcp = &mut tcp.transport as &mut dyn DatagramTransport;
        let (first, second) = if prefer_tcp { (tcp, udp) } else { (udp, tcp) };
        poll(first, &mut self.inbound)?;
        if self.inbound.is_empty() {
            poll(second, &mut self.inbound)?;
            self.inbound_tcp_repair = !prefer_tcp;
        } else {
            self.inbound_tcp_repair = prefer_tcp;
        }
        Ok(())
    }

    fn receive_message(
        &mut self,
        from: NodeId,
        message: Message,
        reply: &mut Option<AppendReply>,
        reset_election: &mut bool,
    ) -> Result<(), RuntimeError> {
        if let Message::AppendEntries {
            entry: Some(entry), ..
        } = &message
            && (entry.command.len() > self.append_frame_bytes - APPEND_OVERHEAD_BYTES
                || !self.application.accepts(&entry.command))
        {
            self.telemetry.malformed_datagram();
            return Ok(());
        }
        match self.node.accept_next_append(from, message) {
            Ok((revision, entry)) => {
                *reset_election = true;
                self.trace_follower_admission();
                if let Some(completion) = self.storage.submit(Write::Append(revision, entry))? {
                    let effects = self.node.step(completion.report(&self.telemetry));
                    self.execute_receive_effects(effects, reply)?;
                }
                Ok(())
            }
            Err(message) => {
                let kind = if let Message::AppendGap { .. } = message {
                    if let Some(trace) = &mut self.gap_trace {
                        trace.report("received", from, &message);
                    }
                    OutboundKind::GapRepair
                } else {
                    OutboundKind::Append
                };
                let accepted_ack = match &message {
                    Message::AppendResponse { accepted, .. } => *accepted,
                    _ => false,
                };
                let effects = self.node.step(Event::Received { from, message });
                self.trace_follower_admission();
                if accepted_ack
                    && let Some(trace) = &mut self.pipeline_trace
                    && let Some(index) = self.node.peer_match_index(from)
                {
                    trace.acknowledged(from, index);
                }
                self.queue_effects(effects.into(), Some(reply), kind)
            }
        }
    }

    fn trace_follower_admission(&mut self) {
        if let Some(trace) = &mut self.pipeline_trace
            && self.node.role() == Role::Follower
        {
            trace
                .received
                .record(self.node.last_log_index(), Duration::ZERO);
        }
    }

    fn execute_receive_effects(
        &mut self,
        effects: Vec<Effect>,
        reply: &mut Option<AppendReply>,
    ) -> Result<(), RuntimeError> {
        self.queue_effects(effects.into(), Some(reply), OutboundKind::Append)
    }

    fn deliver(&mut self, event: Event) -> Result<(), RuntimeError> {
        let effects = VecDeque::from(self.node.step(event));
        self.execute_effects(effects)
    }

    fn submit_proposal(&mut self, command: Bytes) -> Result<Option<Bytes>, RuntimeError> {
        if !self.storage.ready() {
            self.telemetry
                .proposal_deferred(self.storage.blocked_reason().unwrap_or("wal"));
            return Ok(Some(command));
        }
        match self.node.propose(command) {
            Ok(Effect::PersistLog { revision, entry }) => {
                let through = entry.index;
                if let Some(completion) = self.storage.submit(Write::Append(revision, entry))? {
                    self.deliver(completion.report(&self.telemetry))?;
                }
                if self.replicate_before_sync {
                    self.submitted_log = Some(Event::LogSubmitted { revision, through });
                }
                Ok(None)
            }
            Ok(_) => unreachable!("a proposal produces a log write"),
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
        let blocked = if !timeout.is_zero() && self.telemetry.enabled() {
            self.storage
                .blocked_reason()
                .map(|reason| (reason, Instant::now()))
        } else {
            None
        };
        let completion = self.storage.poll(timeout);
        if let Some((reason, started)) = blocked {
            self.telemetry
                .receive_storage_blocked(reason, started.elapsed());
        }
        let Some(completion) = completion? else {
            return Ok(false);
        };
        if let Some(trace) = &mut self.pipeline_trace {
            completion.trace_durable(&mut trace.synced);
        }
        let event = completion.report(&self.telemetry);
        self.deliver(event)?;
        Ok(true)
    }

    fn execute_effects(&mut self, effects: VecDeque<Effect>) -> Result<(), RuntimeError> {
        self.queue_effects(effects, None, OutboundKind::Append)?;
        self.flush_outbound()
    }

    fn queue_effects(
        &mut self,
        mut effects: VecDeque<Effect>,
        mut receive_reply: Option<&mut Option<AppendReply>>,
        append_kind: OutboundKind,
    ) -> Result<(), RuntimeError> {
        let mut pending = None;
        let mut recipients = Vec::new();
        while let Some(effect) = effects.pop_front() {
            match &effect {
                Effect::Send {
                    message: Message::AppendEntries { entry: Some(_), .. },
                    ..
                }
                | Effect::MulticastAppend(_)
                | Effect::MulticastRepair(_) => {}
                _ => self.finish_append_packet(pending.take(), append_kind)?,
            }
            let write = match effect {
                Effect::HistoryReadFailed(error) => {
                    return Err(RuntimeError::new(format!(
                        "durable log read failed: {error}"
                    )));
                }
                Effect::PersistHardState(state) => Write::HardState(state),
                Effect::PersistLog { revision, entry } => Write::Append(revision, entry),
                Effect::ReplaceLogSuffix { revision, entry } => {
                    Write::ReplaceSuffix(revision, entry)
                }
                Effect::Send { recipient, message } => {
                    if let Some(trace) = &mut self.gap_trace {
                        trace.report("reported", recipient, &message);
                    }
                    if let Some(reply) = receive_reply.as_deref_mut()
                        && self.defer_append_reply(reply, recipient, &message)?
                    {
                        continue;
                    }
                    self.queue_unicast(
                        recipient,
                        message,
                        &mut effects,
                        &mut recipients,
                        &mut pending,
                        append_kind,
                    )?;
                    continue;
                }
                Effect::SendKeepalive { recipient, message } => {
                    self.queue_control(recipient, &message, OutboundKind::Keepalive)?;
                    continue;
                }
                Effect::MulticastAppend(_) | Effect::MulticastRepair(_) => {
                    if let Some(reply) = receive_reply.as_deref_mut() {
                        self.flush_append_reply(reply)?;
                    }
                    self.queue_multicast(effect, &mut pending, append_kind)?;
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
                Effect::Apply(entries) => {
                    let completed = self
                        .application
                        .apply(&entries)
                        .map_err(RuntimeError::application)?;
                    effects.extend(self.node.step(Event::ApplicationCompleted(completed)));
                    continue;
                }
            };
            if write.is_barrier()
                && let Some(reply) = receive_reply.as_deref_mut()
            {
                self.flush_append_reply(reply)?;
            }
            if let Some(completion) = self.storage.submit(write)? {
                effects.extend(self.node.step(completion.report(&self.telemetry)));
            }
        }
        self.finish_append_packet(pending, append_kind)
    }

    fn defer_append_reply(
        &mut self,
        reply: &mut Option<AppendReply>,
        recipient: NodeId,
        message: &Message,
    ) -> Result<bool, RuntimeError> {
        let Message::AppendResponse {
            term,
            accepted,
            match_index,
            ..
        } = message
        else {
            self.flush_append_reply(reply)?;
            return Ok(false);
        };
        if let Some((peer, previous @ Message::AppendResponse { .. })) = reply
            && *peer == recipient
        {
            // Replays can produce one reply per entry. Keep identical replies
            // once and retain the highest already-durable success in this term.
            if previous == message {
                return Ok(true);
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
                    *previous = message.clone();
                }
                return Ok(true);
            }
        }
        self.flush_append_reply(reply)?;
        *reply = Some((recipient, message.clone()));
        Ok(true)
    }

    fn flush_append_reply(&mut self, reply: &mut Option<AppendReply>) -> Result<(), RuntimeError> {
        if let Some((recipient, message)) = reply.take() {
            self.queue_control(recipient, &message, OutboundKind::Control)?;
        }
        Ok(())
    }

    fn queue_control(
        &mut self,
        recipient: NodeId,
        message: &Message,
        kind: OutboundKind,
    ) -> Result<(), RuntimeError> {
        self.enqueue_packet(
            self.peer_address(recipient)?,
            encode(message, self.wire_domain)?,
            kind,
            1,
        )
    }

    fn queue_unicast(
        &mut self,
        recipient: NodeId,
        message: Message,
        effects: &mut VecDeque<Effect>,
        recipients: &mut Vec<NodeId>,
        pending: &mut Option<(AppendRoute, AppendBatch)>,
        append_kind: OutboundKind,
    ) -> Result<(), RuntimeError> {
        let Message::AppendEntries { entry, .. } = &message else {
            return self.queue_control(recipient, &message, OutboundKind::Control);
        };
        recipients.push(recipient);
        while let Some(Effect::Send { message: next, .. }) = effects.front() {
            if next != &message {
                break;
            }
            let Some(Effect::Send { recipient, .. }) = effects.pop_front() else {
                unreachable!("matched send effect")
            };
            recipients.push(recipient);
        }
        if entry.is_none() {
            self.route_unicast(
                recipients,
                encode(&message, self.wire_domain)?,
                OutboundKind::Heartbeat,
                1,
                None,
            )?;
            recipients.clear();
            return Ok(());
        }
        // The core groups equal sends. Share the encoded packet across the run
        // as long as every append has the same recipients.
        if let Some((AppendRoute::Peers(peers), batch)) = pending
            && peers == recipients
            && batch.try_push(&message)
        {
            recipients.clear();
            return Ok(());
        }
        self.finish_append_packet(pending.take(), append_kind)?;
        *pending = Some((
            AppendRoute::Peers(std::mem::take(recipients)),
            start_append_packet(message, self.append_frame_bytes, self.wire_domain)?,
        ));
        Ok(())
    }

    fn finish_append_packet(
        &mut self,
        pending: Option<(AppendRoute, AppendBatch)>,
        kind: OutboundKind,
    ) -> Result<(), RuntimeError> {
        let Some((route, batch)) = pending else {
            return Ok(());
        };
        let (term, mut first) = batch.start_position();
        let track_repairs = self.node.multicast_selective_repair();
        for (frame, entries) in batch.finish() {
            let through = first + (entries as u64 - 1);
            match &route {
                AppendRoute::Peers(peers) => {
                    let repair =
                        (track_repairs && kind == OutboundKind::GapRepair).then_some(AppendRange {
                            term,
                            first,
                            through,
                        });
                    self.route_unicast(peers, frame, kind, entries, repair)?;
                }
                AppendRoute::Group(group, kind) => {
                    let track = (track_repairs && *kind == OutboundKind::GapRepair)
                        || (*kind == OutboundKind::MulticastLive
                            && self.node.multicast_recovery_hold());
                    let range = track.then_some(AppendRange {
                        term,
                        first,
                        through,
                    });
                    self.enqueue_packet_with_range(
                        *group,
                        frame,
                        *kind,
                        entries * self.peers.len(),
                        range,
                    )?;
                }
            }
            first = through.saturating_add(1);
        }
        Ok(())
    }

    fn route_unicast(
        &mut self,
        recipients: &[NodeId],
        frame: Frame,
        kind: OutboundKind,
        entries: usize,
        repair: Option<AppendRange>,
    ) -> Result<(), RuntimeError> {
        let Some((&last, others)) = recipients.split_last() else {
            return Ok(());
        };
        for &recipient in others {
            let destination = self.peer_address(recipient)?;
            self.enqueue_packet_with_range(destination, frame.clone(), kind, entries, repair)?;
        }
        self.enqueue_packet_with_range(self.peer_address(last)?, frame, kind, entries, repair)
    }

    fn queue_multicast(
        &mut self,
        effect: Effect,
        pending: &mut Option<(AppendRoute, AppendBatch)>,
        append_kind: OutboundKind,
    ) -> Result<(), RuntimeError> {
        let TransportProfile::UdpMulticast { group } = self.profile else {
            return Err(RuntimeError::new(
                "multicast append requires a multicast group",
            ));
        };
        let (destination, kind, message) = match effect {
            Effect::MulticastAppend(message) => (group, OutboundKind::MulticastLive, message),
            Effect::MulticastRepair(message) => (
                self.repair_group.unwrap_or(group),
                if append_kind == OutboundKind::GapRepair {
                    OutboundKind::GapRepair
                } else {
                    OutboundKind::MulticastReplay
                },
                message,
            ),
            _ => unreachable!("matched a multicast effect"),
        };
        if kind == OutboundKind::MulticastLive
            && let Some(trace) = &mut self.pipeline_trace
            && let Message::AppendEntries {
                entry: Some(entry), ..
            } = &message
        {
            trace.eligible.record(entry.index, Duration::ZERO);
        }
        let route = AppendRoute::Group(destination, kind);
        if let Some((current, batch)) = pending
            && *current == route
            && batch.try_push(&message)
        {
            return Ok(());
        }
        self.finish_append_packet(pending.take(), append_kind)?;
        *pending = Some((
            route,
            start_append_packet(message, self.append_frame_bytes, self.wire_domain)?,
        ));
        Ok(())
    }

    fn peer_address(&self, recipient: NodeId) -> Result<SocketAddr, RuntimeError> {
        self.peers
            .get(&recipient)
            .copied()
            .ok_or_else(|| RuntimeError::new(format!("effect targeted unknown peer {recipient}")))
    }

    fn flush_outbound(&mut self) -> Result<(), RuntimeError> {
        let multicast = match self.profile {
            TransportProfile::UdpMulticast { .. } => true,
            TransportProfile::Tcp | TransportProfile::UdpUnicast => false,
        };
        while !self.outbound.is_empty() {
            let now = Instant::now();
            let sending_urgent = self.urgent_outbound != 0;
            let count = if sending_urgent {
                self.urgent_outbound
            } else if let Some(pacing) = &self.udp_pacing {
                if now < pacing.next_send {
                    break;
                }
                PACED_SEND_BATCH
            } else {
                self.outbound.len()
            };
            let (start, sent) = self.handoff_outbound(count)?;
            if sent == 0 {
                return Ok(());
            }
            let observe = self.telemetry.enabled();
            let (mut sent_bytes, mut logical_deliveries) = (0, 0);
            let (mut live_bytes, mut gap_bytes, mut replay_bytes) = (0, 0, 0);
            let (mut udp_repair_bytes, mut tcp_repair_bytes) = (0, 0);
            for outbound in self.outbound.range(start..start + sent) {
                let bytes = outbound.frame.len();
                sent_bytes += bytes;
                logical_deliveries += outbound.logical_deliveries;
                if observe {
                    match outbound.kind {
                        OutboundKind::MulticastLive => live_bytes += bytes,
                        _ if self.tcp_repair.is_some() && outbound.directed_repair() => {
                            tcp_repair_bytes += bytes;
                        }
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
            }
            self.telemetry.multicast_bytes_sent(
                live_bytes,
                gap_bytes,
                replay_bytes,
                udp_repair_bytes,
                tcp_repair_bytes,
            );
            if self.telemetry.enabled()
                && let Some(queued_at) = self
                    .outbound
                    .range(start..start + sent)
                    .filter_map(|frame| frame.queued_at)
                    .min()
            {
                self.telemetry.oldest_sent_frame_age(queued_at.elapsed());
            }
            if !sending_urgent && let Some(pacing) = &mut self.udp_pacing {
                if self.outbound.len() > sent {
                    self.telemetry
                        .paced_send_lateness(now.saturating_duration_since(pacing.next_send));
                }
                let repairs = sent.min(self.priority_repair_outbound.saturating_sub(start));
                self.priority_repair_outbound -= repairs;
                if repairs != 0 {
                    self.telemetry.priority_repairs_sent(repairs);
                }
                if repairs < sent {
                    pacing.priority_repairs_sent = 0;
                } else {
                    pacing.priority_repairs_sent += repairs;
                }
            }
            self.retire_sent(start, sent);
            if sending_urgent {
                self.urgent_outbound -= sent;
            } else if let Some(pacing) = &mut self.udp_pacing {
                pacing.sent(now, sent_bytes, sent);
            }
            self.outbound_bytes = self
                .outbound_bytes
                .checked_sub(sent_bytes)
                .expect("outbound byte accounting remains consistent");
            self.outbound_logical_deliveries = self
                .outbound_logical_deliveries
                .checked_sub(logical_deliveries)
                .expect("outbound logical delivery accounting remains consistent");
            self.telemetry
                .datagrams_sent(sent, logical_deliveries, sent_bytes);
            if self.udp_pacing.is_some() && !sending_urgent {
                break;
            }
        }
        Ok(())
    }

    fn handoff_outbound(&mut self, count: usize) -> Result<(usize, usize), RuntimeError> {
        let mut start = 0;
        let mut count = count.min(self.outbound.len());
        if let Some(tcp) = &mut self.tcp_repair {
            let repairs = self
                .outbound
                .iter()
                .take_while(|item| item.directed_repair())
                .count();
            if repairs != 0 {
                let batch = Self::outbound_datagrams(&self.outbound, 0, repairs.min(count));
                let sent = tcp
                    .transport
                    .try_send_backpressured(&batch)
                    .map_err(|error| {
                        RuntimeError::new(format!("TCP repair send failed: {error}"))
                    })?;
                if sent != 0 {
                    return Ok((0, sent));
                }
                // TCP backpressure must not block the UDP lane. Both
                // transports are still charged to the same pacer.
                start = repairs;
            }
            count = self
                .outbound
                .iter()
                .skip(start)
                .take(count)
                .take_while(|item| !item.directed_repair())
                .count();
        }
        if count == 0 {
            return Ok((0, 0));
        }
        let batch = Self::outbound_datagrams(&self.outbound, start, count);
        match self.transport.try_send(&batch) {
            Err(TransportError::WouldBlock) => Ok((start, 0)),
            Ok(sent) if sent <= count => Ok((start, sent)),
            Ok(_) => Err(RuntimeError::new(
                "transport returned an invalid send count",
            )),
            Err(error) => Err(RuntimeError::new(format!("send failed: {error}"))),
        }
    }

    fn outbound_datagrams(
        outbound: &VecDeque<Outbound>,
        start: usize,
        count: usize,
    ) -> Vec<Datagram<'_>> {
        outbound
            .range(start..start + count)
            .map(|item| Datagram {
                destination: item.destination,
                bytes: &item.frame,
            })
            .collect()
    }

    fn retire_sent(&mut self, start: usize, sent: usize) {
        for outbound in self.outbound.drain(start..start + sent) {
            if let Some(range) = outbound.append_range {
                if outbound.kind == OutboundKind::MulticastLive {
                    if let Some(trace) = &mut self.pipeline_trace {
                        trace.handed_off.record(range.through, Duration::ZERO);
                    }
                    if let Some(trace) = &mut self.gap_trace {
                        trace.handed_off(range);
                    }
                    self.node.live_send_resolved(range.term, range.through);
                } else if self.tcp_repair.is_none() || !outbound.directed_repair() {
                    let peer = self.sources.get(&outbound.destination).copied();
                    self.node
                        .repair_handed_off(range.term, peer, range.first, range.through);
                }
            }
        }
    }

    fn enqueue_packet(
        &mut self,
        destination: SocketAddr,
        frame: Frame,
        kind: OutboundKind,
        logical_deliveries: usize,
    ) -> Result<(), RuntimeError> {
        self.enqueue_packet_with_range(destination, frame, kind, logical_deliveries, None)
    }

    fn enqueue_packet_with_range(
        &mut self,
        destination: SocketAddr,
        frame: Frame,
        kind: OutboundKind,
        logical_deliveries: usize,
        append_range: Option<AppendRange>,
    ) -> Result<(), RuntimeError> {
        let heartbeat = kind.is_heartbeat();
        let urgent = self.udp_pacing.is_some()
            && (kind == OutboundKind::Control || kind == OutboundKind::Keepalive);
        let priority_repair = kind == OutboundKind::GapRepair
            && self.udp_pacing.as_ref().is_some_and(|pacing| {
                self.priority_repair_outbound + pacing.priority_repairs_sent
                    < PACED_PRIORITY_REPAIRS
            });
        let queued_at = self.telemetry.enabled().then(Instant::now);
        let (max_datagrams, max_bytes) = if self.udp_pacing.is_some() {
            // Preserve room for control and a bounded set of exact repairs.
            let reserve = if urgent {
                0
            } else if priority_repair {
                PACED_SEND_BATCH
            } else {
                PACED_SEND_BATCH + PACED_PRIORITY_REPAIRS
            };
            (
                MAX_PACED_OUTBOUND_DATAGRAMS - reserve,
                MAX_PACED_OUTBOUND_BYTES - reserve * MAX_DATAGRAM_BYTES,
            )
        } else {
            (MAX_OUTBOUND_DATAGRAMS, MAX_OUTBOUND_BYTES)
        };
        let lane = if urgent {
            0..self.urgent_outbound
        } else {
            self.urgent_outbound..self.outbound.len()
        };
        if heartbeat
            && let Some(existing) = self.outbound.range_mut(lane).rev().find(|outbound| {
                outbound.destination == destination && (!urgent || outbound.kind.is_heartbeat())
            })
            && existing.kind.is_heartbeat()
        {
            let next_bytes = self
                .outbound_bytes
                .checked_sub(existing.frame.len())
                .and_then(|total| total.checked_add(frame.len()))
                .ok_or_else(|| RuntimeError::new("outbound byte count overflow"))?;
            let next_logical_deliveries = self
                .outbound_logical_deliveries
                .checked_sub(existing.logical_deliveries)
                .and_then(|total| total.checked_add(logical_deliveries))
                .ok_or_else(|| RuntimeError::new("outbound logical delivery count overflow"))?;
            if next_bytes > max_bytes && next_bytes > self.outbound_bytes {
                if self.udp_pacing.is_some() {
                    self.telemetry.paced_queue_drop();
                    return Ok(());
                }
                return Err(RuntimeError::new(format!(
                    "outbound byte limit exceeded: {next_bytes} > {max_bytes}"
                )));
            }
            existing.frame = frame;
            existing.logical_deliveries = logical_deliveries;
            existing.queued_at = queued_at;
            self.outbound_bytes = next_bytes;
            self.outbound_logical_deliveries = next_logical_deliveries;
            return Ok(());
        }

        let Some(next_bytes) = self.reserve_outbound(frame.len(), max_datagrams, max_bytes)? else {
            if kind == OutboundKind::MulticastLive
                && let Some(range) = append_range
            {
                self.node.live_send_resolved(range.term, range.through);
            }
            return Ok(());
        };
        let next_logical_deliveries = self
            .outbound_logical_deliveries
            .checked_add(logical_deliveries)
            .ok_or_else(|| RuntimeError::new("outbound logical delivery count overflow"))?;
        let outbound = Outbound {
            destination,
            frame,
            kind,
            logical_deliveries,
            queued_at,
            append_range,
        };
        self.push_outbound(outbound, urgent, priority_repair);
        if kind == OutboundKind::MulticastLive
            && let Some(range) = append_range
            && let Some(trace) = &mut self.pipeline_trace
        {
            trace.queued.record(range.through, Duration::ZERO);
        }
        self.outbound_bytes = next_bytes;
        self.outbound_logical_deliveries = next_logical_deliveries;
        Ok(())
    }

    fn push_outbound(&mut self, outbound: Outbound, urgent: bool, priority_repair: bool) {
        if urgent {
            self.outbound.insert(self.urgent_outbound, outbound);
            self.urgent_outbound += 1;
        } else if priority_repair {
            self.outbound.insert(
                self.urgent_outbound + self.priority_repair_outbound,
                outbound,
            );
            self.priority_repair_outbound += 1;
        } else {
            self.outbound.push_back(outbound);
        }
    }

    fn reserve_outbound(
        &mut self,
        bytes: usize,
        max_datagrams: usize,
        max_bytes: usize,
    ) -> Result<Option<usize>, RuntimeError> {
        // A large replication effect can exceed the queue even on a writable
        // socket. Send the queued prefix before applying the backlog limit.
        if self.outbound.len() >= max_datagrams
            || self.outbound_bytes.saturating_add(bytes) > max_bytes
        {
            self.flush_outbound()?;
        }
        let next_bytes = self.outbound_bytes.saturating_add(bytes);
        if self.udp_pacing.is_some()
            && (self.outbound.len() >= max_datagrams || next_bytes > max_bytes)
        {
            self.telemetry.paced_queue_drop();
            return Ok(None);
        }
        if self.outbound.len() >= max_datagrams {
            return Err(RuntimeError::new(format!(
                "outbound datagram limit exceeded: {} >= {max_datagrams}",
                self.outbound.len()
            )));
        }
        if next_bytes > max_bytes {
            return Err(RuntimeError::new(format!(
                "outbound byte limit exceeded: {next_bytes} > {max_bytes}"
            )));
        }
        Ok(Some(next_bytes))
    }

    pub(crate) fn observe_metrics(&self) {
        self.telemetry
            .node_state(&self.node, self.node.applied_index());
        if let Some((commands, bytes)) = self.application.command_progress() {
            self.telemetry.command_progress(commands, bytes);
        }
        if self.telemetry.enabled() {
            for peer in self.peers.keys().copied() {
                if let Some(index) = self.node.peer_match_index(peer) {
                    self.telemetry.peer_durable_match(peer, index);
                }
            }
        }
        self.telemetry.outbound_queue(
            self.outbound.len(),
            self.outbound_logical_deliveries,
            self.outbound_bytes,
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

fn encode(message: &Message, domain: WireDomain) -> Result<Frame, RuntimeError> {
    protocol::encode_in(message, domain)
        .map_err(|error| RuntimeError::new(format!("message encoding failed: {error}")))
}

fn start_append_packet(
    message: Message,
    frame_limit: usize,
    domain: WireDomain,
) -> Result<AppendBatch, RuntimeError> {
    AppendBatch::with_frame_limit_in(message, frame_limit, domain)
        .map_err(|error| RuntimeError::new(format!("message encoding failed: {error}")))
}

#[cfg(test)]
mod correctness_harness;

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};
    use std::net::SocketAddr;
    use std::time::{Duration, Instant};

    use skiff_core::{Effect, Entry, Event, HardState, Message, Node};
    use skiff_storage::{MemoryStorage, Storage};
    use skiff_transport::protocol::{self, MAX_COMMAND_BYTES, MAX_DATAGRAM_BYTES, WireDomain};
    use skiff_transport::{
        Datagram, DatagramTransport, Error as TransportError, ReceivedDatagram, SimulatedNetwork,
    };

    use super::{
        MAX_DEFERRED_RETRIES, MAX_OUTBOUND_BYTES, MAX_OUTBOUND_DATAGRAMS, OutboundKind,
        PACED_PRIORITY_REPAIRS, PACED_SEND_BATCH, Runtime, RuntimeConfig, TransportProfile,
    };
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
        let node = Node::recover(1, [2], storage.recovered_state().unwrap()).unwrap();
        Runtime::new(
            node,
            transport,
            storage,
            BTreeMap::from([(2, "127.0.0.1:9102".parse().unwrap())]),
            RuntimeConfig {
                election_timeout: (Duration::from_millis(100), Duration::from_millis(200)),
                heartbeat_interval: Duration::from_millis(25),
                transport_profile: TransportProfile::UdpUnicast,
                replicate_before_sync: false,
                append_frame_bytes: MAX_DATAGRAM_BYTES,
            },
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
        let node = Node::recover(1, [2], storage.recovered_state().unwrap()).unwrap();
        let mut runtime = Runtime::new(
            node,
            local,
            storage,
            BTreeMap::from([(2, peer_address)]),
            RuntimeConfig {
                election_timeout: (Duration::from_millis(100), Duration::from_millis(200)),
                heartbeat_interval: Duration::from_millis(25),
                transport_profile: TransportProfile::UdpUnicast,
                replicate_before_sync: false,
                append_frame_bytes: MAX_DATAGRAM_BYTES,
            },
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
    fn disk_leader_does_not_count_a_volatile_ack() {
        // The test driver models disk publication using the in-memory fixture.
        let mut runtime = runtime(WouldBlockTransport);
        runtime.deliver(Event::ElectionTimeout).unwrap();
        runtime
            .deliver(Event::Received {
                from: 2,
                message: Message::VoteResponse {
                    term: 1,
                    granted: true,
                },
            })
            .unwrap();
        assert!(runtime.submit_proposal(vec![1].into()).unwrap().is_none());
        let ack = Message::AppendResponse {
            term: 1,
            accepted: true,
            match_index: 1,
            retry_index: 2,
        };
        for (domain, expected_commit) in [
            (WireDomain::Memory, 0),
            (WireDomain::NoStorage, 0),
            (WireDomain::Disk, 1),
        ] {
            runtime.inbound.push_back(ReceivedDatagram {
                source: "127.0.0.1:9102".parse().unwrap(),
                bytes: protocol::encode_in(&ack, domain).unwrap(),
                truncated: false,
            });
            runtime.receive().unwrap();
            assert_eq!(runtime.node().commit_index(), expected_commit);
        }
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
                .enqueue_packet(destination, vec![0].into(), OutboundKind::Append, 1)
                .unwrap();
        }
        count_runtime.flush_outbound().unwrap();
        assert_eq!(count_runtime.outbound.len(), MAX_OUTBOUND_DATAGRAMS);
        assert_eq!(count_runtime.outbound_bytes, MAX_OUTBOUND_DATAGRAMS);
        assert!(
            count_runtime
                .enqueue_packet(destination, vec![0].into(), OutboundKind::Append, 1)
                .unwrap_err()
                .to_string()
                .contains("outbound datagram limit exceeded")
        );

        let mut byte_runtime = runtime(WouldBlockTransport);
        for _ in 0..MAX_OUTBOUND_BYTES / MAX_DATAGRAM_BYTES {
            byte_runtime
                .enqueue_packet(
                    destination,
                    vec![0; MAX_DATAGRAM_BYTES].into(),
                    OutboundKind::Append,
                    1,
                )
                .unwrap();
        }
        byte_runtime.flush_outbound().unwrap();
        let retained_bytes = (MAX_OUTBOUND_BYTES / MAX_DATAGRAM_BYTES) * MAX_DATAGRAM_BYTES;
        assert_eq!(byte_runtime.outbound_bytes, retained_bytes);
        assert!(
            byte_runtime
                .enqueue_packet(
                    destination,
                    vec![0; MAX_DATAGRAM_BYTES].into(),
                    OutboundKind::Append,
                    1
                )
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
                .enqueue_packet(destination, vec![0; size].into(), OutboundKind::Append, 1)
                .unwrap();
        }

        runtime.flush_outbound().unwrap();

        assert_eq!(runtime.outbound.len(), 1);
        assert_eq!(runtime.outbound_bytes, 30);
    }

    #[test]
    fn udp_pacing_limits_append_bursts_without_blocking_control() {
        let destination = "127.0.0.1:9102".parse().unwrap();
        let network = SimulatedNetwork::default();
        let sender = network.bind("127.0.0.1:9101".parse().unwrap()).unwrap();
        let _receiver = network.bind(destination).unwrap();
        let mut runtime = runtime(sender).with_udp_pacing(1000u32.try_into().unwrap(), false);
        for _ in 0..=PACED_SEND_BATCH {
            runtime
                .enqueue_packet(destination, vec![1; 1024].into(), OutboundKind::Append, 1)
                .unwrap();
        }
        runtime.flush_outbound().unwrap();
        assert_eq!(network.pending().len(), PACED_SEND_BATCH);
        assert_eq!(runtime.outbound_bytes, 1024);

        runtime.udp_pacing.as_mut().unwrap().next_send = Instant::now() + Duration::from_secs(60);
        runtime
            .enqueue_packet(destination, vec![2].into(), OutboundKind::Control, 1)
            .unwrap();
        runtime.flush_outbound().unwrap();
        assert_eq!(network.pending().len(), PACED_SEND_BATCH + 1);
        assert_eq!(runtime.urgent_outbound, 0);
        assert_eq!(runtime.outbound.front().unwrap().frame.as_ref()[0], 1);

        runtime.udp_pacing.as_mut().unwrap().next_send = Instant::now();
        runtime.flush_outbound().unwrap();
        assert_eq!(network.pending().len(), PACED_SEND_BATCH + 2);
        assert_eq!(runtime.outbound_bytes, 0);
    }

    #[test]
    fn pacing_recovers_small_wakeup_delays_without_banking_idle_credit() {
        let mut runtime =
            runtime(WouldBlockTransport).with_udp_pacing(1000u32.try_into().unwrap(), true);
        let pacing = runtime.udp_pacing.as_mut().unwrap();
        let scheduled = pacing.next_send;
        let interval = pacing.send_time(32 * 1024, 32);
        let slightly_late = scheduled + interval / 4;

        pacing.sent(slightly_late, 32 * 1024, 32);
        assert_eq!(pacing.next_send, scheduled + interval);

        let long_after_due = scheduled + Duration::from_secs(1);
        pacing.sent(long_after_due, 32 * 1024, 32);
        assert_eq!(
            pacing.next_send.duration_since(long_after_due),
            interval - interval / 2
        );

        pacing.catch_up = false;
        pacing.sent(slightly_late, 32 * 1024, 32);
        assert_eq!(pacing.next_send, slightly_late + interval);
    }

    #[test]
    fn paced_backlog_only_defers_retries_for_a_bounded_time() {
        let mut runtime =
            runtime(WouldBlockTransport).with_udp_pacing(1000u32.try_into().unwrap(), false);
        let pacing = runtime.udp_pacing.as_mut().unwrap();
        for _ in 0..MAX_DEFERRED_RETRIES {
            assert_eq!(pacing.heartbeat(true), Event::HeartbeatKeepalive);
        }
        assert_eq!(pacing.heartbeat(true), Event::HeartbeatTimeout);
        assert_eq!(pacing.heartbeat(true), Event::HeartbeatKeepalive);
        assert_eq!(pacing.heartbeat(false), Event::HeartbeatTimeout);
        assert_eq!(pacing.deferred_retries, 0);
    }

    #[test]
    fn targeted_repairs_get_a_bounded_head_start() {
        let destination = "127.0.0.1:9102".parse().unwrap();
        let mut runtime = runtime(PartialThenBlockedTransport { sent_prefix: 1 })
            .with_udp_pacing(1000u32.try_into().unwrap(), false);
        runtime
            .enqueue_packet(destination, vec![1].into(), OutboundKind::Append, 1)
            .unwrap();
        for _ in 0..PACED_PRIORITY_REPAIRS {
            runtime
                .enqueue_packet(destination, vec![2].into(), OutboundKind::GapRepair, 1)
                .unwrap();
        }
        assert_eq!(runtime.priority_repair_outbound, PACED_PRIORITY_REPAIRS);
        assert_eq!(runtime.outbound.back().unwrap().frame.as_ref(), [1]);
        runtime.flush_outbound().unwrap();
        assert_eq!(runtime.priority_repair_outbound, PACED_PRIORITY_REPAIRS - 1);
        runtime
            .enqueue_packet(destination, vec![3].into(), OutboundKind::GapRepair, 1)
            .unwrap();
        assert_eq!(runtime.priority_repair_outbound, PACED_PRIORITY_REPAIRS - 1);
        assert_eq!(
            runtime.outbound[PACED_PRIORITY_REPAIRS - 1].frame.as_ref(),
            [1]
        );
        assert_eq!(runtime.outbound.back().unwrap().frame.as_ref(), [3]);
    }

    #[test]
    fn paced_keepalives_coalesce_without_displacing_other_control() {
        let destination = "127.0.0.1:9102".parse().unwrap();
        let mut runtime =
            runtime(WouldBlockTransport).with_udp_pacing(1000u32.try_into().unwrap(), false);
        for (value, kind) in [
            (1, OutboundKind::Keepalive),
            (2, OutboundKind::Control),
            (3, OutboundKind::Keepalive),
            (4, OutboundKind::Append),
        ] {
            runtime
                .enqueue_packet(destination, vec![value].into(), kind, 1)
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
        let mut runtime = runtime(WouldBlockTransport);
        runtime.inbound.push_back(ReceivedDatagram {
            source: "127.0.0.1:9102".parse().unwrap(),
            bytes: vec![0].into(),
            truncated: true,
        });
        assert!(runtime.receive().unwrap());
        assert!(!runtime.receive().unwrap());
    }

    #[test]
    fn coalesces_only_consecutive_per_recipient_heartbeats() {
        let destination: SocketAddr = "127.0.0.1:9102".parse().unwrap();
        let mut runtime = runtime(WouldBlockTransport);
        runtime
            .enqueue_packet(destination, vec![1; 64].into(), OutboundKind::Heartbeat, 1)
            .unwrap();
        runtime
            .enqueue_packet(destination, vec![2; 72].into(), OutboundKind::Heartbeat, 1)
            .unwrap();
        assert_eq!(runtime.outbound.len(), 1);
        assert_eq!(runtime.outbound_bytes, 72);
        assert_eq!(runtime.outbound.front().unwrap().frame.as_ref()[0], 2);

        runtime
            .enqueue_packet(destination, vec![3; 84].into(), OutboundKind::Append, 1)
            .unwrap();
        runtime
            .enqueue_packet(destination, vec![4; 64].into(), OutboundKind::Heartbeat, 1)
            .unwrap();
        runtime
            .enqueue_packet(destination, vec![5; 64].into(), OutboundKind::Append, 1)
            .unwrap();

        assert_eq!(runtime.outbound.len(), 4);
        assert_eq!(runtime.outbound_bytes, 72 + 84 + 64 + 64);
    }

    fn comparison_runtime(
        profile: TransportProfile,
    ) -> Runtime<WouldBlockTransport, MemoryStorage> {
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
            WouldBlockTransport,
            storage,
            peers,
            RuntimeConfig {
                election_timeout: (Duration::from_millis(100), Duration::from_millis(200)),
                heartbeat_interval: Duration::from_millis(25),
                transport_profile: profile,
                replicate_before_sync: false,
                append_frame_bytes: MAX_DATAGRAM_BYTES,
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
        let mut runtime = comparison_runtime(TransportProfile::UdpUnicast);

        runtime
            .execute_effects(sends(
                &[2, 3, 4],
                &[message.clone(), message.clone(), message],
            ))
            .unwrap();

        assert_eq!(runtime.outbound.len(), 3);
        assert_eq!(runtime.outbound_logical_deliveries, 3);
        assert!(
            runtime
                .outbound
                .iter()
                .all(|item| item.logical_deliveries == 1)
        );
        let frames = runtime
            .outbound
            .iter()
            .map(|item| item.frame.as_ref().as_ptr())
            .collect::<Vec<_>>();
        assert!(frames.windows(2).all(|pair| pair[0] == pair[1]));
    }

    #[test]
    fn contiguous_appends_share_packets_and_keep_logical_delivery_counts() {
        let mut runtime = comparison_runtime(TransportProfile::UdpUnicast);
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
        assert_eq!(runtime.outbound_logical_deliveries, 150);
        for (packet, count) in runtime.outbound.iter().zip([44, 44, 44, 6, 6, 6]) {
            assert_eq!(packet.logical_deliveries, count);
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
        let mut runtime = comparison_runtime(TransportProfile::UdpMulticast { group });

        runtime
            .execute_effects(VecDeque::from([Effect::MulticastAppend(message)]))
            .unwrap();

        assert_eq!(runtime.outbound.len(), 1);
        let item = runtime.outbound.front().unwrap();
        assert_eq!(item.destination, group);
        assert_eq!(item.logical_deliveries, 3);
        assert_eq!(runtime.outbound_logical_deliveries, 3);
    }

    #[test]
    fn udp_multicast_uses_the_separate_group_for_repairs() {
        let group = "239.192.0.1:9100".parse().unwrap();
        let repair = "239.192.0.2:9101".parse().unwrap();
        let mut runtime = comparison_runtime(TransportProfile::UdpMulticast { group })
            .with_repair_group(repair, BTreeMap::new());
        runtime
            .execute_effects(VecDeque::from([
                Effect::MulticastAppend(append(1)),
                Effect::MulticastRepair(append(1)),
            ]))
            .unwrap();
        assert!(
            runtime
                .outbound
                .iter()
                .map(|item| item.destination)
                .eq([group, repair])
        );
    }

    #[test]
    fn udp_multicast_keeps_live_and_replay_accounting_separate_on_one_group() {
        let group = "239.192.0.1:9100".parse().unwrap();
        let mut runtime = comparison_runtime(TransportProfile::UdpMulticast { group });
        runtime
            .execute_effects(VecDeque::from([
                Effect::MulticastAppend(append(1)),
                Effect::MulticastRepair(append(2)),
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
        let mut runtime = comparison_runtime(TransportProfile::UdpMulticast { group });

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
        assert!(
            runtime
                .outbound
                .iter()
                .all(|item| item.logical_deliveries == 1)
        );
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
