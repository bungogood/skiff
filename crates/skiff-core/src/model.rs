use alloc::vec::Vec;
use bytes::Bytes;

pub type NodeId = u32;
pub type Term = u64;
pub type LogIndex = u64;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LogPosition {
    pub index: LogIndex,
    pub term: Term,
}

/// Identifies a log history within one running node. Recovery starts a new
/// instance; completions from the previous instance must not be delivered.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LogRevision(u64);

impl LogRevision {
    pub const INITIAL: Self = Self(0);

    pub(crate) fn next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct HardState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    pub index: LogIndex,
    pub term: Term,
    pub command: Bytes,
}

impl Entry {
    #[must_use]
    pub const fn position(&self) -> LogPosition {
        LogPosition {
            index: self.index,
            term: self.term,
        }
    }

    /// Conservatively charge the entry independent of transport packing.
    #[must_use]
    pub fn replication_bytes(&self) -> u64 {
        Self::replication_bytes_for(self.command.len())
    }

    /// The same charge when inspecting a stored entry without owning its body.
    #[must_use]
    pub const fn replication_bytes_for(command_len: usize) -> u64 {
        10 + command_len as u64
    }
}

/// An entry and its cumulative replication byte position in the durable log.
#[derive(Clone, Debug)]
pub struct HistoryEntry {
    pub entry: Entry,
    pub byte_end: u64,
}

/// Work performed by the history reader since its last metrics observation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct HistoryReadStats {
    pub pages_loaded: u64,
    pub load_nanoseconds: u64,
}

/// Random access to evicted log entries; a read must never consult a new revision's cache.
pub trait LogHistory: core::fmt::Debug {
    /// Reads an entry the caller knows exists. Prefetch must stop at `through`.
    ///
    /// # Errors
    ///
    /// Returns an error if the entry is unreadable or missing.
    fn read(
        &self,
        index: LogIndex,
        through: LogIndex,
    ) -> Result<HistoryEntry, alloc::string::String>;

    /// Reads the term and exclusive byte end without retaining the command.
    ///
    /// # Errors
    ///
    /// Returns an error if the entry is unreadable or missing.
    fn metadata(
        &self,
        index: LogIndex,
        through: LogIndex,
    ) -> Result<(Term, u64), alloc::string::String> {
        let entry = self.read(index, through)?;
        Ok((entry.entry.term, entry.byte_end))
    }

    /// Narrows a byte-budget search using positions already indexed by storage.
    /// The lower bound must fit, and any upper bound below `through` must not
    /// fit. Both bounds are within `after..=through`.
    ///
    /// # Errors
    ///
    /// Returns an error if the index is unavailable.
    fn window_bounds(
        &self,
        after: LogIndex,
        through: LogIndex,
        _byte_end: u64,
    ) -> Result<(LogIndex, LogIndex), alloc::string::String> {
        Ok((after, through))
    }

    /// Takes accumulated page-load statistics without doing any storage I/O.
    fn take_read_stats(&self) -> HistoryReadStats {
        HistoryReadStats::default()
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RecoveredState {
    pub hard_state: HardState,
    pub log: Vec<Entry>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Timer {
    Election,
    Heartbeat,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Message {
    RequestVote {
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    VoteResponse {
        term: Term,
        granted: bool,
    },
    AppendEntries {
        term: Term,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        leader_commit: LogIndex,
        entry: Option<Entry>,
    },
    AppendResponse {
        term: Term,
        accepted: bool,
        match_index: LogIndex,
        retry_index: LogIndex,
    },
    /// A matching prefix retained in memory. This is not a durable ACK.
    AppendReceipt {
        term: Term,
        through: LogIndex,
    },
    /// Solicits the oldest missing range below the leader's live frontier.
    AppendProbe {
        term: Term,
        through: LogIndex,
    },
    /// Requests a missing range before an out-of-order append.
    AppendGap {
        term: Term,
        first: LogIndex,
        through: LogIndex,
    },
    /// The current leader can supply its retained boundary on a bulk stream.
    SnapshotOffer {
        term: Term,
        position: LogPosition,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Event {
    Campaign,
    ElectionTimeout,
    HeartbeatTimeout,
    /// Flushes advisory receipts and gap requests after a receive batch.
    ReportAppendProgress,
    /// Routes the validated repair requests collected in one receive batch.
    FlushRepairs,
    Received {
        from: NodeId,
        message: Message,
    },
    HardStatePersisted(HardState),
    /// The leader has queued this contiguous prefix for local persistence.
    /// It can be sent to peers, but cannot be committed by this event.
    LogSubmitted {
        revision: LogRevision,
        through: LogIndex,
    },
    LogDurable {
        revision: LogRevision,
        through: LogIndex,
    },
    /// Storage has discarded the old suffix and made this replacement durable.
    LogSuffixReplaced(LogRevision),
    ApplicationCompleted(LogIndex),
    /// Request the next batch if committed entries remain to be applied.
    ResumeApplication,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProposalError {
    NotLeader {
        leader: Option<NodeId>,
        command: Bytes,
    },
    Retry(Bytes),
    LogFull,
    HistoryReadFailed(alloc::string::String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Write {
    HardState(HardState),
    Append(LogRevision, Entry),
    /// Replace at this entry's index, after previous appends have completed.
    ReplaceSuffix(LogRevision, Entry),
}

impl Write {
    /// A barrier must complete before further appends may be submitted.
    #[must_use]
    pub const fn is_barrier(&self) -> bool {
        match self {
            Self::Append(..) => false,
            Self::HardState(_) | Self::ReplaceSuffix(..) => true,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Effect {
    /// Stop processing effects and fail the node after a durable log read error.
    HistoryReadFailed(alloc::string::String),
    Persist(Write),
    Send {
        recipient: NodeId,
        message: Message,
    },
    /// A peer needs the compacted prefix before append repair can resume.
    SnapshotRequired {
        recipient: NodeId,
        term: Term,
        position: LogPosition,
    },
    ReceiveSnapshot {
        leader: NodeId,
        term: Term,
        position: LogPosition,
    },
    /// Publish one new append to the multicast group.
    MulticastAppend(Message),
    /// Replay an existing append on the group during retry or prefix search.
    MulticastReplay(Message),
    /// Fill a requested gap. Share the append on the group when the gap
    /// overlaps across voters; otherwise send to the requesting voter.
    Repair {
        recipient: Option<NodeId>,
        message: Message,
    },
    ReadColdAppend(ColdAppend),
    ResetTimer(Timer),
    /// Apply the requested committed range `(after, through]`.
    Apply {
        after: LogIndex,
        through: LogIndex,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AppendRoute {
    Peer(NodeId),
    MulticastLive,
    MulticastRetry,
    /// Directed to one follower, or shared on the group for overlapping gaps.
    GapRepair(Option<NodeId>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ColdAppend {
    pub route: AppendRoute,
    pub term: Term,
    pub revision: LogRevision,
    pub leader_commit: LogIndex,
    pub after: LogIndex,
    pub through: LogIndex,
    /// The snapshot anchor need not have a physical record.
    pub anchor_term: Option<Term>,
}
