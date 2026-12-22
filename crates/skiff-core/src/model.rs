use alloc::vec::Vec;
use bytes::Bytes;

pub type NodeId = u32;
pub type Term = u64;
pub type LogIndex = u64;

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
    /// Requests a missing range before an out-of-order append.
    AppendGap {
        term: Term,
        first: LogIndex,
        through: LogIndex,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Event {
    Campaign,
    ElectionTimeout,
    HeartbeatTimeout,
    /// Maintain leadership while the transport still has appends queued.
    HeartbeatKeepalive,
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
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProposalError {
    NotLeader {
        leader: Option<NodeId>,
        command: Bytes,
    },
    Retry(Bytes),
    LogFull,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Effect {
    PersistHardState(HardState),
    PersistLog {
        revision: LogRevision,
        entry: Entry,
    },
    /// Replace at this entry's index, after previous appends have completed.
    ReplaceLogSuffix {
        revision: LogRevision,
        entry: Entry,
    },
    Send {
        recipient: NodeId,
        message: Message,
    },
    /// An empty append anchored at a known match or an active probe. It
    /// need not wait behind queued log data.
    SendKeepalive {
        recipient: NodeId,
        message: Message,
    },
    /// Publish one new append to the multicast group.
    MulticastAppend(Message),
    /// Send one repair append to the group, independently of the live stream.
    MulticastRepair(Message),
    ResetTimer(Timer),
    Apply(Vec<Entry>),
}
