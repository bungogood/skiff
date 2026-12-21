use alloc::vec::Vec;
use bytes::Bytes;

pub type NodeId = u32;
pub type Term = u64;
pub type LogIndex = u64;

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
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Event {
    Campaign,
    ElectionTimeout,
    HeartbeatTimeout,
    Received { from: NodeId, message: Message },
    HardStatePersisted(HardState),
    LogDurable(LogIndex),
    ApplicationCompleted(LogIndex),
    Propose(Bytes),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Effect {
    PersistHardState(HardState),
    PersistLog(Entry),
    Send { recipient: NodeId, message: Message },
    ResetTimer(Timer),
    Apply(Vec<Entry>),
}
