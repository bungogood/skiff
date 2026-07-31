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
    pub command: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Message {
    AppendRequest {
        leader_id: NodeId,
        term: Term,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        leader_commit: LogIndex,
        entries: Vec<Entry>,
    },
    AppendResponse {
        follower_id: NodeId,
        term: Term,
        match_index: LogIndex,
        accepted: bool,
        next_index: LogIndex,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Event {
    Message(Message),
    Durable(LogIndex),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Effect {
    Persist(Vec<Entry>),
    Send { recipient: NodeId, message: Message },
    Apply(Vec<Entry>),
}
