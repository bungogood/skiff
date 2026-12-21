mod append_ack;
mod election;
mod progress;
mod receipt;
mod recovery;
mod replication;

use alloc::{
    collections::{BTreeMap, BTreeSet},
    vec::Vec,
};
use core::num::NonZeroU16;

use crate::{Effect, Entry, Event, HardState, LogIndex, LogRevision, Message, NodeId, Role, Term};
use election::PendingHardState;
use replication::{FollowerProgress, LiveStream, PeerProgress, PendingReplacement};

pub use recovery::RecoveryError;

#[derive(Debug)]
enum RoleState {
    Follower(Option<FollowerProgress>),
    Candidate(BTreeSet<NodeId>),
    Leader(BTreeMap<NodeId, PeerProgress>),
}

#[derive(Debug)]
enum PendingWrite {
    HardState(PendingHardState),
    ReplaceSuffix(PendingReplacement),
}

#[derive(Debug)]
struct LogState {
    entries: Vec<Entry>,
    revision: LogRevision,
    replication_index: LogIndex,
    durable_index: LogIndex,
    commit_index: LogIndex,
    apply_requested_index: LogIndex,
    applied_index: LogIndex,
}

impl LogState {
    fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        self.entry_at(index).map(|entry| entry.term)
    }

    fn entry_at(&self, index: LogIndex) -> Option<&Entry> {
        let offset = usize::try_from(index.checked_sub(1)?).ok()?;
        self.entries.get(offset)
    }
}

#[derive(Debug)]
pub struct Node {
    id: NodeId,
    voters: BTreeSet<NodeId>,
    hard_state: HardState,
    role: RoleState,
    log: LogState,
    pending_write: Option<PendingWrite>,
    replication_window: NonZeroU16,
    multicast: Option<LiveStream>,
}

impl Node {
    pub const DEFAULT_REPLICATION_WINDOW: NonZeroU16 = NonZeroU16::new(8).unwrap();

    /// Sets the per-peer window and, in multicast mode, the live send window.
    #[must_use]
    pub fn with_replication_window(mut self, window: NonZeroU16) -> Self {
        self.replication_window = window;
        self
    }

    /// Emits new entries as group sends; peer-specific sends carry control
    /// messages and repair data.
    #[must_use]
    pub fn with_multicast_stream(mut self) -> Self {
        self.multicast = Some(LiveStream::default());
        self
    }

    #[must_use]
    pub fn id(&self) -> NodeId {
        self.id
    }

    #[must_use]
    pub fn voters(&self) -> &BTreeSet<NodeId> {
        &self.voters
    }

    #[must_use]
    pub fn hard_state(&self) -> HardState {
        self.hard_state
    }

    #[must_use]
    pub fn role(&self) -> Role {
        match self.role {
            RoleState::Follower(_) => Role::Follower,
            RoleState::Candidate(_) => Role::Candidate,
            RoleState::Leader(_) => Role::Leader,
        }
    }

    #[must_use]
    pub fn leader_id(&self) -> Option<NodeId> {
        match &self.role {
            RoleState::Follower(progress) => progress.as_ref().map(|progress| progress.leader),
            RoleState::Leader(_) => Some(self.id),
            RoleState::Candidate(_) => None,
        }
    }

    #[must_use]
    pub fn log(&self) -> &[Entry] {
        &self.log.entries
    }

    #[must_use]
    pub fn durable_index(&self) -> LogIndex {
        self.log.durable_index
    }

    #[must_use]
    pub fn commit_index(&self) -> LogIndex {
        self.log.commit_index
    }

    #[must_use]
    pub fn apply_requested_index(&self) -> LogIndex {
        self.log.apply_requested_index
    }

    #[must_use]
    pub fn applied_index(&self) -> LogIndex {
        self.log.applied_index
    }

    #[must_use]
    pub fn peer_match_index(&self, peer: NodeId) -> Option<LogIndex> {
        let RoleState::Leader(peers) = &self.role else {
            return None;
        };
        peers.get(&peer).map(|progress| progress.match_index)
    }

    pub fn step(&mut self, event: Event) -> Vec<Effect> {
        match (&self.pending_write, event) {
            (_, Event::ApplicationCompleted(index)) => self.application_completed(index),
            (Some(PendingWrite::ReplaceSuffix(_)), Event::LogSuffixReplaced(revision)) => {
                self.log_suffix_replaced(revision)
            }
            (Some(PendingWrite::HardState(_)), Event::HardStatePersisted(state)) => {
                self.hard_state_persisted(state)
            }
            (Some(PendingWrite::HardState(_)), Event::LogDurable { revision, through }) => {
                self.record_durable(revision, through);
                Vec::new()
            }
            // A cut changes the meaning of log indexes. An ordinary append
            // completion cannot be used as evidence of replacement durability.
            (Some(_), _) | (None, Event::HardStatePersisted(_) | Event::LogSuffixReplaced(_)) => {
                Vec::new()
            }
            (None, Event::Campaign | Event::ElectionTimeout) => self.start_campaign(),
            (None, Event::HeartbeatTimeout) => self.heartbeat_timeout(),
            (None, Event::ReportAppendProgress) => self.report_append_progress(),
            (None, Event::FlushRepairs) => self.flush_append_repairs(),
            (None, Event::Received { from, message }) => self.receive(from, message),
            (None, Event::LogSubmitted { revision, through }) => {
                self.log_submitted(revision, through)
            }
            (None, Event::LogDurable { revision, through }) => self.log_durable(revision, through),
        }
    }

    fn receive(&mut self, from: NodeId, message: Message) -> Vec<Effect> {
        if from == self.id || !self.voters.contains(&from) {
            return Vec::new();
        }
        match message {
            Message::RequestVote {
                term,
                last_log_index,
                last_log_term,
            } => self.request_vote(from, term, last_log_index, last_log_term),
            Message::VoteResponse { term, granted } => {
                self.handle_vote_response(from, term, granted)
            }
            message @ Message::AppendEntries { term, .. } => {
                self.append_entries(from, term, message)
            }
            Message::AppendResponse {
                term,
                accepted,
                match_index,
                retry_index,
            } => self.append_response(from, term, accepted, match_index, retry_index),
            Message::AppendReceipt { term, through } => self.append_receipt(from, term, through),
            Message::AppendGap {
                term,
                first,
                through,
            } => self.repair_append_gap(from, term, first, through),
        }
    }

    pub(super) fn last_log_index(&self) -> LogIndex {
        self.log.entries.last().map_or(0, |entry| entry.index)
    }

    pub(super) fn last_durable_position(&self) -> (Term, LogIndex) {
        (
            self.log.term_at(self.log.durable_index).unwrap_or(0),
            self.log.durable_index,
        )
    }

    pub(super) fn other_voters(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.voters
            .iter()
            .copied()
            .filter(|voter| *voter != self.id)
    }

    pub(super) fn quorum(&self) -> usize {
        self.voters.len() / 2 + 1
    }
}
