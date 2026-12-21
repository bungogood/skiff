mod election;
mod progress;
mod recovery;
mod replication;

use alloc::{
    collections::{BTreeMap, BTreeSet},
    vec::Vec,
};

use crate::{Effect, Entry, Event, HardState, LogIndex, Message, NodeId, Role, Term};
use election::PendingHardState;
use replication::{PeerProgress, PendingAck};

pub use recovery::RecoveryError;

#[derive(Debug)]
pub struct Node {
    id: NodeId,
    voters: BTreeSet<NodeId>,
    hard_state: HardState,
    role: Role,
    leader_id: Option<NodeId>,
    log: Vec<Entry>,
    durable_index: LogIndex,
    commit_index: LogIndex,
    apply_requested_index: LogIndex,
    applied_index: LogIndex,
    candidate_votes: BTreeSet<NodeId>,
    peer_progress: BTreeMap<NodeId, PeerProgress>,
    pending_hard_state: Option<PendingHardState>,
    pending_acks: Vec<PendingAck>,
    requested_commit: LogIndex,
    matched_leader: Option<(NodeId, Term)>,
    matched_index: LogIndex,
}

impl Node {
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
        self.role
    }

    #[must_use]
    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    #[must_use]
    pub fn log(&self) -> &[Entry] {
        &self.log
    }

    #[must_use]
    pub fn durable_index(&self) -> LogIndex {
        self.durable_index
    }

    #[must_use]
    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    #[must_use]
    pub fn apply_requested_index(&self) -> LogIndex {
        self.apply_requested_index
    }

    #[must_use]
    pub fn applied_index(&self) -> LogIndex {
        self.applied_index
    }

    #[must_use]
    pub fn peer_match_index(&self, peer: NodeId) -> Option<LogIndex> {
        self.peer_progress
            .get(&peer)
            .map(|progress| progress.match_index)
    }

    pub fn step(&mut self, event: Event) -> Vec<Effect> {
        if self.pending_hard_state.is_some() {
            match event {
                Event::HardStatePersisted(state) => return self.hard_state_persisted(state),
                Event::LogDurable(index) => {
                    self.record_durable(index);
                    return Vec::new();
                }
                Event::ApplicationCompleted(index) => {
                    return self.application_completed(index);
                }
                Event::Campaign
                | Event::ElectionTimeout
                | Event::HeartbeatTimeout
                | Event::Received { .. }
                | Event::Propose(_) => return Vec::new(),
            }
        }
        match event {
            Event::Campaign | Event::ElectionTimeout => self.start_campaign(),
            Event::HeartbeatTimeout => self.heartbeat_timeout(),
            Event::Received { from, message } => self.receive(from, message),
            Event::HardStatePersisted(state) => self.hard_state_persisted(state),
            Event::LogDurable(index) => self.log_durable(index),
            Event::ApplicationCompleted(index) => self.application_completed(index),
            Event::Propose(command) => self.propose(command),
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
        }
    }

    pub(super) fn become_follower(&mut self, leader: Option<NodeId>) {
        self.role = Role::Follower;
        self.leader_id = leader;
        self.candidate_votes.clear();
        self.peer_progress.clear();
    }

    pub(super) fn last_log_index(&self) -> LogIndex {
        self.log.last().map_or(0, |entry| entry.index)
    }

    pub(super) fn last_durable_position(&self) -> (Term, LogIndex) {
        (
            self.term_at(self.durable_index).unwrap_or(0),
            self.durable_index,
        )
    }

    pub(super) fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        self.entry_at(index).map(|entry| entry.term)
    }

    pub(super) fn entry_at(&self, index: LogIndex) -> Option<&Entry> {
        if index == 0 {
            return None;
        }
        self.log.get(usize::try_from(index - 1).ok()?)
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
