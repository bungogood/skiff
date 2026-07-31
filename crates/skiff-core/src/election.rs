use std::collections::BTreeSet;

use crate::{HardState, LogIndex, NodeId, Term};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ElectionMessage {
    RequestVote {
        candidate_id: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    VoteResponse {
        voter_id: NodeId,
        term: Term,
        granted: bool,
    },
    Heartbeat {
        leader_id: NodeId,
        term: Term,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ElectionEvent {
    ElectionTimeout,
    HeartbeatTimeout,
    Message(ElectionMessage),
    HardStatePersisted(HardState),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ElectionEffect {
    PersistHardState(HardState),
    Send {
        recipient: NodeId,
        message: ElectionMessage,
    },
    ResetElectionTimer,
    ResetHeartbeatTimer,
}

#[derive(Clone, Copy, Debug)]
enum AfterPersist {
    Campaign,
    Vote { candidate_id: NodeId, granted: bool },
    AcceptHeartbeat { leader_id: NodeId },
    StepDown,
}

#[derive(Clone, Copy, Debug)]
struct Pending {
    state: HardState,
    after: AfterPersist,
}

#[derive(Debug)]
pub struct Election {
    id: NodeId,
    voters: BTreeSet<NodeId>,
    hard_state: HardState,
    role: Role,
    leader_id: Option<NodeId>,
    last_log_index: LogIndex,
    last_log_term: Term,
    votes: BTreeSet<NodeId>,
    pending: Option<Pending>,
}

impl Election {
    #[must_use]
    pub fn new(
        id: NodeId,
        voter_ids: impl IntoIterator<Item = NodeId>,
        hard_state: HardState,
        last_log_index: LogIndex,
        last_log_term: Term,
    ) -> Option<Self> {
        if id == 0
            || hard_state.voted_for == Some(0)
            || (hard_state.current_term == 0 && hard_state.voted_for.is_some())
            || (last_log_index == 0) != (last_log_term == 0)
        {
            return None;
        }
        let mut voters = BTreeSet::from([id]);
        for voter_id in voter_ids {
            if voter_id == 0 || !voters.insert(voter_id) {
                return None;
            }
        }
        if voters.len() < 2
            || hard_state
                .voted_for
                .is_some_and(|vote| !voters.contains(&vote))
        {
            return None;
        }
        Some(Self {
            id,
            voters,
            hard_state,
            role: Role::Follower,
            leader_id: None,
            last_log_index,
            last_log_term,
            votes: BTreeSet::new(),
            pending: None,
        })
    }

    #[must_use]
    pub fn role(&self) -> Role {
        self.role
    }

    #[must_use]
    pub fn hard_state(&self) -> HardState {
        self.hard_state
    }

    #[must_use]
    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    pub fn step(&mut self, event: ElectionEvent) -> Vec<ElectionEffect> {
        if self.pending.is_some() && !matches!(event, ElectionEvent::HardStatePersisted(_)) {
            return Vec::new();
        }
        match event {
            ElectionEvent::ElectionTimeout => self.start_campaign(),
            ElectionEvent::HeartbeatTimeout => self.heartbeat_timeout(),
            ElectionEvent::Message(message) => self.handle_message(message),
            ElectionEvent::HardStatePersisted(state) => self.hard_state_persisted(state),
        }
    }

    fn start_campaign(&mut self) -> Vec<ElectionEffect> {
        if self.role == Role::Leader {
            return Vec::new();
        }
        let Some(term) = self.hard_state.current_term.checked_add(1) else {
            return Vec::new();
        };
        self.request_persist(
            HardState {
                current_term: term,
                voted_for: Some(self.id),
            },
            AfterPersist::Campaign,
        )
    }

    fn heartbeat_timeout(&self) -> Vec<ElectionEffect> {
        if self.role != Role::Leader {
            return Vec::new();
        }
        let mut effects = self.heartbeat_messages();
        effects.push(ElectionEffect::ResetHeartbeatTimer);
        effects
    }

    fn handle_message(&mut self, message: ElectionMessage) -> Vec<ElectionEffect> {
        match message {
            ElectionMessage::RequestVote {
                candidate_id,
                term,
                last_log_index,
                last_log_term,
            } => self.request_vote(candidate_id, term, last_log_index, last_log_term),
            ElectionMessage::VoteResponse {
                voter_id,
                term,
                granted,
            } => self.vote_response(voter_id, term, granted),
            ElectionMessage::Heartbeat { leader_id, term } => self.heartbeat(leader_id, term),
        }
    }

    fn request_vote(
        &mut self,
        candidate_id: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    ) -> Vec<ElectionEffect> {
        if term == 0 || !self.voters.contains(&candidate_id) {
            return Vec::new();
        }
        if term < self.hard_state.current_term {
            return vec![self.vote_response_effect(candidate_id, false)];
        }
        let up_to_date =
            (last_log_term, last_log_index) >= (self.last_log_term, self.last_log_index);
        if term > self.hard_state.current_term {
            let granted = up_to_date;
            return self.request_persist(
                HardState {
                    current_term: term,
                    voted_for: granted.then_some(candidate_id),
                },
                AfterPersist::Vote {
                    candidate_id,
                    granted,
                },
            );
        }

        let can_vote =
            self.hard_state.voted_for.is_none() || self.hard_state.voted_for == Some(candidate_id);
        if !up_to_date || !can_vote {
            return vec![self.vote_response_effect(candidate_id, false)];
        }
        if self.hard_state.voted_for == Some(candidate_id) {
            return vec![
                self.vote_response_effect(candidate_id, true),
                ElectionEffect::ResetElectionTimer,
            ];
        }
        self.request_persist(
            HardState {
                current_term: term,
                voted_for: Some(candidate_id),
            },
            AfterPersist::Vote {
                candidate_id,
                granted: true,
            },
        )
    }

    fn vote_response(
        &mut self,
        voter_id: NodeId,
        term: Term,
        granted: bool,
    ) -> Vec<ElectionEffect> {
        if term == 0 || !self.voters.contains(&voter_id) || voter_id == self.id {
            return Vec::new();
        }
        if term > self.hard_state.current_term {
            return self.request_persist(
                HardState {
                    current_term: term,
                    voted_for: None,
                },
                AfterPersist::StepDown,
            );
        }
        if term != self.hard_state.current_term || self.role != Role::Candidate || !granted {
            return Vec::new();
        }
        self.votes.insert(voter_id);
        if self.votes.len() < self.quorum() {
            return Vec::new();
        }
        self.become_leader()
    }

    fn heartbeat(&mut self, leader_id: NodeId, term: Term) -> Vec<ElectionEffect> {
        if term == 0
            || !self.voters.contains(&leader_id)
            || leader_id == self.id
            || term < self.hard_state.current_term
        {
            return Vec::new();
        }
        if term > self.hard_state.current_term {
            return self.request_persist(
                HardState {
                    current_term: term,
                    voted_for: None,
                },
                AfterPersist::AcceptHeartbeat { leader_id },
            );
        }
        self.role = Role::Follower;
        self.leader_id = Some(leader_id);
        self.votes.clear();
        vec![ElectionEffect::ResetElectionTimer]
    }

    fn hard_state_persisted(&mut self, state: HardState) -> Vec<ElectionEffect> {
        let Some(pending) = self.pending else {
            return Vec::new();
        };
        if state != pending.state {
            return Vec::new();
        }
        self.pending = None;
        self.hard_state = state;
        match pending.after {
            AfterPersist::Campaign => {
                self.role = Role::Candidate;
                self.leader_id = None;
                self.votes = BTreeSet::from([self.id]);
                if self.votes.len() >= self.quorum() {
                    return self.become_leader();
                }
                let mut effects = self
                    .other_voters()
                    .map(|recipient| ElectionEffect::Send {
                        recipient,
                        message: ElectionMessage::RequestVote {
                            candidate_id: self.id,
                            term: self.hard_state.current_term,
                            last_log_index: self.last_log_index,
                            last_log_term: self.last_log_term,
                        },
                    })
                    .collect::<Vec<_>>();
                effects.push(ElectionEffect::ResetElectionTimer);
                effects
            }
            AfterPersist::Vote {
                candidate_id,
                granted,
            } => {
                self.role = Role::Follower;
                self.leader_id = None;
                self.votes.clear();
                let mut effects = vec![self.vote_response_effect(candidate_id, granted)];
                if granted {
                    effects.push(ElectionEffect::ResetElectionTimer);
                }
                effects
            }
            AfterPersist::AcceptHeartbeat { leader_id } => {
                self.role = Role::Follower;
                self.leader_id = Some(leader_id);
                self.votes.clear();
                vec![ElectionEffect::ResetElectionTimer]
            }
            AfterPersist::StepDown => {
                self.role = Role::Follower;
                self.leader_id = None;
                self.votes.clear();
                vec![ElectionEffect::ResetElectionTimer]
            }
        }
    }

    fn request_persist(&mut self, state: HardState, after: AfterPersist) -> Vec<ElectionEffect> {
        self.pending = Some(Pending { state, after });
        vec![ElectionEffect::PersistHardState(state)]
    }

    fn become_leader(&mut self) -> Vec<ElectionEffect> {
        self.role = Role::Leader;
        self.leader_id = Some(self.id);
        self.votes.clear();
        let mut effects = self.heartbeat_messages();
        effects.push(ElectionEffect::ResetHeartbeatTimer);
        effects
    }

    fn heartbeat_messages(&self) -> Vec<ElectionEffect> {
        self.other_voters()
            .map(|recipient| ElectionEffect::Send {
                recipient,
                message: ElectionMessage::Heartbeat {
                    leader_id: self.id,
                    term: self.hard_state.current_term,
                },
            })
            .collect()
    }

    fn vote_response_effect(&self, candidate_id: NodeId, granted: bool) -> ElectionEffect {
        ElectionEffect::Send {
            recipient: candidate_id,
            message: ElectionMessage::VoteResponse {
                voter_id: self.id,
                term: self.hard_state.current_term,
                granted,
            },
        }
    }

    fn other_voters(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.voters
            .iter()
            .copied()
            .filter(|voter_id| *voter_id != self.id)
    }

    fn quorum(&self) -> usize {
        self.voters.len() / 2 + 1
    }
}
