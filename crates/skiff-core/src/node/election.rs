use alloc::{collections::BTreeSet, vec, vec::Vec};

use crate::{Effect, HardState, LogIndex, Message, NodeId, Role, Term, Timer};

use super::Node;

#[derive(Clone, Debug)]
pub(super) enum AfterHardStatePersisted {
    Campaign,
    Vote { candidate: NodeId, granted: bool },
    Append { leader: NodeId, message: Message },
    StepDown,
}

#[derive(Clone, Debug)]
pub(super) struct PendingHardState {
    pub(super) state: HardState,
    pub(super) after: AfterHardStatePersisted,
}

impl Node {
    pub(super) fn start_campaign(&mut self) -> Vec<Effect> {
        if self.role == Role::Leader {
            return Vec::new();
        }
        let Some(term) = self.hard_state.current_term.checked_add(1) else {
            return Vec::new();
        };
        self.persist_hard_state(
            HardState {
                current_term: term,
                voted_for: Some(self.id),
            },
            AfterHardStatePersisted::Campaign,
        )
    }

    pub(super) fn request_vote(
        &mut self,
        candidate: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    ) -> Vec<Effect> {
        if term == 0 {
            return Vec::new();
        }
        if term < self.hard_state.current_term {
            return vec![self.vote_reply(candidate, false)];
        }
        let up_to_date = (last_log_term, last_log_index) >= self.last_durable_position();
        if term > self.hard_state.current_term {
            let granted = up_to_date;
            return self.persist_hard_state(
                HardState {
                    current_term: term,
                    voted_for: granted.then_some(candidate),
                },
                AfterHardStatePersisted::Vote { candidate, granted },
            );
        }
        let can_vote =
            self.hard_state.voted_for.is_none() || self.hard_state.voted_for == Some(candidate);
        if !up_to_date || !can_vote {
            return vec![self.vote_reply(candidate, false)];
        }
        if self.hard_state.voted_for == Some(candidate) {
            return vec![
                self.vote_reply(candidate, true),
                Effect::ResetTimer(Timer::Election),
            ];
        }
        self.persist_hard_state(
            HardState {
                current_term: term,
                voted_for: Some(candidate),
            },
            AfterHardStatePersisted::Vote {
                candidate,
                granted: true,
            },
        )
    }

    pub(super) fn handle_vote_response(
        &mut self,
        voter: NodeId,
        term: Term,
        granted: bool,
    ) -> Vec<Effect> {
        if term > self.hard_state.current_term {
            return self.persist_hard_state(
                HardState {
                    current_term: term,
                    voted_for: None,
                },
                AfterHardStatePersisted::StepDown,
            );
        }
        if term != self.hard_state.current_term || self.role != Role::Candidate || !granted {
            return Vec::new();
        }
        self.candidate_votes.insert(voter);
        if self.candidate_votes.len() < self.quorum() {
            return Vec::new();
        }
        self.become_leader()
    }

    pub(super) fn hard_state_persisted(&mut self, state: HardState) -> Vec<Effect> {
        let Some(pending) = self.pending_hard_state.as_ref() else {
            return Vec::new();
        };
        if pending.state != state {
            return Vec::new();
        }
        let pending = self
            .pending_hard_state
            .take()
            .expect("pending state exists");
        self.hard_state = state;
        match pending.after {
            AfterHardStatePersisted::Campaign => {
                self.role = Role::Candidate;
                self.leader_id = None;
                self.candidate_votes = BTreeSet::from([self.id]);
                let (last_log_term, last_log_index) = self.last_durable_position();
                let mut effects = self
                    .other_voters()
                    .map(|recipient| Effect::Send {
                        recipient,
                        message: Message::RequestVote {
                            term: state.current_term,
                            last_log_index,
                            last_log_term,
                        },
                    })
                    .collect::<Vec<_>>();
                effects.push(Effect::ResetTimer(Timer::Election));
                effects
            }
            AfterHardStatePersisted::Vote { candidate, granted } => {
                self.become_follower(None);
                vec![
                    self.vote_reply(candidate, granted),
                    Effect::ResetTimer(Timer::Election),
                ]
            }
            AfterHardStatePersisted::Append { leader, message } => {
                self.accept_append(leader, message)
            }
            AfterHardStatePersisted::StepDown => {
                self.become_follower(None);
                vec![Effect::ResetTimer(Timer::Election)]
            }
        }
    }

    pub(super) fn persist_hard_state(
        &mut self,
        state: HardState,
        after: AfterHardStatePersisted,
    ) -> Vec<Effect> {
        self.pending_hard_state = Some(PendingHardState { state, after });
        vec![Effect::PersistHardState(state)]
    }

    fn vote_reply(&self, candidate: NodeId, granted: bool) -> Effect {
        Effect::Send {
            recipient: candidate,
            message: Message::VoteResponse {
                term: self.hard_state.current_term,
                granted,
            },
        }
    }
}
