use alloc::{collections::BTreeSet, vec, vec::Vec};

use crate::{Effect, HardState, LogIndex, Message, NodeId, Term, Timer, Write};

use super::{Node, PendingWrite, RoleState};

#[derive(Clone, Debug)]
pub(super) enum AfterHardStatePersisted {
    Campaign,
    Vote { candidate: NodeId },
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
        if let RoleState::Leader(_) = self.role {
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
        // An ordered writer can make accepted entries durable before it
        // persists this vote. Include those entries in the freshness check.
        let local_index = self.last_log_index();
        let local_term = self.log.term_at(local_index).unwrap_or(0);
        let up_to_date =
            candidate_log_is_up_to_date(last_log_term, last_log_index, local_term, local_index);
        if term > self.hard_state.current_term {
            return self.persist_hard_state(
                HardState {
                    current_term: term,
                    voted_for: up_to_date.then_some(candidate),
                },
                AfterHardStatePersisted::Vote { candidate },
            );
        }
        let can_vote =
            self.hard_state.voted_for.is_none() || self.hard_state.voted_for == Some(candidate);
        if !up_to_date || !can_vote {
            return vec![self.vote_reply(candidate, false)];
        }
        if self.hard_state.voted_for == Some(candidate) {
            return vec![
                recorded_vote_reply(self.hard_state, candidate),
                Effect::ResetTimer(Timer::Election),
            ];
        }
        self.persist_hard_state(
            HardState {
                current_term: term,
                voted_for: Some(candidate),
            },
            AfterHardStatePersisted::Vote { candidate },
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
        let quorum = self.quorum();
        let RoleState::Candidate(granted_votes) = &mut self.role else {
            return Vec::new();
        };
        if term != self.hard_state.current_term || !granted {
            return Vec::new();
        }
        granted_votes.insert(voter);
        if granted_votes.len() < quorum {
            return Vec::new();
        }
        self.become_leader()
    }

    pub(super) fn hard_state_persisted(&mut self, state: HardState) -> Vec<Effect> {
        let Some(PendingWrite::HardState(pending)) = self.pending_write.as_ref() else {
            return Vec::new();
        };
        if pending.state != state {
            return Vec::new();
        }
        let Some(PendingWrite::HardState(pending)) = self.pending_write.take() else {
            unreachable!("matched pending hard state");
        };
        // Every continuation replaces the role, so no tracked follower match
        // or queued acknowledgment crosses into a newly persisted term.
        self.hard_state = state;
        match pending.after {
            AfterHardStatePersisted::Campaign => {
                self.role = RoleState::Candidate(BTreeSet::from([self.id]));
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
            AfterHardStatePersisted::Vote { candidate } => {
                self.role = RoleState::Follower(None);
                vec![
                    recorded_vote_reply(state, candidate),
                    Effect::ResetTimer(Timer::Election),
                ]
            }
            AfterHardStatePersisted::Append { leader, message } => {
                self.role = RoleState::Follower(None);
                self.accept_append(leader, message)
            }
            AfterHardStatePersisted::StepDown => {
                self.role = RoleState::Follower(None);
                vec![Effect::ResetTimer(Timer::Election)]
            }
        }
    }

    pub(super) fn persist_hard_state(
        &mut self,
        state: HardState,
        after: AfterHardStatePersisted,
    ) -> Vec<Effect> {
        self.pending_write = Some(PendingWrite::HardState(PendingHardState { state, after }));
        vec![Effect::Persist(Write::HardState(state))]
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

fn recorded_vote_reply(state: HardState, candidate: NodeId) -> Effect {
    Effect::Send {
        recipient: candidate,
        message: Message::VoteResponse {
            term: state.current_term,
            granted: matches!(state.voted_for, Some(voter) if voter == candidate),
        },
    }
}

// Raft compares the last entry's term first, then its index within that term.
fn candidate_log_is_up_to_date(
    candidate_term: Term,
    candidate_index: LogIndex,
    local_term: Term,
    local_index: LogIndex,
) -> bool {
    candidate_term > local_term || (candidate_term == local_term && candidate_index >= local_index)
}
