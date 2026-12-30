use alloc::collections::{BTreeSet, VecDeque};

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
    pub(super) fn start_campaign(&mut self, effects: &mut VecDeque<Effect>) {
        if let RoleState::Leader(_) = self.role {
            return;
        }
        let Some(term) = self.hard_state.current_term.checked_add(1) else {
            return;
        };
        self.persist_hard_state(
            HardState {
                current_term: term,
                voted_for: Some(self.id),
            },
            AfterHardStatePersisted::Campaign,
            effects,
        );
    }

    pub(super) fn request_vote(
        &mut self,
        candidate: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
        effects: &mut VecDeque<Effect>,
    ) {
        if term == 0 {
            return;
        }
        if term < self.hard_state.current_term {
            effects.push_back(self.vote_reply(candidate, false));
            return;
        }
        // An ordered writer can make accepted entries durable before it
        // persists this vote. Include those entries in the freshness check.
        let local_index = self.last_log_index();
        let Some(local_term) = self.log.term_at(local_index) else {
            return;
        };
        let up_to_date =
            candidate_log_is_up_to_date(last_log_term, last_log_index, local_term, local_index);
        if term > self.hard_state.current_term {
            return self.persist_hard_state(
                HardState {
                    current_term: term,
                    voted_for: up_to_date.then_some(candidate),
                },
                AfterHardStatePersisted::Vote { candidate },
                effects,
            );
        }
        let can_vote =
            self.hard_state.voted_for.is_none() || self.hard_state.voted_for == Some(candidate);
        if !up_to_date || !can_vote {
            effects.push_back(self.vote_reply(candidate, false));
            return;
        }
        if self.hard_state.voted_for == Some(candidate) {
            effects.extend([
                recorded_vote_reply(self.hard_state, candidate),
                Effect::ResetTimer(Timer::Election),
            ]);
            return;
        }
        self.persist_hard_state(
            HardState {
                current_term: term,
                voted_for: Some(candidate),
            },
            AfterHardStatePersisted::Vote { candidate },
            effects,
        );
    }

    pub(super) fn handle_vote_response(
        &mut self,
        voter: NodeId,
        term: Term,
        granted: bool,
        effects: &mut VecDeque<Effect>,
    ) {
        if term > self.hard_state.current_term {
            return self.persist_hard_state(
                HardState {
                    current_term: term,
                    voted_for: None,
                },
                AfterHardStatePersisted::StepDown,
                effects,
            );
        }
        let quorum = self.quorum();
        let RoleState::Candidate(granted_votes) = &mut self.role else {
            return;
        };
        if term != self.hard_state.current_term || !granted {
            return;
        }
        granted_votes.insert(voter);
        if granted_votes.len() < quorum {
            return;
        }
        self.become_leader(effects);
    }

    pub(super) fn hard_state_persisted(
        &mut self,
        state: HardState,
        effects: &mut VecDeque<Effect>,
    ) {
        let Some(PendingWrite::HardState(pending)) = self.pending_write.as_ref() else {
            return;
        };
        if pending.state != state {
            return;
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
                let last_log_index = self.log.durable_index;
                let Some(last_log_term) = self.log.term_at(last_log_index) else {
                    return;
                };
                effects.extend(self.other_voters().map(|recipient| Effect::Send {
                    recipient,
                    message: Message::RequestVote {
                        term: state.current_term,
                        last_log_index,
                        last_log_term,
                    },
                }));
                effects.push_back(Effect::ResetTimer(Timer::Election));
            }
            AfterHardStatePersisted::Vote { candidate } => {
                self.role = RoleState::Follower(None);
                effects.extend([
                    recorded_vote_reply(state, candidate),
                    Effect::ResetTimer(Timer::Election),
                ]);
            }
            AfterHardStatePersisted::Append { leader, message } => {
                self.role = RoleState::Follower(None);
                self.accept_append(leader, message, &mut core::iter::empty(), effects);
            }
            AfterHardStatePersisted::StepDown => {
                self.role = RoleState::Follower(None);
                effects.push_back(Effect::ResetTimer(Timer::Election));
            }
        }
    }

    pub(super) fn persist_hard_state(
        &mut self,
        state: HardState,
        after: AfterHardStatePersisted,
        effects: &mut VecDeque<Effect>,
    ) {
        self.pending_write = Some(PendingWrite::HardState(PendingHardState { state, after }));
        effects.push_back(Effect::Persist(Write::HardState(state)));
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
