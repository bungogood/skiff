use crate::{Effect, Entry, HardState, LogIndex, Message, NodeId, Role, Term, Timer};

use super::{Node, election::AfterHardStatePersisted};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct PendingAck {
    pub(super) leader: NodeId,
    pub(super) term: Term,
    pub(super) through: LogIndex,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct PeerProgress {
    pub(super) match_index: LogIndex,
    pub(super) next_index: LogIndex,
}

impl Node {
    pub(super) fn heartbeat_timeout(&self) -> Vec<Effect> {
        if self.role != Role::Leader {
            return Vec::new();
        }
        let mut effects = self.heartbeats();
        effects.push(Effect::ResetTimer(Timer::Heartbeat));
        effects
    }

    pub(super) fn append_entries(
        &mut self,
        leader: NodeId,
        term: Term,
        message: Message,
    ) -> Vec<Effect> {
        if term == 0 || term < self.hard_state.current_term {
            return vec![self.append_reply(leader, false, 0, self.last_log_index() + 1)];
        }
        if term > self.hard_state.current_term {
            return self.persist_hard_state(
                HardState {
                    current_term: term,
                    voted_for: None,
                },
                AfterHardStatePersisted::Append { leader, message },
            );
        }
        self.accept_append(leader, message)
    }

    pub(super) fn accept_append(&mut self, leader: NodeId, message: Message) -> Vec<Effect> {
        let Message::AppendEntries {
            term,
            prev_log_index,
            prev_log_term,
            leader_commit,
            entries,
        } = message
        else {
            return Vec::new();
        };
        if entries
            .iter()
            .any(|entry| entry.term == 0 || entry.term > term)
        {
            return vec![self.append_reply(leader, false, 0, self.last_log_index() + 1)];
        }
        self.become_follower(Some(leader));
        if self.term_at(prev_log_index) != Some(prev_log_term) {
            let retry_index = if prev_log_index > self.last_log_index() {
                self.last_log_index() + 1
            } else {
                prev_log_index.max(1)
            };
            return self.reject_append(leader, retry_index);
        }
        if !entries_are_contiguous(prev_log_index, &entries) {
            return self.reject_append(leader, self.last_log_index() + 1);
        }
        if let Some(conflict) = entries.iter().find(|incoming| {
            self.entry_at(incoming.index)
                .is_some_and(|retained| retained != *incoming)
        }) {
            return self.reject_append(leader, conflict.index);
        }
        let first_new = entries
            .iter()
            .position(|entry| entry.index > self.last_log_index())
            .unwrap_or(entries.len());
        let new_entries = entries[first_new..].to_vec();
        self.log.extend(new_entries.iter().cloned());

        let through = entries.last().map_or(prev_log_index, |entry| entry.index);
        let identity = (leader, term);
        if self.matched_leader == Some(identity) {
            self.matched_index = self.matched_index.max(through);
            self.requested_commit = self.requested_commit.max(leader_commit);
        } else {
            self.matched_leader = Some(identity);
            self.matched_index = through;
            self.requested_commit = leader_commit;
        }
        let mut effects = vec![Effect::ResetTimer(Timer::Election)];
        if through <= self.durable_index {
            effects.push(self.append_reply(leader, true, through, through + 1));
            effects.extend(self.advance_follower_commit());
            return effects;
        }
        let pending = PendingAck {
            leader,
            term,
            through,
        };
        if !self.pending_acks.contains(&pending) {
            self.pending_acks.push(pending);
        }
        if !new_entries.is_empty() {
            effects.push(Effect::PersistLog(new_entries));
        }
        effects
    }

    pub(super) fn append_response(
        &mut self,
        follower: NodeId,
        term: Term,
        accepted: bool,
        match_index: LogIndex,
        retry_index: LogIndex,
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
        if self.role != Role::Leader || term != self.hard_state.current_term {
            return Vec::new();
        }
        if accepted {
            if match_index > self.durable_index {
                return Vec::new();
            }
            let Some(progress) = self.peer_progress.get_mut(&follower) else {
                return Vec::new();
            };
            progress.match_index = progress.match_index.max(match_index);
            progress.next_index = progress.next_index.max(match_index.saturating_add(1));
            let old_commit = self.commit_index;
            let mut effects = self.advance_leader_commit();
            if self.commit_index > old_commit {
                effects.extend(self.heartbeats());
            } else {
                effects.extend(self.replication_to(follower));
            }
            return effects;
        }
        if retry_index == 0 || retry_index > self.last_log_index().saturating_add(1) {
            return Vec::new();
        }
        let Some(progress) = self.peer_progress.get_mut(&follower) else {
            return Vec::new();
        };
        progress.next_index = retry_index.min(progress.next_index.saturating_sub(1).max(1));
        self.replication_to(follower)
    }

    pub(super) fn propose(&mut self, command: Vec<u8>) -> Vec<Effect> {
        if self.role != Role::Leader {
            return Vec::new();
        }
        let Some(index) = self.last_log_index().checked_add(1) else {
            return Vec::new();
        };
        let entry = Entry {
            index,
            term: self.hard_state.current_term,
            command,
        };
        self.log.push(entry.clone());
        vec![Effect::PersistLog(vec![entry])]
    }

    pub(super) fn become_leader(&mut self) -> Vec<Effect> {
        self.role = Role::Leader;
        self.leader_id = Some(self.id);
        self.candidate_votes.clear();
        let next_index = self.durable_index.saturating_add(1);
        self.peer_progress = self
            .other_voters()
            .map(|peer| {
                (
                    peer,
                    PeerProgress {
                        match_index: 0,
                        next_index,
                    },
                )
            })
            .collect();
        let mut effects = self.heartbeats();
        effects.push(Effect::ResetTimer(Timer::Heartbeat));
        effects
    }

    pub(super) fn heartbeats(&self) -> Vec<Effect> {
        self.other_voters()
            .map(|peer| self.append_effect(peer))
            .collect()
    }

    pub(super) fn replication_to(&self, peer: NodeId) -> Vec<Effect> {
        if self
            .peer_progress
            .get(&peer)
            .is_none_or(|progress| progress.next_index > self.durable_index)
        {
            return Vec::new();
        }
        vec![self.append_effect(peer)]
    }

    fn append_effect(&self, peer: NodeId) -> Effect {
        let next_index = self
            .peer_progress
            .get(&peer)
            .map_or(self.last_log_index().saturating_add(1), |progress| {
                progress.next_index
            });
        let prev_log_index = next_index.saturating_sub(1);
        let entries = (next_index <= self.durable_index)
            .then(|| self.entry_at(next_index).cloned())
            .flatten()
            .into_iter()
            .collect();
        Effect::Send {
            recipient: peer,
            message: Message::AppendEntries {
                term: self.hard_state.current_term,
                prev_log_index,
                prev_log_term: self.term_at(prev_log_index).unwrap_or(0),
                leader_commit: self.commit_index,
                entries,
            },
        }
    }

    pub(super) fn append_reply(
        &self,
        leader: NodeId,
        accepted: bool,
        match_index: LogIndex,
        retry_index: LogIndex,
    ) -> Effect {
        Effect::Send {
            recipient: leader,
            message: Message::AppendResponse {
                term: self.hard_state.current_term,
                accepted,
                match_index,
                retry_index,
            },
        }
    }

    fn reject_append(&self, leader: NodeId, retry_index: LogIndex) -> Vec<Effect> {
        vec![
            self.append_reply(leader, false, 0, retry_index),
            Effect::ResetTimer(Timer::Election),
        ]
    }
}

fn entries_are_contiguous(prev_log_index: LogIndex, entries: &[Entry]) -> bool {
    entries.iter().enumerate().all(|(offset, entry)| {
        entry.index
            == prev_log_index
                .saturating_add(offset as u64)
                .saturating_add(1)
    })
}
