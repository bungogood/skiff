use alloc::{collections::VecDeque, string::String, vec::Vec};

use crate::{Effect, Entry, LogIndex, LogRevision};

use super::{
    Node, RoleState,
    append_ack::{AppendAck, append_ack},
    commit::{follower_commit_index, leader_commit_candidate, leader_commit_index},
};

impl Node {
    pub(super) fn log_durable(
        &mut self,
        revision: LogRevision,
        index: LogIndex,
        effects: &mut VecDeque<Effect>,
    ) {
        let previous = self.log.durable_index;
        if !self.record_durable(revision, index) {
            return;
        }
        let context = self.ack_context();
        match &self.role {
            RoleState::Follower(Some(progress)) => {
                if let Some(matched) = progress.newly_durable_match(previous, index)
                    && let AppendAck::Send(effect) = append_ack(matched, context)
                {
                    effects.push_back(effect);
                }
                self.advance_follower_commit(effects);
            }
            RoleState::Leader(_) => {
                let previous_commit = self.log.commit_index;
                self.advance_leader_commit(effects);
                self.replicate_pending(self.log.commit_index > previous_commit, effects);
            }
            RoleState::Follower(None) | RoleState::Candidate(_) => {}
        }
    }

    pub(super) fn record_durable(&mut self, revision: LogRevision, index: LogIndex) -> bool {
        if !accept_durable(
            revision,
            self.log.revision,
            index,
            self.log.durable_index,
            self.last_log_index(),
        ) {
            return false;
        }
        self.log.durable_index = index;
        self.log.replication_index = self.log.replication_index.max(index);
        true
    }

    pub(super) fn application_completed(&mut self, index: LogIndex) {
        assert!(
            index >= self.log.applied_index,
            "applied index cannot move backwards"
        );
        assert!(
            index <= self.log.apply_requested_index,
            "application completed beyond the requested index"
        );
        self.log.applied_index = index;
        self.log.evict_applied();
    }

    pub(super) fn advance_follower_commit(&mut self, effects: &mut VecDeque<Effect>) {
        let RoleState::Follower(Some(progress)) = &self.role else {
            return;
        };
        self.log.commit_index = follower_commit_index(
            self.log.commit_index,
            progress.requested_commit,
            self.log.durable_index,
            progress.matched.through,
        );
        self.request_apply(effects);
    }

    pub(super) fn advance_leader_commit(&mut self, effects: &mut VecDeque<Effect>) {
        let quorum = self.quorum();
        let RoleState::Leader(peers) = &self.role else {
            return;
        };
        let matches = &mut self.quorum_matches;
        matches.clear();
        matches.extend(peers.values().map(|progress| progress.match_index));
        matches.push(self.log.durable_index);
        matches.sort_unstable();
        let candidate =
            leader_commit_candidate(self.log.durable_index, matches[matches.len() - quorum]);
        let previous = self.log.commit_index;
        // This term's entries start after the inherited suffix. A match in
        // that suffix cannot advance commit and needs no archive lookup.
        let candidate_term = if candidate > previous && candidate > self.log.inherited_index {
            self.log.term_at(candidate)
        } else {
            None
        };
        self.log.commit_index = leader_commit_index(
            previous,
            candidate,
            candidate_term,
            self.hard_state.current_term,
        );
        self.request_apply(effects);
    }

    pub(super) fn request_apply(&mut self, effects: &mut VecDeque<Effect>) {
        if self.log.commit_index <= self.log.apply_requested_index {
            return;
        }
        if self.log.history.is_some() && self.log.apply_requested_index > self.log.applied_index {
            return;
        }
        let after = self.log.apply_requested_index;
        // A large commit can expose hot entries too; neither path should
        // issue one unbounded application callback batch.
        let end = self.log.commit_index.min(after.saturating_add(1024));
        self.log.apply_requested_index = end;
        effects.push_back(Effect::Apply {
            after,
            through: end,
        });
    }

    /// Borrow a requested application batch. Archived batches use the caller's
    /// scratch space; a batch contained in the hot tail is borrowed directly.
    ///
    /// # Errors
    ///
    /// Returns an error if the range was not requested or history is unreadable.
    pub fn application_entries<'a>(
        &'a self,
        after: LogIndex,
        through: LogIndex,
        scratch: &'a mut Vec<Entry>,
    ) -> Result<&'a [Entry], String> {
        if after != self.log.applied_index
            || through <= after
            || through > self.log.apply_requested_index
        {
            return Err("invalid committed application range".into());
        }
        let base = self.log.hot_base;
        if after >= base {
            let bounds = usize::try_from(after - base)
                .ok()
                .zip(usize::try_from(through - base).ok());
            return bounds
                .and_then(|(start, end)| self.log.entries.get(start..end))
                .ok_or_else(|| "missing committed hot entries".into());
        }
        scratch.clear();
        for index in after + 1..=through {
            let Some(entry) = self.log.entry_at(index) else {
                scratch.clear();
                return Err(self
                    .log
                    .history_error
                    .borrow()
                    .clone()
                    .unwrap_or_else(|| "missing committed entry".into()));
            };
            if entry.index != index {
                scratch.clear();
                return Err("committed history returned the wrong index".into());
            }
            scratch.push(entry.into_owned());
        }
        Ok(scratch)
    }

    /// Whether a requested application batch starts in retained disk history.
    #[must_use]
    pub fn application_uses_history(&self, after: LogIndex) -> bool {
        after < self.log.hot_base
    }
}

fn accept_durable(
    completed: LogRevision,
    current: LogRevision,
    through: LogIndex,
    durable: LogIndex,
    tail: LogIndex,
) -> bool {
    completed == current && durable < through && through <= tail
}
