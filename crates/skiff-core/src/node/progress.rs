use alloc::{vec, vec::Vec};
use core::iter;

use crate::{Effect, LogIndex, LogRevision};

use super::{
    Node, RoleState,
    append_ack::{AppendAck, MatchedAppend, append_ack},
};

impl Node {
    pub(super) fn log_durable(&mut self, revision: LogRevision, index: LogIndex) -> Vec<Effect> {
        if !self.record_durable(revision, index) {
            return Vec::new();
        }
        let mut effects = Vec::new();
        let context = self.ack_context();
        match &mut self.role {
            RoleState::Follower(Some(progress)) => {
                let leader = progress.leader;
                let term = self.hard_state.current_term;
                progress.pending_ack_indexes.retain(|&through| {
                    let matched = MatchedAppend {
                        leader,
                        term,
                        through,
                    };
                    match append_ack(matched, context) {
                        AppendAck::Wait => true,
                        AppendAck::Discard => false,
                        AppendAck::Send(effect) => {
                            effects.push(effect);
                            false
                        }
                    }
                });
                effects.extend(self.advance_follower_commit());
            }
            RoleState::Leader(_) => {
                effects.extend(self.advance_leader_commit());
                effects.extend(
                    self.other_voters()
                        .filter_map(|peer| self.replication_effect(peer)),
                );
            }
            RoleState::Follower(None) | RoleState::Candidate(_) => {}
        }
        effects
    }

    pub(super) fn record_durable(&mut self, revision: LogRevision, index: LogIndex) -> bool {
        if revision != self.log.revision
            || index <= self.log.durable_index
            || index > self.last_log_index()
        {
            return false;
        }
        self.log.durable_index = index;
        true
    }

    pub(super) fn application_completed(&mut self, index: LogIndex) -> Vec<Effect> {
        assert!(
            index >= self.log.applied_index,
            "applied index cannot move backwards"
        );
        assert!(
            index <= self.log.apply_requested_index,
            "application completed beyond the requested index"
        );
        self.log.applied_index = index;
        Vec::new()
    }

    pub(super) fn advance_follower_commit(&mut self) -> Vec<Effect> {
        let RoleState::Follower(Some(progress)) = &self.role else {
            return Vec::new();
        };
        self.log.commit_index = follower_commit_index(
            self.log.commit_index,
            progress.requested_commit,
            self.log.durable_index,
            progress.matched_index,
        );
        self.request_apply()
    }

    pub(super) fn advance_leader_commit(&mut self) -> Vec<Effect> {
        let RoleState::Leader(peers) = &self.role else {
            return Vec::new();
        };
        let mut matches = peers
            .values()
            .map(|progress| progress.match_index)
            .chain(iter::once(self.log.durable_index))
            .collect::<Vec<_>>();
        matches.sort_unstable();
        let candidate = matches[matches.len() - self.quorum()];
        if candidate > self.log.commit_index
            && self.term_at(candidate) == Some(self.hard_state.current_term)
        {
            self.log.commit_index = candidate;
        }
        self.request_apply()
    }

    fn request_apply(&mut self) -> Vec<Effect> {
        if self.log.commit_index <= self.log.apply_requested_index {
            return Vec::new();
        }
        let start = usize::try_from(self.log.apply_requested_index).expect("log index fits usize");
        let end = usize::try_from(self.log.commit_index).expect("log index fits usize");
        let entries = self.log.entries[start..end].to_vec();
        self.log.apply_requested_index = self.log.commit_index;
        vec![Effect::Apply(entries)]
    }
}

fn follower_commit_index(
    previous: LogIndex,
    requested: LogIndex,
    durable: LogIndex,
    matched: LogIndex,
) -> LogIndex {
    let candidate = requested.min(durable).min(matched);
    previous.max(candidate)
}
