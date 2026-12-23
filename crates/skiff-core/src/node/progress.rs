use alloc::{vec, vec::Vec};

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
                let indexes = &mut progress.pending_ack_indexes;
                let ready = indexes.partition_point(|&through| through <= index);
                if let Some(&through) = indexes[..ready].last() {
                    indexes.drain(..ready);
                    let matched = MatchedAppend {
                        leader: progress.leader,
                        term: self.hard_state.current_term,
                        through,
                    };
                    if let AppendAck::Send(effect) = append_ack(matched, context) {
                        effects.push(effect);
                    }
                }
                effects.extend(self.advance_follower_commit());
            }
            RoleState::Leader(_) => {
                let previous_commit = self.log.commit_index;
                effects.extend(self.advance_leader_commit());
                self.replicate_pending(self.log.commit_index > previous_commit, &mut effects);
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
        self.log.replication_index = self.log.replication_index.max(index);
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
        self.log.evict_applied();
        if self.log.history.is_some() {
            return self.request_apply();
        }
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
        let quorum = self.quorum();
        let RoleState::Leader(peers) = &self.role else {
            return Vec::new();
        };
        let matches = &mut self.quorum_matches;
        matches.clear();
        matches.extend(peers.values().map(|progress| progress.match_index));
        matches.push(self.log.durable_index);
        matches.sort_unstable();
        let candidate =
            leader_commit_candidate(self.log.durable_index, matches[matches.len() - quorum]);
        if candidate > self.log.commit_index
            && self.log.term_at(candidate) == Some(self.hard_state.current_term)
        {
            self.log.commit_index = candidate;
        }
        self.request_apply()
    }

    fn request_apply(&mut self) -> Vec<Effect> {
        if self.log.commit_index <= self.log.apply_requested_index {
            return Vec::new();
        }
        if self.log.history.is_some() && self.log.apply_requested_index > self.log.applied_index {
            return Vec::new();
        }
        let after = self.log.apply_requested_index;
        let end = if after < self.log.base {
            // Replay old committed history in bounded batches after restart.
            self.log.commit_index.min(after.saturating_add(1024))
        } else {
            self.log.commit_index
        };
        let entries = if after < self.log.base {
            let Some(entries) = (after + 1..=end)
                .map(|index| self.log.entry_at(index))
                .collect::<Option<Vec<_>>>()
            else {
                return Vec::new();
            };
            entries
        } else {
            let start = usize::try_from(after - self.log.base).expect("hot log index fits usize");
            let limit = usize::try_from(end - self.log.base).expect("hot log index fits usize");
            self.log.entries[start..limit].to_vec()
        };
        self.log.apply_requested_index = end;
        vec![Effect::Apply(entries)]
    }
}

fn leader_commit_candidate(local_durable: LogIndex, quorum_durable: LogIndex) -> LogIndex {
    // A remote majority can finish before the leader's writer. The candidate
    // must be durable here as well before it is considered for commit.
    local_durable.min(quorum_durable)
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
