use crate::{Effect, LogIndex, Role};

use super::Node;

impl Node {
    pub(super) fn log_durable(&mut self, index: LogIndex) -> Vec<Effect> {
        self.record_durable(index);
        let mut effects = Vec::new();
        let mut waiting = Vec::with_capacity(self.pending_acks.len());
        for ack in mem::take(&mut self.pending_acks) {
            if ack.through <= index
                && self.role == Role::Follower
                && self.leader_id == Some(ack.leader)
                && self.hard_state.current_term == ack.term
            {
                effects.push(self.append_reply(ack.leader, true, ack.through, ack.through + 1));
            } else if ack.through > index {
                waiting.push(ack);
            }
        }
        self.pending_acks = waiting;
        if self.role == Role::Leader {
            effects.extend(self.advance_leader_commit());
            let peers: Vec<_> = self.other_voters().collect();
            for peer in peers {
                effects.extend(self.replication_to(peer));
            }
        } else {
            effects.extend(self.advance_follower_commit());
        }
        effects
    }

    pub(super) fn record_durable(&mut self, index: LogIndex) {
        assert!(
            index >= self.durable_index,
            "durable index cannot move backwards"
        );
        assert!(
            index <= self.last_log_index(),
            "storage completed beyond the log"
        );
        self.durable_index = index;
    }

    pub(super) fn application_completed(&mut self, index: LogIndex) -> Vec<Effect> {
        assert!(
            index >= self.applied_index,
            "applied index cannot move backwards"
        );
        assert!(
            index <= self.apply_requested_index,
            "application completed beyond the requested index"
        );
        self.applied_index = index;
        Vec::new()
    }

    pub(super) fn advance_follower_commit(&mut self) -> Vec<Effect> {
        let candidate = self
            .requested_commit
            .min(self.durable_index)
            .min(self.matched_index);
        if candidate > self.commit_index {
            self.commit_index = candidate;
        }
        self.request_apply()
    }

    pub(super) fn advance_leader_commit(&mut self) -> Vec<Effect> {
        let mut matches = self
            .peer_progress
            .values()
            .map(|progress| progress.match_index)
            .chain(iter::once(self.durable_index))
            .collect::<Vec<_>>();
        matches.sort_unstable();
        let candidate = matches[matches.len() - self.quorum()];
        if candidate > self.commit_index
            && self.term_at(candidate) == Some(self.hard_state.current_term)
        {
            self.commit_index = candidate;
        }
        self.request_apply()
    }

    fn request_apply(&mut self) -> Vec<Effect> {
        if self.commit_index <= self.apply_requested_index {
            return Vec::new();
        }
        let start = usize::try_from(self.apply_requested_index).expect("log index fits usize");
        let end = usize::try_from(self.commit_index).expect("log index fits usize");
        let entries = self.log[start..end].to_vec();
        self.apply_requested_index = self.commit_index;
        vec![Effect::Apply(entries)]
    }
}
use alloc::{vec, vec::Vec};
use core::{iter, mem};
