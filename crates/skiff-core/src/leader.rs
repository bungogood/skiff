use std::collections::BTreeMap;

use crate::{LogIndex, NodeId, Term};

#[derive(Debug)]
pub struct LeaderProgress {
    current_term: Term,
    durable_indexes: BTreeMap<NodeId, LogIndex>,
    commit_index: LogIndex,
}

impl LeaderProgress {
    #[must_use]
    pub fn new(
        leader_id: NodeId,
        current_term: Term,
        follower_ids: impl IntoIterator<Item = NodeId>,
    ) -> Option<Self> {
        if leader_id == 0 || current_term == 0 {
            return None;
        }
        let mut durable_indexes = BTreeMap::from([(leader_id, 0)]);
        for follower_id in follower_ids {
            if follower_id == 0 || durable_indexes.insert(follower_id, 0).is_some() {
                return None;
            }
        }
        if durable_indexes.len() < 2 {
            return None;
        }
        Some(Self {
            current_term,
            durable_indexes,
            commit_index: 0,
        })
    }

    #[must_use]
    pub fn record_durable(&mut self, node_id: NodeId, term: Term, durable_index: LogIndex) -> bool {
        if term != self.current_term {
            return false;
        }
        let Some(previous) = self.durable_indexes.get_mut(&node_id) else {
            return false;
        };
        *previous = (*previous).max(durable_index);
        true
    }

    #[must_use]
    pub fn durable_index(&self, node_id: NodeId) -> Option<LogIndex> {
        self.durable_indexes.get(&node_id).copied()
    }

    #[must_use]
    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    pub fn advance_commit(&mut self, term_at: impl FnOnce(LogIndex) -> Option<Term>) -> LogIndex {
        let mut matches: Vec<_> = self.durable_indexes.values().copied().collect();
        matches.sort_unstable();
        let quorum = matches.len() / 2 + 1;
        let candidate = matches[matches.len() - quorum];
        if candidate > self.commit_index && term_at(candidate) == Some(self.current_term) {
            self.commit_index = candidate;
        }
        self.commit_index
    }
}
