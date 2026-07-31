use std::collections::{BTreeMap, BTreeSet};

use crate::{LogIndex, NodeId, RecoveredState, Role, Term};

use super::Node;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryError {
    InvalidNodeId,
    DuplicateVoter(NodeId),
    TooFewVoters,
    VoteInTermZero,
    VoteOutsideVoters(NodeId),
    NonContiguousLog {
        expected: LogIndex,
        actual: LogIndex,
    },
    EntryInTermZero(LogIndex),
    EntryTermAfterHardState {
        index: LogIndex,
        entry_term: Term,
        current_term: Term,
    },
}

impl std::fmt::Display for RecoveryError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "invalid recovered Raft state: {self:?}")
    }
}

impl std::error::Error for RecoveryError {}

impl Node {
    #[must_use]
    pub fn new(id: NodeId, peer_ids: impl IntoIterator<Item = NodeId>) -> Option<Self> {
        Self::recover(id, peer_ids, RecoveredState::default()).ok()
    }

    /// Restores a node from durable hard state and a complete durable log.
    ///
    /// Commit and application progress are reset to zero because they are not
    /// represented in [`RecoveredState`]. Callers must learn commit progress
    /// from a leader before applying recovered entries.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid voter set, hard state, or log.
    pub fn recover(
        id: NodeId,
        peer_ids: impl IntoIterator<Item = NodeId>,
        recovered: RecoveredState,
    ) -> Result<Self, RecoveryError> {
        let voters = validate_voters(id, peer_ids)?;
        validate_recovered_state(&voters, &recovered)?;
        let durable_index = recovered.log.last().map_or(0, |entry| entry.index);
        Ok(Self {
            id,
            voters,
            hard_state: recovered.hard_state,
            role: Role::Follower,
            leader_id: None,
            log: recovered.log,
            durable_index,
            commit_index: 0,
            apply_requested_index: 0,
            applied_index: 0,
            candidate_votes: BTreeSet::new(),
            peer_progress: BTreeMap::new(),
            pending_hard_state: None,
            pending_acks: Vec::new(),
            requested_commit: 0,
            matched_leader: None,
            matched_index: 0,
        })
    }
}

fn validate_voters(
    id: NodeId,
    peer_ids: impl IntoIterator<Item = NodeId>,
) -> Result<BTreeSet<NodeId>, RecoveryError> {
    if id == 0 {
        return Err(RecoveryError::InvalidNodeId);
    }
    let mut voters = BTreeSet::from([id]);
    for peer_id in peer_ids {
        if peer_id == 0 {
            return Err(RecoveryError::InvalidNodeId);
        }
        if !voters.insert(peer_id) {
            return Err(RecoveryError::DuplicateVoter(peer_id));
        }
    }
    if voters.len() < 2 {
        return Err(RecoveryError::TooFewVoters);
    }
    Ok(voters)
}

fn validate_recovered_state(
    voters: &BTreeSet<NodeId>,
    recovered: &RecoveredState,
) -> Result<(), RecoveryError> {
    if recovered.hard_state.current_term == 0 && recovered.hard_state.voted_for.is_some() {
        return Err(RecoveryError::VoteInTermZero);
    }
    if let Some(voted_for) = recovered.hard_state.voted_for {
        if !voters.contains(&voted_for) {
            return Err(RecoveryError::VoteOutsideVoters(voted_for));
        }
    }
    for (offset, entry) in recovered.log.iter().enumerate() {
        let expected = offset as LogIndex + 1;
        if entry.index != expected {
            return Err(RecoveryError::NonContiguousLog {
                expected,
                actual: entry.index,
            });
        }
        if entry.term == 0 {
            return Err(RecoveryError::EntryInTermZero(entry.index));
        }
        if entry.term > recovered.hard_state.current_term {
            return Err(RecoveryError::EntryTermAfterHardState {
                index: entry.index,
                entry_term: entry.term,
                current_term: recovered.hard_state.current_term,
            });
        }
    }
    Ok(())
}
