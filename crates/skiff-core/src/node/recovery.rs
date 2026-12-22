use alloc::collections::BTreeSet;
use core::{error::Error, fmt};

use crate::{HardState, LogIndex, LogRevision, NodeId, RecoveredState, Term};

use super::{LogState, Node, RoleState};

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

impl fmt::Display for RecoveryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "invalid recovered Raft state: {self:?}")
    }
}

impl Error for RecoveryError {}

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
        let mut offset = 0;
        let byte_ends = recovered
            .log
            .iter()
            .map(|entry| {
                offset += LogState::entry_bytes(entry);
                offset
            })
            .collect();
        Ok(Self {
            id,
            voters,
            hard_state: recovered.hard_state,
            role: RoleState::Follower(None),
            log: LogState {
                entries: recovered.log,
                byte_ends,
                inherited_index: 0,
                revision: LogRevision::INITIAL,
                replication_index: durable_index,
                durable_index,
                commit_index: 0,
                apply_requested_index: 0,
                applied_index: 0,
            },
            pending_write: None,
            replication_window: Self::DEFAULT_REPLICATION_WINDOW,
            replication_window_bytes: u64::MAX,
            uncommitted_bytes: u64::MAX,
            multicast: None,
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
    let vote_is_member = recovered
        .hard_state
        .voted_for
        .is_none_or(|voter| voters.contains(&voter));
    validate_recovered_vote(recovered.hard_state, vote_is_member)?;
    for (offset, entry) in recovered.log.iter().enumerate() {
        let expected = offset as LogIndex + 1;
        validate_recovered_entry(
            expected,
            entry.index,
            entry.term,
            recovered.hard_state.current_term,
        )?;
    }
    Ok(())
}

fn validate_recovered_vote(state: HardState, vote_is_member: bool) -> Result<(), RecoveryError> {
    let Some(voter) = state.voted_for else {
        return Ok(());
    };
    if state.current_term == 0 {
        return Err(RecoveryError::VoteInTermZero);
    }
    if !vote_is_member {
        return Err(RecoveryError::VoteOutsideVoters(voter));
    }
    Ok(())
}

fn validate_recovered_entry(
    expected: LogIndex,
    actual: LogIndex,
    entry_term: Term,
    current_term: Term,
) -> Result<(), RecoveryError> {
    if actual != expected {
        return Err(RecoveryError::NonContiguousLog { expected, actual });
    }
    if entry_term == 0 {
        return Err(RecoveryError::EntryInTermZero(actual));
    }
    if entry_term > current_term {
        return Err(RecoveryError::EntryTermAfterHardState {
            index: actual,
            entry_term,
            current_term,
        });
    }
    Ok(())
}
