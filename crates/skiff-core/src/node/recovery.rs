use alloc::{boxed::Box, collections::BTreeSet, vec::Vec};
use core::{
    cell::{Cell, RefCell},
    error::Error,
    fmt,
};

use crate::{Entry, HardState, LogHistory, LogIndex, LogRevision, NodeId, RecoveredState, Term};

use super::{LogState, Node, RoleState};

#[derive(Clone, Debug, Eq, PartialEq)]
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
    EntryTermRegressed {
        index: LogIndex,
        entry_term: Term,
        previous_term: Term,
    },
    InvalidHistoryPosition(LogIndex),
}

impl fmt::Display for RecoveryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "invalid recovered Raft state: {self:?}")
    }
}

impl Error for RecoveryError {}

/// Validation of a contiguous prefix of physical WAL records selected by storage.
/// Clone the cursor before checking a candidate checkpoint, and keep it only if
/// storage selects that candidate.
#[derive(Clone, Debug)]
pub struct RecoveryScan {
    hard_state: HardState,
    through: LogIndex,
    byte_end: u64,
    tail_term: Term,
    tail_len: usize,
    error: Option<RecoveryError>,
}

impl RecoveryScan {
    #[must_use]
    pub const fn new(hard_state: HardState) -> Self {
        Self {
            hard_state,
            through: 0,
            byte_end: 0,
            tail_term: 0,
            tail_len: 0,
            error: None,
        }
    }

    /// Record Raft metadata without retaining the command. A semantic error is
    /// kept separately from the physical scan's decision to accept a checkpoint.
    pub fn record(&mut self, index: LogIndex, term: Term, command_len: usize, indexed_end: u64) {
        if self.error.is_some() {
            return;
        }
        if command_len > isize::MAX as usize {
            self.error = Some(RecoveryError::InvalidHistoryPosition(index));
            return;
        }
        match advance_recovered_prefix(
            (self.through, self.tail_term),
            self.byte_end,
            index,
            term,
            self.hard_state.current_term,
            Entry::replication_bytes_for(command_len),
            indexed_end,
        ) {
            Ok(byte_end) => {
                self.through = index;
                self.byte_end = byte_end;
                self.tail_term = term;
                self.tail_len = command_len;
            }
            Err(error) => self.error = Some(error),
        }
    }
}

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
        let quorum_matches = Vec::with_capacity(voters.len());
        let durable_index = recovered.log.last().map_or(0, |entry| entry.index);
        let mut offset = 0;
        let byte_ends = recovered
            .log
            .iter()
            .map(|entry| {
                offset += entry.replication_bytes();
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
                base: 0,
                base_bytes: 0,
                history: None,
                history_error: RefCell::default(),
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
            quorum_matches,
            multicast: None,
            beyond_reorder_horizon: Cell::new(0),
        })
    }

    /// Restores a node from the storage scan of its durable prefix.
    /// `history` and `tail` must supply the same selected prefix as `scan`.
    /// Only the tail entry is retained in the hot log.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid hard state, log, or inconsistent scan bounds.
    pub fn recover_from_scan(
        id: NodeId,
        peer_ids: impl IntoIterator<Item = NodeId>,
        scan: RecoveryScan,
        durable_index: LogIndex,
        tail: Option<Entry>,
        history: Box<dyn LogHistory>,
    ) -> Result<Self, RecoveryError> {
        let mut node = Self::recover(
            id,
            peer_ids,
            RecoveredState {
                hard_state: scan.hard_state,
                log: Vec::new(),
            },
        )?;
        if let Some(error) = scan.error {
            return Err(error);
        }
        if scan.through != durable_index {
            return Err(RecoveryError::InvalidHistoryPosition(durable_index));
        }
        match tail {
            None if durable_index == 0 => {}
            Some(entry)
                if durable_index != 0
                    && entry.index == durable_index
                    && entry.term == scan.tail_term
                    && entry.command.len() == scan.tail_len =>
            {
                node.log.base = durable_index - 1;
                node.log.base_bytes = scan.byte_end - entry.replication_bytes();
                node.log.push(entry);
            }
            _ => return Err(RecoveryError::InvalidHistoryPosition(durable_index)),
        }
        node.log.history = Some(history);
        node.log.replication_index = durable_index;
        node.log.durable_index = durable_index;
        Ok(node)
    }
}

fn advance_recovered_prefix(
    previous: (LogIndex, Term),
    byte_end: u64,
    index: LogIndex,
    entry_term: Term,
    current_term: Term,
    entry_bytes: u64,
    indexed_end: u64,
) -> Result<u64, RecoveryError> {
    let (previous, previous_term) = previous;
    let Some(expected) = previous.checked_add(1) else {
        return Err(RecoveryError::InvalidHistoryPosition(index));
    };
    validate_recovered_entry(expected, index, previous_term, entry_term, current_term)?;
    let Some(end) = byte_end.checked_add(entry_bytes) else {
        return Err(RecoveryError::InvalidHistoryPosition(index));
    };
    if end != indexed_end {
        return Err(RecoveryError::InvalidHistoryPosition(index));
    }
    Ok(indexed_end)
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
    let mut previous_term = 0;
    for (offset, entry) in recovered.log.iter().enumerate() {
        let expected = offset as LogIndex + 1;
        validate_recovered_entry(
            expected,
            entry.index,
            previous_term,
            entry.term,
            recovered.hard_state.current_term,
        )?;
        previous_term = entry.term;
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
    previous_term: Term,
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
    if entry_term < previous_term {
        return Err(RecoveryError::EntryTermRegressed {
            index: actual,
            entry_term,
            previous_term,
        });
    }
    Ok(())
}
