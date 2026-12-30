use alloc::{boxed::Box, collections::BTreeSet, vec::Vec};
use core::{cell::Cell, error::Error, fmt};

use crate::{Entry, HardState, LogHistory, LogIndex, LogPosition, NodeId, RecoveredState, Term};

use super::{LogState, Node, RoleState, log::Anchor};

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
    anchor: Anchor,
    checkpoint: LogPosition,
    through: LogIndex,
    byte_end: u64,
    tail_term: Term,
    previous_term: Term,
    tail_len: usize,
    error: Option<RecoveryError>,
}

impl RecoveryScan {
    #[must_use]
    pub const fn new(hard_state: HardState) -> Self {
        Self {
            hard_state,
            anchor: Anchor {
                position: LogPosition { index: 0, term: 0 },
                byte_end: 0,
            },
            checkpoint: LogPosition { index: 0, term: 0 },
            through: 0,
            byte_end: 0,
            tail_term: 0,
            previous_term: 0,
            tail_len: 0,
            error: None,
        }
    }

    /// Validate the retained suffix of a selected snapshot. The caller must
    /// restore the committed application image before processing events.
    #[must_use]
    pub fn from_snapshot(hard_state: HardState, position: LogPosition, byte_end: u64) -> Self {
        let error = if position.index == 0 {
            Some(RecoveryError::InvalidHistoryPosition(position.index))
        } else {
            validate_recovered_entry(
                position.index,
                position.index,
                0,
                position.term,
                hard_state.current_term,
            )
            .err()
        };
        Self {
            hard_state,
            anchor: Anchor { position, byte_end },
            checkpoint: position,
            through: position.index,
            byte_end,
            tail_term: position.term,
            previous_term: position.term,
            tail_len: 0,
            error,
        }
    }

    /// Keep older WAL history readable while recovering the application at
    /// a selected checkpoint. Supply this before scanning any WAL records.
    #[must_use]
    pub fn with_checkpoint(mut self, position: LogPosition) -> Self {
        if self.through != self.anchor.position.index
            || position.index <= self.anchor.position.index
            || position.term < self.anchor.position.term
            || position.term == 0
        {
            self.error = Some(RecoveryError::InvalidHistoryPosition(position.index));
        }
        self.checkpoint = position;
        self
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
        if index == self.checkpoint.index && term != self.checkpoint.term {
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
                self.previous_term = self.tail_term;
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
        Self::empty(id, peer_ids, HardState::default()).ok()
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
        let mut node = Self::empty(id, peer_ids, recovered.hard_state)?;
        let mut scan = RecoveryScan::new(recovered.hard_state);
        node.log.byte_ends.reserve_exact(recovered.log.len());
        for entry in &recovered.log {
            let end = scan.byte_end.saturating_add(entry.replication_bytes());
            scan.record(entry.index, entry.term, entry.command.len(), end);
            if let Some(error) = scan.error {
                return Err(error);
            }
            node.log.byte_ends.push(end);
        }
        node.log.entries = recovered.log;
        node.log.durable_index = scan.through;
        node.log.replication_index = scan.through;
        Ok(node)
    }

    fn empty(
        id: NodeId,
        peer_ids: impl IntoIterator<Item = NodeId>,
        hard_state: HardState,
    ) -> Result<Self, RecoveryError> {
        let voters = validate_voters(id, peer_ids)?;
        validate_recovered_vote(
            hard_state,
            hard_state
                .voted_for
                .is_none_or(|voter| voters.contains(&voter)),
        )?;
        let quorum_matches = Vec::with_capacity(voters.len());
        Ok(Self {
            id,
            voters,
            hard_state,
            role: RoleState::Follower(None),
            log: LogState::default(),
            pending_write: None,
            pending_prefix: None,
            replication_window: Self::DEFAULT_REPLICATION_WINDOW,
            replication_window_bytes: u64::MAX,
            uncommitted_bytes: u64::MAX,
            quorum_matches,
            multicast: None,
            beyond_reorder_horizon: Cell::new(0),
        })
    }

    /// Restores a node from the storage scan of its retained log.
    /// `history` and `tail` must supply the same retained suffix as `scan`.
    /// Restore its selected application image before processing events.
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
        let mut node = Self::empty(id, peer_ids, scan.hard_state)?;
        if let Some(error) = scan.error {
            return Err(error);
        }
        if scan.through != durable_index {
            return Err(RecoveryError::InvalidHistoryPosition(durable_index));
        }
        if scan.checkpoint.index > durable_index {
            return Err(RecoveryError::InvalidHistoryPosition(scan.checkpoint.index));
        }
        let floor = scan.anchor.position.index;
        node.log.anchor = scan.anchor;
        node.log.hot_base = floor;
        node.log.hot_base_term = scan.anchor.position.term;
        node.log.hot_base_bytes = scan.anchor.byte_end;
        match tail {
            None if durable_index == floor => {}
            Some(entry)
                if durable_index > floor
                    && entry.index == durable_index
                    && entry.term == scan.tail_term
                    && entry.command.len() == scan.tail_len =>
            {
                node.log.hot_base = durable_index - 1;
                node.log.hot_base_term = scan.previous_term;
                node.log.hot_base_bytes = scan.byte_end - entry.replication_bytes();
                node.log.push(entry);
            }
            _ => return Err(RecoveryError::InvalidHistoryPosition(durable_index)),
        }
        node.log.history = Some(history);
        node.log.replication_index = durable_index;
        node.log.durable_index = durable_index;
        node.log.commit_index = scan.checkpoint.index;
        node.log.apply_requested_index = scan.checkpoint.index;
        node.log.applied_index = scan.checkpoint.index;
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
