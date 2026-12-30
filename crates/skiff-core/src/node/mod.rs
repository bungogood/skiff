mod append_ack;
mod commit;
mod election;
mod log;
mod progress;
mod receipt;
mod recovery;
mod replication;
mod snapshot;

use alloc::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    vec::Vec,
};
use core::cell::Cell;
use core::num::{NonZeroU32, NonZeroU64};

use crate::{
    AppendRange, Effect, Entry, Event, HardState, HistoryReadStats, LogHistory, LogIndex,
    LogPosition, Message, NodeId, Role,
};
use election::PendingHardState;
use log::LogState;
use replication::{FollowerProgress, LiveStream, PeerProgress, PendingPrefix, PendingReplacement};

pub use recovery::{RecoveryError, RecoveryScan};
pub use snapshot::SnapshotPlan;

#[derive(Debug)]
enum RoleState {
    Follower(Option<FollowerProgress>),
    Candidate(BTreeSet<NodeId>),
    Leader(BTreeMap<NodeId, PeerProgress>),
}

#[derive(Debug)]
enum PendingWrite {
    HardState(PendingHardState),
    ReplaceSuffix(PendingReplacement),
}

#[derive(Debug)]
pub struct Node {
    id: NodeId,
    voters: BTreeSet<NodeId>,
    hard_state: HardState,
    role: RoleState,
    log: LogState,
    pending_write: Option<PendingWrite>,
    pending_prefix: Option<PendingPrefix>,
    replication_window: NonZeroU32,
    replication_window_bytes: u64,
    uncommitted_bytes: u64,
    quorum_matches: Vec<LogIndex>,
    multicast: Option<LiveStream>,
    beyond_reorder_horizon: Cell<u64>,
}

impl Node {
    /// Returns and clears the count of valid ahead appends too distant to retain.
    pub fn take_beyond_reorder_horizon(&self) -> u64 {
        self.beyond_reorder_horizon.replace(0)
    }

    pub const DEFAULT_REPLICATION_WINDOW: NonZeroU32 = NonZeroU32::new(8).unwrap();

    /// Sets the per-peer window and, in multicast mode, the live send window.
    #[must_use]
    pub fn with_replication_window(mut self, window: NonZeroU32) -> Self {
        self.replication_window = window;
        self
    }

    /// Bounds the append-record bytes sent ahead of durable peer progress
    /// (ahead of commit for multicast), allowing a lone oversize entry.
    #[must_use]
    pub fn with_replication_window_bytes(mut self, bytes: NonZeroU64) -> Self {
        self.replication_window_bytes = bytes.get();
        self
    }

    /// Emit asynchronous reads for leader repair and follower prefix checks.
    /// `max_entry_bytes` must bound the replication charge of every entry.
    #[must_use]
    pub fn with_cold_append_reads(mut self, max_entry_bytes: NonZeroU64) -> Self {
        self.log.cold_entry_bytes = Some(max_entry_bytes);
        self
    }

    /// Check a deferred read again before sending its result.
    #[must_use]
    pub fn accepts_append(&self, append: AppendRange) -> bool {
        self.role() == Role::Leader
            && self.pending_write.is_none()
            && log::cold_append_matches(
                (self.hard_state.current_term, self.log.revision),
                (append.term, append.revision),
                self.log.anchor.position.index,
                append.after,
            )
    }

    /// Borrow entries in `(after, through]` if the range is still in memory.
    #[must_use]
    pub fn hot_entries(&self, after: LogIndex, through: LogIndex) -> Option<&[Entry]> {
        let base = self.log.hot_base.position.index;
        let start = usize::try_from(after.checked_sub(base)?).ok()?;
        let end = usize::try_from(through.checked_sub(base)?).ok()?;
        self.log.entries.get(start..end)
    }

    /// Bounds admission ahead of commit. A new leader may admit its first
    /// current-term entry even if the inherited suffix already fills the budget.
    #[must_use]
    pub fn with_uncommitted_bytes(mut self, bytes: NonZeroU64) -> Self {
        self.uncommitted_bytes = bytes.get();
        self
    }

    /// Emits new entries as group sends and repairs gaps on receiver demand.
    #[must_use]
    pub fn with_multicast_stream(mut self) -> Self {
        self.multicast.get_or_insert_with(LiveStream::default);
        self
    }

    #[must_use]
    pub fn id(&self) -> NodeId {
        self.id
    }

    #[must_use]
    pub fn voters(&self) -> &BTreeSet<NodeId> {
        &self.voters
    }

    #[must_use]
    pub fn hard_state(&self) -> HardState {
        self.hard_state
    }

    #[must_use]
    pub fn role(&self) -> Role {
        match self.role {
            RoleState::Follower(_) => Role::Follower,
            RoleState::Candidate(_) => Role::Candidate,
            RoleState::Leader(_) => Role::Leader,
        }
    }

    #[must_use]
    pub fn leader_id(&self) -> Option<NodeId> {
        match &self.role {
            RoleState::Follower(progress) => {
                progress.as_ref().map(|progress| progress.matched.leader)
            }
            RoleState::Leader(_) => Some(self.id),
            RoleState::Candidate(_) => None,
        }
    }

    #[must_use]
    /// The retained entries, starting after the archived prefix.
    pub fn log(&self) -> &[Entry] {
        &self.log.entries
    }

    #[must_use]
    pub fn take_history_read_stats(&self) -> HistoryReadStats {
        self.log
            .history
            .as_deref()
            .map_or_else(HistoryReadStats::default, LogHistory::take_read_stats)
    }

    #[must_use]
    pub fn durable_index(&self) -> LogIndex {
        self.log.durable_index
    }

    #[must_use]
    pub fn commit_index(&self) -> LogIndex {
        self.log.commit_index
    }

    #[must_use]
    pub fn apply_requested_index(&self) -> LogIndex {
        self.log.apply_requested_index
    }

    #[must_use]
    pub fn applied_index(&self) -> LogIndex {
        self.log.applied_index
    }

    #[must_use]
    pub fn peer_match_index(&self, peer: NodeId) -> Option<LogIndex> {
        let RoleState::Leader(peers) = &self.role else {
            return None;
        };
        peers.get(&peer).map(|progress| progress.match_index)
    }

    pub fn step(&mut self, event: Event) -> Vec<Effect> {
        let mut effects = VecDeque::new();
        self.step_into(event, &mut effects);
        effects.into()
    }

    /// Append this step's effects to a caller-owned queue.
    pub fn step_into(&mut self, event: Event, effects: &mut VecDeque<Effect>) {
        self.step_with_appends(event, &mut core::iter::empty(), effects);
    }

    /// Step an event, optionally taking more entries from the same append
    /// packet when its first entry extends the log. The iterator must stop
    /// at the caller's persistence and work limits.
    pub fn step_with_appends(
        &mut self,
        event: Event,
        rest: &mut dyn Iterator<Item = Entry>,
        effects: &mut VecDeque<Effect>,
    ) {
        let start = effects.len();
        if self.check_history(start, effects) {
            return;
        }
        match (&self.pending_write, event) {
            (_, Event::ApplicationCompleted(index)) => self.application_completed(index),
            (_, Event::ResumeApplication) => self.request_apply(effects),
            (Some(PendingWrite::ReplaceSuffix(_)), Event::LogSuffixReplaced(revision)) => {
                self.log_suffix_replaced(revision, effects);
            }
            (Some(PendingWrite::HardState(_)), Event::HardStatePersisted(state)) => {
                self.hard_state_persisted(state, effects);
            }
            (Some(PendingWrite::HardState(_)), Event::LogDurable { revision, through }) => {
                self.record_durable(revision, through);
            }
            // A cut changes the meaning of log indexes. An ordinary append
            // completion cannot be used as evidence of replacement durability.
            (Some(_), _) | (None, Event::HardStatePersisted(_) | Event::LogSuffixReplaced(_)) => {}
            (None, Event::Campaign | Event::ElectionTimeout) => self.start_campaign(effects),
            (None, Event::HeartbeatTimeout) => self.heartbeat_timeout(effects),
            (None, Event::ReportAppendProgress) => self.report_append_progress(effects),
            (None, Event::FlushRepairs) => self.flush_append_repairs(effects),
            (None, Event::Received { from, message }) => self.receive(from, message, rest, effects),
            (None, Event::LogSubmitted { revision, through }) => {
                self.log_submitted(revision, through, effects);
            }
            (None, Event::LogDurable { revision, through }) => {
                self.log_durable(revision, through, effects);
            }
        }
        self.check_history(start, effects);
    }

    fn check_history(&self, start: usize, effects: &mut VecDeque<Effect>) -> bool {
        if let Some(error) = &*self.log.history_error.borrow() {
            effects.truncate(start);
            effects.push_back(Effect::HistoryReadFailed(error.clone()));
            true
        } else {
            false
        }
    }

    fn receive(
        &mut self,
        from: NodeId,
        message: Message,
        rest: &mut dyn Iterator<Item = Entry>,
        effects: &mut VecDeque<Effect>,
    ) {
        if from == self.id || !self.voters.contains(&from) {
            return;
        }
        match message {
            Message::RequestVote {
                term,
                last_log_index,
                last_log_term,
            } => self.request_vote(from, term, last_log_index, last_log_term, effects),
            Message::VoteResponse { term, granted } => {
                self.handle_vote_response(from, term, granted, effects);
            }
            message @ Message::AppendEntries { term, .. } => {
                self.append_entries(from, term, message, rest, effects);
            }
            Message::AppendResponse {
                term,
                accepted,
                match_index,
                retry_index,
            } => self.append_response(from, term, accepted, match_index, retry_index, effects),
            Message::AppendReceipt { term, through } => self.append_receipt(from, term, through),
            Message::AppendProbe { term, through } => {
                self.append_probe(from, term, through, effects);
            }
            Message::AppendGap {
                term,
                first,
                through,
            } => self.repair_append_gap(from, term, first, through, effects),
            Message::SnapshotOffer { term, position } => {
                if self.accepts_snapshot(from, term, position) {
                    effects.push_back(Effect::ReceiveSnapshot {
                        leader: from,
                        term,
                        position,
                    });
                }
            }
        }
    }

    #[must_use]
    pub fn last_log_index(&self) -> LogIndex {
        self.log
            .entries
            .last()
            .map_or(self.log.hot_base.position.index, |entry| entry.index)
    }

    /// The last compacted position. Genesis means the log is retained in full.
    #[must_use]
    pub fn retained_floor(&self) -> LogPosition {
        self.log.anchor.position
    }

    pub(super) fn other_voters(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.voters
            .iter()
            .copied()
            .filter(|voter| *voter != self.id)
    }

    pub(super) fn quorum(&self) -> usize {
        self.voters.len() / 2 + 1
    }
}
