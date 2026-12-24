mod append_ack;
mod election;
mod progress;
mod receipt;
mod recovery;
mod replication;

use alloc::{
    boxed::Box,
    collections::{BTreeMap, BTreeSet},
    string::String,
    vec,
    vec::Vec,
};
use core::cell::{Cell, RefCell};
use core::num::{NonZeroU32, NonZeroU64};

use crate::{
    Effect, Entry, Event, HardState, HistoryEntry, HistoryReadStats, LogHistory, LogIndex,
    LogRevision, Message, NodeId, Role, Term,
};
use election::PendingHardState;
use replication::{
    FollowerProgress, LiveStream, MulticastRepairPolicy, PeerProgress, PendingReplacement,
};

pub use recovery::RecoveryError;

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
struct LogState {
    entries: Vec<Entry>,
    // Exclusive byte end of each entry. Index zero is the empty prefix.
    byte_ends: Vec<u64>,
    // Everything through `base` is kept in durable storage, not the hot tail.
    base: LogIndex,
    base_bytes: u64,
    history: Option<Box<dyn LogHistory>>,
    history_error: RefCell<Option<String>>,
    inherited_index: LogIndex,
    revision: LogRevision,
    replication_index: LogIndex,
    durable_index: LogIndex,
    commit_index: LogIndex,
    apply_requested_index: LogIndex,
    applied_index: LogIndex,
}

impl LogState {
    fn push(&mut self, entry: Entry) {
        let end =
            self.byte_ends.last().copied().unwrap_or(self.base_bytes) + entry.replication_bytes();
        self.byte_ends.push(end);
        self.entries.push(entry);
    }

    fn hot_offset(&self, index: LogIndex) -> Option<usize> {
        usize::try_from(index.checked_sub(self.base.checked_add(1)?)?).ok()
    }

    fn archived(&self, index: LogIndex) -> Option<HistoryEntry> {
        if index == 0 || index > self.base || self.history_error.borrow().is_some() {
            return None;
        }
        match self
            .history
            .as_ref()
            .expect("archived log has a reader")
            .read(index, self.base)
        {
            Ok(entry) => Some(entry),
            Err(error) => {
                *self.history_error.borrow_mut() = Some(error);
                None
            }
        }
    }

    fn byte_end(&self, index: LogIndex) -> u64 {
        if index == 0 {
            return 0;
        }
        if index == self.base {
            return self.base_bytes;
        }
        if let Some(offset) = self.hot_offset(index) {
            return self.byte_ends[offset];
        }
        self.archived(index).map_or(0, |entry| entry.byte_end)
    }

    fn window_tip(&self, after: LogIndex, through: LogIndex, bytes: u64) -> LogIndex {
        if through <= after {
            return through;
        }
        let end = self.byte_end(after).saturating_add(bytes);
        if self.byte_end(through) <= end {
            return through;
        }
        if after >= self.base {
            let start = usize::try_from(after - self.base).expect("hot log index fits usize");
            let limit = usize::try_from(through - self.base).expect("hot log index fits usize");
            let fit = self.byte_ends[start..limit].partition_point(|&offset| offset <= end);
            return after + fit.max(1) as LogIndex;
        }
        let (mut low, mut high) = (after, through);
        while high - low > 1 {
            let middle = low + (high - low) / 2;
            if self.byte_end(middle) <= end {
                low = middle;
            } else {
                high = middle;
            }
        }
        // A configured budget smaller than one entry must still allow progress.
        low.max(after + 1)
    }

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        if let Some(offset) = self.hot_offset(index) {
            return self.entries.get(offset).map(|entry| entry.term);
        }
        self.archived(index).map(|entry| entry.entry.term)
    }

    fn entry_at(&self, index: LogIndex) -> Option<Entry> {
        if let Some(offset) = self.hot_offset(index) {
            return self.entries.get(offset).cloned();
        }
        self.archived(index).map(|entry| entry.entry)
    }

    fn truncate(&mut self, keep: LogIndex) {
        if keep < self.base {
            self.base_bytes = self.byte_end(keep);
            self.base = keep;
        }
        let keep = usize::try_from(keep - self.base).expect("hot log index fits usize");
        self.entries.truncate(keep);
        self.byte_ends.truncate(keep);
    }

    fn evict_applied(&mut self) {
        const KEEP_ENTRIES: LogIndex = 65_536;
        const KEEP_BYTES: u64 = 8 * 1024 * 1024;
        if self.history.is_none() || self.applied_index <= self.base {
            return;
        }
        let applied_bytes = self.byte_end(self.applied_index) - self.base_bytes;
        if self.applied_index - self.base < 2 * KEEP_ENTRIES && applied_bytes < 2 * KEEP_BYTES {
            return;
        }
        let end = self.base_bytes + applied_bytes.saturating_sub(KEEP_BYTES);
        let by_bytes = self.byte_ends.partition_point(|&position| position <= end);
        let by_count =
            usize::try_from((self.applied_index - self.base).saturating_sub(KEEP_ENTRIES))
                .expect("hot log index fits usize");
        let discard = by_bytes.max(by_count).min(self.entries.len() - 1);
        if discard > 0 {
            self.base += discard as LogIndex;
            self.base_bytes = self.byte_ends[discard - 1];
            self.entries.drain(..discard);
            self.byte_ends.drain(..discard);
        }
    }
}

#[derive(Debug)]
pub struct Node {
    id: NodeId,
    voters: BTreeSet<NodeId>,
    hard_state: HardState,
    role: RoleState,
    log: LogState,
    pending_write: Option<PendingWrite>,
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

    /// Bounds admission ahead of commit. A new leader may admit its first
    /// current-term entry even if the inherited suffix already fills the budget.
    #[must_use]
    pub fn with_uncommitted_bytes(mut self, bytes: NonZeroU64) -> Self {
        self.uncommitted_bytes = bytes.get();
        self
    }

    /// Emits new entries as group sends; peer-specific sends carry control
    /// messages and repair data.
    #[must_use]
    pub fn with_multicast_stream(mut self) -> Self {
        self.multicast.get_or_insert_with(LiveStream::default);
        self
    }

    /// Enables receiver-driven repair for multicast replication.
    #[must_use]
    pub fn with_multicast_selective_repair(mut self, directed: bool) -> Self {
        let live = self.multicast.get_or_insert_with(LiveStream::default);
        live.repair = if directed {
            MulticastRepairPolicy::Directed
        } else {
            MulticastRepairPolicy::Selective
        };
        self
    }

    /// Lets a progressing receiver briefly catch up before extending live multicast.
    #[must_use]
    pub fn with_multicast_recovery_hold(mut self) -> Self {
        let live = self.multicast.get_or_insert_with(LiveStream::default);
        live.repair = MulticastRepairPolicy::RecoveryHold;
        self
    }

    /// Emits every selective gap repair as a peer-specific send.
    #[must_use]
    pub fn with_multicast_tcp_recovery(mut self) -> Self {
        self.multicast
            .get_or_insert_with(LiveStream::default)
            .repair = MulticastRepairPolicy::Tcp;
        self
    }

    #[must_use]
    pub fn multicast_selective_repair(&self) -> bool {
        self.multicast.as_ref().is_some_and(LiveStream::selective)
    }

    #[must_use]
    pub fn multicast_recovery_hold(&self) -> bool {
        self.multicast
            .as_ref()
            .is_some_and(LiveStream::hold_for_recovery)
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
            RoleState::Follower(progress) => progress.as_ref().map(|progress| progress.leader),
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
        if let Some(error) = &*self.log.history_error.borrow() {
            return vec![Effect::HistoryReadFailed(error.clone())];
        }
        let effects = match (&self.pending_write, event) {
            (_, Event::ApplicationCompleted(index)) => self.application_completed(index),
            (Some(PendingWrite::ReplaceSuffix(_)), Event::LogSuffixReplaced(revision)) => {
                self.log_suffix_replaced(revision)
            }
            (Some(PendingWrite::HardState(_)), Event::HardStatePersisted(state)) => {
                self.hard_state_persisted(state)
            }
            (Some(PendingWrite::HardState(_)), Event::LogDurable { revision, through }) => {
                self.record_durable(revision, through);
                Vec::new()
            }
            // A cut changes the meaning of log indexes. An ordinary append
            // completion cannot be used as evidence of replacement durability.
            (Some(_), _) | (None, Event::HardStatePersisted(_) | Event::LogSuffixReplaced(_)) => {
                Vec::new()
            }
            (None, Event::Campaign | Event::ElectionTimeout) => self.start_campaign(),
            (None, Event::HeartbeatTimeout) => self.heartbeat_timeout(true),
            (None, Event::HeartbeatKeepalive) => self.heartbeat_timeout(false),
            (None, Event::ReportAppendProgress) => self.report_append_progress(),
            (None, Event::FlushRepairs) => self.flush_append_repairs(),
            (None, Event::Received { from, message }) => self.receive(from, message),
            (None, Event::LogSubmitted { revision, through }) => {
                self.log_submitted(revision, through)
            }
            (None, Event::LogDurable { revision, through }) => self.log_durable(revision, through),
        };
        self.check_history(effects)
    }

    fn check_history(&self, effects: Vec<Effect>) -> Vec<Effect> {
        if let Some(error) = &*self.log.history_error.borrow() {
            return vec![Effect::HistoryReadFailed(error.clone())];
        }
        effects
    }

    fn receive(&mut self, from: NodeId, message: Message) -> Vec<Effect> {
        if from == self.id || !self.voters.contains(&from) {
            return Vec::new();
        }
        match message {
            Message::RequestVote {
                term,
                last_log_index,
                last_log_term,
            } => self.request_vote(from, term, last_log_index, last_log_term),
            Message::VoteResponse { term, granted } => {
                self.handle_vote_response(from, term, granted)
            }
            message @ Message::AppendEntries { term, .. } => {
                self.append_entries(from, term, message)
            }
            Message::AppendResponse {
                term,
                accepted,
                match_index,
                retry_index,
            } => self.append_response(from, term, accepted, match_index, retry_index),
            Message::AppendReceipt { term, through } => self.append_receipt(from, term, through),
            Message::AppendProbe { term, through } => self.append_probe(from, term, through),
            Message::AppendGap {
                term,
                first,
                through,
            } => self.repair_append_gap(from, term, first, through),
        }
    }

    #[must_use]
    pub fn last_log_index(&self) -> LogIndex {
        self.log
            .entries
            .last()
            .map_or(self.log.base, |entry| entry.index)
    }

    pub(super) fn last_durable_position(&self) -> (Term, LogIndex) {
        (
            self.log.term_at(self.log.durable_index).unwrap_or(0),
            self.log.durable_index,
        )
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
