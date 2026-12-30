use alloc::{
    collections::{BTreeMap, VecDeque},
    string::String,
    vec::Vec,
};
use bytes::Bytes;

use crate::{
    AppendRange, AppendRoute, Effect, Entry, HardState, LogIndex, LogPosition, LogRevision,
    Message, NodeId, ProposalError, Term, Timer, Write,
};

use super::{
    LogState, Node, PendingWrite, RoleState,
    append_ack::{AppendAck, MatchedAppend, append_ack},
    election::AfterHardStatePersisted,
    log::{Anchor, MAX_APPEND_RANGE_ENTRIES},
    receipt::{advance_received, retry_after},
};

const MAX_REORDER_ENTRIES: u16 = 256;
const MAX_REORDER_BYTES: usize = 256 * 1024;
const MAX_GAP_REPAIR_BYTES: u64 = 2 * 1024;
const MAX_SELECTIVE_REPAIR_ENTRIES: LogIndex = 4_096;
const MAX_SELECTIVE_REPAIR_BYTES: u64 = 192 * 1024;
const RECOVERY_LEASE_TICKS: u8 = 4;
const MAX_UNCOMMITTED_ENTRIES: LogIndex = 1_048_576;

fn valid_entry_term(entry: &Entry, previous_term: Term, leader_term: Term) -> bool {
    entry.term != 0 && previous_term <= entry.term && entry.term <= leader_term
}

fn advance_match(
    previous: LogIndex,
    sent: LogIndex,
    reported: LogIndex,
    probing: bool,
) -> Option<LogIndex> {
    if reported > sent || (reported <= previous && !probing) {
        return None;
    }
    Some(previous.max(reported))
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct PeerProgress {
    pub(super) match_index: LogIndex,
    sent_through: LogIndex,
    received_through: LogIndex,
    receipt_fresh: bool,
    repaired_gap_this_tick: bool,
    pending_gap: Option<(LogIndex, LogIndex)>,
    repair: Option<RepairAttempt>,
    recovery_prefix: Option<LogIndex>,
    recovery_ticks: u8,
    recovery_fence: Option<LogIndex>,
    // Before the common prefix is known, probe one position at a time.
    probe_previous: Option<LogIndex>,
}

#[derive(Clone, Copy, Debug)]
struct RepairAttempt {
    through: LogIndex,
    handed_through: LogIndex,
    ticks: u8,
}

impl RepairAttempt {
    fn tick(&mut self) -> bool {
        self.ticks += 1;
        // A stuck or discarded queue entry must eventually be requested
        // again. Start the shorter retry budget once the socket has it.
        self.ticks
            >= if self.handed_through == self.through {
                2
            } else {
                8
            }
    }
}

impl PeerProgress {
    fn previous(&self) -> LogIndex {
        self.probe_previous.unwrap_or(self.match_index)
    }

    fn needs_snapshot(
        &mut self,
        log: &LogState,
        term: Term,
        recipient: NodeId,
        mode: Replicate,
        effects: &mut VecDeque<Effect>,
    ) -> bool {
        let position = log.anchor.position;
        if self.previous() >= position.index {
            return false;
        }
        if mode == Replicate::Retry {
            self.sent_through = self.sent_through.max(position.index);
            effects.push_back(Effect::SnapshotRequired {
                recipient,
                term,
                position,
            });
            Node::keepalive(log, term, recipient, position.index, effects);
        }
        true
    }

    fn hold_live(&mut self, live_tip: LogIndex, window: LogIndex) -> bool {
        if self.recovery_ticks == 0 {
            self.recovery_fence = None;
            return false;
        }
        let received = self
            .match_index
            .max(self.received_through)
            .max(self.recovery_prefix.unwrap_or(0));
        if let Some(fence) = self.recovery_fence {
            // Once a hold starts, catch up to the fixed handoff point.
            // Releasing at the entry threshold would keep overshooting
            // the receiver's much smaller reorder window on every turn.
            if received < fence {
                return true;
            }
            self.recovery_fence = None;
        } else if live_tip.saturating_sub(received) >= 4 * window {
            self.recovery_fence = Some(live_tip);
            return true;
        }
        false
    }

    fn eligible(
        &self,
        log: &LogState,
        available: LogIndex,
        window: LogIndex,
        bytes: u64,
    ) -> LogIndex {
        if self.probe_previous.is_some() {
            available
        } else {
            log.window_tip(
                self.match_index,
                available.min(self.match_index.saturating_add(window)),
                bytes,
            )
        }
    }

    fn plan_appends(&mut self, through: LogIndex, mode: Replicate) -> Option<Range> {
        if let Some(previous) = self.probe_previous {
            if mode != Replicate::Retry {
                return None;
            }
            let tip = previous.checked_add(1).filter(|&index| index <= through);
            let tip = tip.unwrap_or(previous);
            self.sent_through = self.sent_through.max(tip);
            return Some(Range {
                after: previous,
                through: tip,
            });
        }

        let after = if mode == Replicate::Retry {
            // Consume the hint once so an undurable prefix cannot stay out of repair forever.
            retry_after(
                self.match_index,
                self.received_through,
                core::mem::take(&mut self.receipt_fresh),
            )
        } else {
            self.sent_through
        };
        if after < through {
            self.sent_through = self.sent_through.max(through);
            return Some(Range { after, through });
        }
        let previous = match mode {
            Replicate::New => return None,
            Replicate::Retry => after,
            Replicate::Commit => self.match_index,
        };
        Some(Range {
            after: previous,
            through: previous,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Range {
    after: LogIndex,
    through: LogIndex,
}

#[derive(Debug, Default)]
pub(super) struct LiveStream {
    // A leader must be able to send a current-term entry even if its
    // inherited suffix exceeds a window.
    start: LogIndex,
    sent: LogIndex,
    resolved_live: LogIndex,
    repaired_through: LogIndex,
    repairs: Vec<(Range, NodeId)>,
}

impl LiveStream {
    fn sent_through(&self) -> LogIndex {
        self.sent.max(self.repaired_through)
    }

    fn plan_live(
        &mut self,
        log: &LogState,
        window: LogIndex,
        bytes: u64,
        peers: &mut BTreeMap<NodeId, PeerProgress>,
    ) -> Option<Range> {
        let base = log.commit_index.max(self.start);
        let through = log.window_tip(
            base,
            log.replication_index.min(base.saturating_add(window)),
            bytes,
        );
        let floor = log.anchor.position.index;
        let after = self.sent.max(self.start).max(floor);
        let mut recovering = false;
        for progress in peers.values_mut() {
            if progress.previous() >= floor {
                recovering |= progress.hold_live(after, window);
            }
        }
        if after < through && !recovering {
            self.sent = through;
            Some(Range { after, through })
        } else {
            None
        }
    }

    fn emit_repairs(&mut self, log: &LogState, term: Term, effects: &mut VecDeque<Effect>) {
        let Some(mut after) = self.repairs.iter().map(|(range, _)| range.after).min() else {
            return;
        };
        let end = self
            .repairs
            .iter()
            .map(|(range, _)| range.through)
            .max()
            .unwrap_or(after);
        while after < end {
            let mut through = end;
            let mut recipient = None;
            let mut shared = false;
            for &(range, peer) in &self.repairs {
                if range.after > after {
                    through = through.min(range.after);
                } else if range.through > after {
                    through = through.min(range.through);
                    shared |= recipient.replace(peer).is_some();
                }
            }
            if recipient.is_some() {
                if shared {
                    recipient = None;
                    self.repaired_through = self.repaired_through.max(through);
                }
                Node::emit_range(
                    log,
                    term,
                    Range { after, through },
                    AppendRoute::GapRepair(recipient),
                    effects,
                );
            }
            after = through;
        }
        self.repairs.clear();
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Replicate {
    New,
    Retry,
    Commit,
}

#[derive(Debug)]
pub(super) struct FollowerProgress {
    pub(super) matched: MatchedAppend,
    pub(super) requested_commit: LogIndex,
    // These indexes all belong to the leader, term, and revision in `matched`.
    reported_receipt: LogIndex,
    reported_gap: LogIndex,
    observed_ahead: LogIndex,
    reordered: BTreeMap<LogIndex, DeferredAppend>,
    reordered_bytes: usize,
}

#[derive(Debug)]
struct DeferredAppend {
    prev_log_term: Term,
    leader_commit: LogIndex,
    entry: Entry,
}

impl FollowerProgress {
    const fn new(leader: NodeId, term: Term, revision: LogRevision) -> Self {
        Self {
            matched: MatchedAppend {
                leader,
                term,
                revision,
                through: 0,
            },
            requested_commit: 0,
            reported_receipt: 0,
            reported_gap: 0,
            observed_ahead: 0,
            reordered: BTreeMap::new(),
            reordered_bytes: 0,
        }
    }

    fn note_match(&mut self, through: LogIndex, leader_commit: LogIndex) {
        self.matched.through = self.matched.through.max(through);
        self.requested_commit = self.requested_commit.max(leader_commit);
    }

    pub(super) fn newly_durable_match(
        &self,
        previous: LogIndex,
        durable: LogIndex,
    ) -> Option<MatchedAppend> {
        // Every prefix of the validated match belongs to this leader.
        let through = self.matched.through.min(durable);
        (through > previous).then_some(MatchedAppend {
            through,
            ..self.matched
        })
    }

    fn defer_append(&mut self, append: DeferredAppend) {
        let bytes = append.entry.command.len();
        if self.reordered.len() < usize::from(MAX_REORDER_ENTRIES)
            && bytes <= MAX_REORDER_BYTES - self.reordered_bytes
            && let alloc::collections::btree_map::Entry::Vacant(slot) =
                self.reordered.entry(append.entry.index)
        {
            self.reordered_bytes += bytes;
            slot.insert(append);
        }
    }
}

#[derive(Debug)]
pub(super) struct PendingReplacement {
    entry: Entry,
    previous: Anchor,
    leader_commit: LogIndex,
    revision: LogRevision,
}

#[derive(Debug)]
pub(super) struct PendingPrefix {
    leader: NodeId,
    revision: LogRevision,
    message: Message,
    first: LogIndex,
    through: LogIndex,
}

impl Node {
    pub(super) fn heartbeat_timeout(&mut self, effects: &mut VecDeque<Effect>) {
        let RoleState::Leader(peers) = &mut self.role else {
            return;
        };
        for progress in peers.values_mut() {
            progress.repaired_gap_this_tick = false;
            progress.recovery_ticks = progress.recovery_ticks.saturating_sub(1);
            if progress.repair.as_mut().is_some_and(RepairAttempt::tick) {
                progress.repair = None;
            }
        }
        self.replicate(None, Replicate::Retry, effects);
        if self.multicast.is_some() {
            // A lease can expire while the leader has nothing new to persist.
            self.replicate(None, Replicate::New, effects);
        }
        effects.push_back(Effect::ResetTimer(Timer::Heartbeat));
    }

    pub(super) fn append_entries(
        &mut self,
        leader: NodeId,
        term: Term,
        message: Message,
        rest: &mut dyn Iterator<Item = Entry>,
        effects: &mut VecDeque<Effect>,
    ) {
        if term == 0 || term < self.hard_state.current_term {
            effects.push_back(self.append_rejection(leader, self.last_log_index() + 1));
            return;
        }
        if term > self.hard_state.current_term {
            return self.persist_hard_state(
                HardState {
                    current_term: term,
                    voted_for: None,
                },
                AfterHardStatePersisted::Append { leader, message },
                effects,
            );
        }
        self.accept_append(leader, message, rest, effects);
    }

    /// Whether an archived follower prefix read is outstanding.
    #[must_use]
    pub fn prefix_read_pending(&self) -> bool {
        self.pending_prefix.is_some()
    }

    fn accepts_prefix_read(&self, read: &PendingPrefix) -> bool {
        let Message::AppendEntries { term, .. } = read.message else {
            unreachable!("prefix reads are planned for appends");
        };
        self.pending_write.is_none()
            && matches!(&self.role, RoleState::Follower(Some(progress))
                if progress.matched.leader == read.leader)
            && term == self.hard_state.current_term
            && read.revision == self.log.revision
            && read.first > self.log.anchor.position.index
    }

    /// Complete the single outstanding prefix read with the first entry's
    /// cumulative byte end and the requested entries. Ignore stale results.
    pub fn complete_prefix_read(
        &mut self,
        result: Result<(u64, Vec<Entry>), String>,
        effects: &mut VecDeque<Effect>,
    ) {
        let Some(read) = self.pending_prefix.take() else {
            return;
        };
        if !self.accepts_prefix_read(&read) {
            return;
        }
        let (first_byte_end, entries) = match result {
            Ok(batch) => batch,
            Err(error) => {
                effects.push_back(Effect::HistoryReadFailed(error));
                return;
            }
        };
        if !entries
            .iter()
            .map(|entry| entry.index)
            .eq(read.first..=read.through)
        {
            effects.push_back(Effect::HistoryReadFailed(
                "incomplete follower prefix read".into(),
            ));
            return;
        }
        let start = effects.len();
        self.check_append(
            read.leader,
            read.message,
            Some((first_byte_end, &entries)),
            &mut core::iter::empty(),
            effects,
        );
        self.check_history(start, effects);
    }

    pub(super) fn accept_append(
        &mut self,
        leader: NodeId,
        mut message: Message,
        rest: &mut dyn Iterator<Item = Entry>,
        effects: &mut VecDeque<Effect>,
    ) {
        let Message::AppendEntries {
            term,
            prev_log_index,
            prev_log_term,
            leader_commit,
            ref mut entry,
        } = message
        else {
            return;
        };
        debug_assert_eq!(term, self.hard_state.current_term);
        if entry
            .as_ref()
            .is_some_and(|entry| !valid_entry_term(entry, prev_log_term, term))
        {
            effects.push_back(self.append_rejection(leader, self.last_log_index() + 1));
            return;
        }
        match &self.role {
            RoleState::Follower(Some(progress)) if progress.matched.leader == leader => {}
            _ => self.follow(leader),
        }
        let last = self.last_log_index();
        if prev_log_index < self.log.anchor.position.index {
            return self.reject_append(
                leader,
                self.log.anchor.position.index.saturating_add(1),
                effects,
            );
        }
        if prev_log_index > last {
            if let Some(entry) = entry.take()
                && prev_log_index.checked_add(1) == Some(entry.index)
            {
                self.observe_ahead(
                    last,
                    DeferredAppend {
                        prev_log_term,
                        leader_commit,
                        entry,
                    },
                );
            }
            return self.reject_append(leader, last + 1, effects);
        }
        let floor = self.log.anchor.position.index;
        let base = self.log.hot_base;
        let cold_previous = prev_log_index > floor && prev_log_index < base;
        let cold_entry = entry.as_ref().is_some_and(|entry| {
            entry.index <= base && prev_log_index.checked_add(1) == Some(entry.index)
        });
        if self.log.cold_entry_bytes.is_some() && (cold_previous || cold_entry) {
            effects.push_back(Effect::ResetTimer(Timer::Election));
            if self.pending_prefix.is_none() {
                let first = if cold_previous {
                    prev_log_index
                } else {
                    prev_log_index + 1
                };
                let through = prev_log_index + u64::from(cold_entry);
                self.pending_prefix = Some(PendingPrefix {
                    leader,
                    revision: self.log.revision,
                    message,
                    first,
                    through,
                });
                effects.push_back(Effect::CheckAppendPrefix { first, through });
            }
            return;
        }
        self.check_append(leader, message, None, rest, effects);
    }

    fn check_append(
        &mut self,
        leader: NodeId,
        message: Message,
        archived: Option<(u64, &[Entry])>,
        rest: &mut dyn Iterator<Item = Entry>,
        effects: &mut VecDeque<Effect>,
    ) {
        let Message::AppendEntries {
            prev_log_index,
            prev_log_term,
            leader_commit,
            entry,
            ..
        } = message
        else {
            unreachable!("only appends need prefix checks");
        };
        let last = self.last_log_index();
        let archived_entry = |index| {
            archived.and_then(|(_, entries)| entries.iter().find(|entry| entry.index == index))
        };
        let previous = archived_entry(prev_log_index)
            .map(|entry| entry.term)
            .or_else(|| self.log.term_at(prev_log_index));
        if previous != Some(prev_log_term) {
            return self.reject_append(leader, prev_log_index.max(1), effects);
        }
        if entry
            .as_ref()
            .is_some_and(|entry| prev_log_index.checked_add(1) != Some(entry.index))
        {
            return self.reject_append(leader, last + 1, effects);
        }
        if let Some(incoming) = entry.as_ref()
            && let Some(retained) = archived_entry(incoming.index)
                .map(alloc::borrow::Cow::Borrowed)
                .or_else(|| self.log.entry_at(incoming.index))
            && retained.as_ref() != incoming
        {
            if !super::log::can_replace_suffix(
                retained.term,
                incoming.term,
                incoming.index,
                self.log.commit_index,
                self.log.durable_index,
                last,
            ) {
                return self.reject_append(leader, incoming.index, effects);
            }
            let Some(revision) = self.log.revision.next() else {
                return self.reject_append(leader, incoming.index, effects);
            };
            let byte_end = archived
                .filter(|(_, entries)| entries[0].index == prev_log_index)
                .map_or_else(|| self.log.byte_end(prev_log_index), |(end, _)| end);
            self.pending_write = Some(PendingWrite::ReplaceSuffix(PendingReplacement {
                entry: incoming.clone(),
                previous: Anchor {
                    position: LogPosition {
                        index: prev_log_index,
                        term: prev_log_term,
                    },
                    byte_end,
                },
                leader_commit,
                revision,
            }));
            effects.extend([
                Effect::ResetTimer(Timer::Election),
                Effect::Persist(Write::ReplaceSuffix(
                    revision,
                    entry.expect("conflicting entry exists"),
                )),
            ]);
            return;
        }
        let through = entry.as_ref().map_or(prev_log_index, |entry| entry.index);
        if entry.is_none()
            && let RoleState::Follower(Some(progress)) = &mut self.role
            && self.multicast.is_none()
        {
            // A keepalive gives a new chance to ask for a gap if the
            // previous request or repair was lost.
            progress.reported_gap = 0;
        }
        if let Some(first) = entry.filter(|entry| entry.index > last) {
            self.stage_appends(first, leader_commit, rest, effects);
        } else {
            self.finish_append(through, leader_commit, effects);
        }
    }

    fn stage_appends(
        &mut self,
        first: Entry,
        leader_commit: LogIndex,
        rest: &mut dyn Iterator<Item = Entry>,
        effects: &mut VecDeque<Effect>,
    ) {
        let RoleState::Follower(Some(progress)) = &mut self.role else {
            unreachable!("append accepted without an active leader");
        };
        let after = first.index - 1;
        let mut last = first.position();
        self.log.push(first);
        // Let the normal receive loop check buffered entries as soon as their
        // predecessor arrives, before taking more from the current frame.
        while last.index - after < MAX_APPEND_RANGE_ENTRIES
            && let Some(next) = last.index.checked_add(1)
            && progress
                .reordered
                .first_key_value()
                .is_none_or(|(&index, _)| index > next)
            && let Some(entry) = rest.next()
            && entry.index == next
            && entry.term == last.term
        {
            last = entry.position();
            self.log.push(entry);
        }
        progress.note_match(last.index, leader_commit);
        effects.extend([
            Effect::ResetTimer(Timer::Election),
            Effect::PersistAppends {
                revision: self.log.revision,
                after,
                through: last.index,
            },
        ]);
    }

    fn observe_ahead(&mut self, last: LogIndex, append: DeferredAppend) {
        let RoleState::Follower(Some(progress)) = &mut self.role else {
            unreachable!("append established an active leader");
        };
        let index = append.entry.index;
        progress.observed_ahead = progress.observed_ahead.max(index);
        let distance = self
            .replication_window
            .get()
            .min(u32::from(MAX_REORDER_ENTRIES));
        if index - last <= LogIndex::from(distance) {
            progress.defer_append(append);
        } else {
            self.beyond_reorder_horizon
                .set(self.beyond_reorder_horizon.get().saturating_add(1));
        }
    }

    pub(super) fn follow(&mut self, leader: NodeId) {
        self.role = RoleState::Follower(Some(FollowerProgress::new(
            leader,
            self.hard_state.current_term,
            self.log.revision,
        )));
    }

    pub(super) fn reset_compacted_repairs(&mut self, floor: LogIndex) {
        if let Some(live) = &mut self.multicast {
            live.start = live.start.max(floor);
        }
        if let RoleState::Leader(peers) = &mut self.role {
            for progress in peers.values_mut() {
                if progress.match_index < floor {
                    progress.pending_gap = None;
                    progress.repair = None;
                    progress.receipt_fresh = false;
                    progress.recovery_prefix = None;
                    progress.recovery_ticks = 0;
                    progress.recovery_fence = None;
                }
            }
        }
    }

    /// Processes one buffered append whose predecessor is now present.
    /// Call only when the runtime can accept another persistence effect.
    #[must_use]
    pub fn resume_append(&mut self) -> Option<Vec<Effect>> {
        let mut effects = VecDeque::new();
        self.resume_append_into(&mut effects)
            .then(|| effects.into())
    }

    /// Resume one buffered append, appending its effects to the caller's queue.
    #[must_use]
    pub fn resume_append_into(&mut self, effects: &mut VecDeque<Effect>) -> bool {
        if self.pending_write.is_some() {
            return false;
        }
        let next = self.last_log_index().saturating_add(1);
        let RoleState::Follower(Some(progress)) = &mut self.role else {
            return false;
        };
        if progress
            .reordered
            .first_key_value()
            .is_none_or(|(&index, _)| index > next)
        {
            return false;
        }
        let Some((index, append)) = progress.reordered.pop_first() else {
            return false;
        };
        progress.reordered_bytes -= append.entry.command.len();
        let leader = progress.matched.leader;
        let start = effects.len();
        self.accept_append(
            leader,
            Message::AppendEntries {
                term: self.hard_state.current_term,
                prev_log_index: index - 1,
                prev_log_term: append.prev_log_term,
                leader_commit: append.leader_commit,
                entry: Some(append.entry),
            },
            &mut core::iter::empty(),
            effects,
        );
        self.check_history(start, effects);
        true
    }

    pub(super) fn log_suffix_replaced(
        &mut self,
        revision: LogRevision,
        effects: &mut VecDeque<Effect>,
    ) {
        let Some(PendingWrite::ReplaceSuffix(pending)) = &self.pending_write else {
            return;
        };
        if pending.revision != revision {
            return;
        }
        let Some(PendingWrite::ReplaceSuffix(pending)) = self.pending_write.take() else {
            unreachable!("matched pending replacement");
        };
        let index = pending.entry.index;
        self.log.truncate(pending.previous);
        self.log.push(pending.entry);
        self.log.revision = revision;
        self.log.replication_index = index;
        self.log.durable_index = index;
        let RoleState::Follower(Some(progress)) = &self.role else {
            unreachable!("suffix replaced without an active leader");
        };
        self.follow(progress.matched.leader);
        self.finish_append(index, pending.leader_commit, effects);
    }

    fn finish_append(
        &mut self,
        through: LogIndex,
        leader_commit: LogIndex,
        effects: &mut VecDeque<Effect>,
    ) {
        let context = self.ack_context();
        let RoleState::Follower(Some(progress)) = &mut self.role else {
            unreachable!("append accepted without an active leader");
        };
        effects.push_back(Effect::ResetTimer(Timer::Election));
        progress.note_match(through, leader_commit);
        let matched = MatchedAppend {
            through,
            ..progress.matched
        };
        if let AppendAck::Send(effect) = append_ack(matched, context) {
            effects.push_back(effect);
            self.advance_follower_commit(effects);
        }
    }

    pub(super) fn report_append_progress(&mut self, effects: &mut VecDeque<Effect>) {
        let last = self.last_log_index();
        let next = last.saturating_add(1);
        let RoleState::Follower(Some(progress)) = &mut self.role else {
            return;
        };
        let term = self.hard_state.current_term;
        let through = progress.matched.through;
        if through > self.log.durable_index && through > progress.reported_receipt {
            progress.reported_receipt = through;
            effects.push_back(Effect::Send {
                recipient: progress.matched.leader,
                message: Message::AppendReceipt { term, through },
            });
        }
        // Prefer stopping before the first retained entry. If all later
        // bodies were discarded, the observed index itself also needs repair.
        let missing_through = progress
            .reordered
            .first_key_value()
            .map_or(progress.observed_ahead, |(&buffered, _)| {
                buffered.saturating_sub(1)
            });
        if missing_through > last && next > progress.reported_gap {
            progress.reported_gap = next;
            effects.push_back(Effect::Send {
                recipient: progress.matched.leader,
                message: Message::AppendGap {
                    term,
                    first: next,
                    through: missing_through,
                },
            });
        }
    }

    pub(super) fn repair_append_gap(
        &mut self,
        follower: NodeId,
        term: Term,
        first: LogIndex,
        through: LogIndex,
        effects: &mut VecDeque<Effect>,
    ) {
        if term != self.hard_state.current_term || first == 0 || first > through {
            return;
        }
        let multicast_sent = self
            .multicast
            .as_ref()
            .map(|live| live.sent_through().max(live.start));
        let RoleState::Leader(peers) = &mut self.role else {
            return;
        };
        let Some(progress) = peers.get_mut(&follower) else {
            return;
        };
        if progress.probe_previous.is_some()
            || (multicast_sent.is_none() && progress.repaired_gap_this_tick)
            || through <= progress.match_index
            || through > progress.sent_through.max(multicast_sent.unwrap_or(0))
        {
            return;
        }
        // A durable ACK can overtake a gap request. Keep its missing suffix
        // and spend the repair budget only above the confirmed prefix.
        let first = first.max(progress.match_index + 1);
        if first <= self.log.anchor.position.index
            || progress.previous() < self.log.anchor.position.index
        {
            return;
        }
        if let Some(multicast_sent) = multicast_sent {
            let prefix = first - 1;
            if progress
                .recovery_prefix
                .is_none_or(|previous| prefix > previous)
            {
                // Repeated requests for one hole must not renew the hold.
                progress.recovery_prefix = Some(prefix);
                progress.recovery_ticks = RECOVERY_LEASE_TICKS;
            }
            if progress
                .repair
                .is_some_and(|attempt| first <= attempt.through)
            {
                return;
            }
            // A later starting point reports that this follower has moved
            // past the old hole. A reordered report cannot move it back.
            if progress
                .pending_gap
                .is_some_and(|(pending, _)| pending >= first)
            {
                return;
            }
            let eligible = progress.eligible(
                &self.log,
                multicast_sent,
                self.replication_window.get().into(),
                self.replication_window_bytes,
            );
            if first <= eligible {
                let capped = self.log.window_tip(
                    first - 1,
                    through
                        .min(eligible)
                        .min(first.saturating_add(MAX_SELECTIVE_REPAIR_ENTRIES - 1)),
                    MAX_SELECTIVE_REPAIR_BYTES,
                );
                progress.pending_gap = Some((first, capped));
            }
            return;
        }
        progress.repaired_gap_this_tick = true;
        let capped = self
            .log
            .window_tip(first - 1, through, MAX_GAP_REPAIR_BYTES);
        if capped < first {
            return;
        }
        Self::emit_range(
            &self.log,
            term,
            Range {
                after: first - 1,
                through: capped,
            },
            AppendRoute::GapRepair(Some(follower)),
            effects,
        );
    }

    pub(super) fn flush_append_repairs(&mut self, effects: &mut VecDeque<Effect>) {
        let RoleState::Leader(peers) = &mut self.role else {
            return;
        };
        let Some(live) = &mut self.multicast else {
            return;
        };
        for (&peer, progress) in peers {
            if let Some((first, through)) = progress.pending_gap.take()
                && through > progress.match_index.max(self.log.anchor.position.index)
            {
                let after = (first - 1)
                    .max(progress.match_index)
                    .max(self.log.anchor.position.index);
                progress.sent_through = progress.sent_through.max(through);
                progress.repair = Some(RepairAttempt {
                    through,
                    handed_through: after,
                    ticks: 0,
                });
                live.repairs.push((Range { after, through }, peer));
            }
        }
        let term = self.hard_state.current_term;
        live.emit_repairs(&self.log, term, effects);
    }

    /// Records the part of a planned repair accepted by the UDP socket.
    /// A group send can cover an outstanding range for several receivers.
    pub fn repair_handed_off(
        &mut self,
        term: Term,
        peer: Option<NodeId>,
        first: LogIndex,
        through: LogIndex,
    ) {
        if term != self.hard_state.current_term {
            return;
        }
        let RoleState::Leader(peers) = &mut self.role else {
            return;
        };
        for (&id, progress) in peers {
            if peer.is_none_or(|peer| peer == id)
                && let Some(attempt) = &mut progress.repair
                && first <= attempt.handed_through.saturating_add(1)
                && through > attempt.handed_through
            {
                attempt.handed_through = through.min(attempt.through);
                attempt.ticks = 0;
            }
        }
    }

    /// Records a live multicast frame that reached the UDP socket or was
    /// explicitly discarded by the bounded send queue. A discarded range
    /// can still be requested, including when it was the final live frame.
    pub fn live_send_resolved(&mut self, term: Term, through: LogIndex) {
        if term == self.hard_state.current_term
            && let RoleState::Leader(_) = self.role
            && let Some(live) = &mut self.multicast
        {
            live.resolved_live = live.resolved_live.max(through.min(live.sent));
        }
    }

    pub(super) fn append_probe(
        &mut self,
        from: NodeId,
        term: Term,
        through: LogIndex,
        effects: &mut VecDeque<Effect>,
    ) {
        if term != self.hard_state.current_term {
            return;
        }
        if let RoleState::Follower(Some(progress)) = &mut self.role
            && progress.matched.leader == from
        {
            progress.observed_ahead = progress.observed_ahead.max(through);
            progress.reported_gap = 0;
            // The previous data or ACK may have been lost. Only the
            // locally matched prefix can be acknowledged, and the normal
            // append path still waits for its WAL completion.
            let matched = progress.matched.through;
            let requested = progress.requested_commit;
            if matched >= self.log.anchor.position.index {
                self.finish_append(matched, requested, effects);
            }
            self.report_append_progress(effects);
        }
    }

    pub(super) fn append_receipt(&mut self, follower: NodeId, term: Term, through: LogIndex) {
        let multicast_sent = self.multicast.as_ref().map_or(0, LiveStream::sent_through);
        if term == self.hard_state.current_term
            && let RoleState::Leader(peers) = &mut self.role
            && let Some(progress) = peers.get_mut(&follower)
            && progress.probe_previous.is_none()
            && through > progress.match_index
        {
            let sent = progress.sent_through.max(multicast_sent);
            let received = advance_received(progress.received_through, sent, through);
            if received > progress.received_through {
                progress.received_through = received;
                progress.receipt_fresh = true;
            }
        }
    }

    pub(super) fn append_response(
        &mut self,
        follower: NodeId,
        term: Term,
        accepted: bool,
        match_index: LogIndex,
        retry_index: LogIndex,
        effects: &mut VecDeque<Effect>,
    ) {
        if term > self.hard_state.current_term {
            return self.persist_hard_state(
                HardState {
                    current_term: term,
                    voted_for: None,
                },
                AfterHardStatePersisted::StepDown,
                effects,
            );
        }
        if term != self.hard_state.current_term {
            return;
        }
        if !accepted && (retry_index == 0 || retry_index > self.last_log_index().saturating_add(1))
        {
            return;
        }
        let multicast_sent = self.multicast.as_ref().map_or(0, LiveStream::sent_through);
        let RoleState::Leader(peers) = &mut self.role else {
            return;
        };
        let Some(progress) = peers.get_mut(&follower) else {
            return;
        };
        if accepted {
            if match_index < self.log.anchor.position.index {
                return;
            }
            let was_compacted = progress.previous() < self.log.anchor.position.index;
            let Some(next_match) = advance_match(
                progress.match_index,
                progress.sent_through.max(multicast_sent),
                match_index,
                progress.probe_previous.is_some(),
            ) else {
                return;
            };
            progress.match_index = next_match;
            if progress.probe_previous.take().is_some() || was_compacted {
                progress.sent_through = progress.match_index;
            }
            let old_commit = self.log.commit_index;
            self.advance_leader_commit(effects);
            if self.log.commit_index > old_commit {
                self.replicate(None, Replicate::Commit, effects);
            } else {
                self.replicate(Some(follower), Replicate::New, effects);
            }
            return;
        }
        // In the pipeline a rejection can be for an out-of-order or obsolete
        // datagram. Keep the confirmed prefix and let the timer retry the gap.
        let Some(previous) = progress.probe_previous else {
            return;
        };
        let hinted = retry_index - 1;
        let previous = if hinted > previous && hinted <= self.log.durable_index {
            // A compacted follower can hint at its boundary. Prove it by append.
            hinted
        } else {
            hinted.min(previous.saturating_sub(1))
        };
        progress.probe_previous = (previous != 0).then_some(previous);
        if previous == 0 {
            progress.sent_through = progress.match_index;
        }
        if previous >= self.log.anchor.position.index {
            self.replicate(Some(follower), Replicate::Retry, effects);
        }
    }

    /// Admit a local proposal and borrow the staged entry for persistence.
    ///
    /// # Errors
    ///
    /// Returns the command if the caller should retry it or forward it to a
    /// leader. A completely exhausted log index is a terminal failure.
    pub fn propose(&mut self, command: Bytes) -> Result<(LogRevision, &Entry), ProposalError> {
        if self.pending_write.is_some() {
            return Err(ProposalError::Retry(command));
        }
        let RoleState::Leader(_) = self.role else {
            return Err(ProposalError::NotLeader {
                leader: self.leader_id(),
                command,
            });
        };
        let Some(index) = self.last_log_index().checked_add(1) else {
            return Err(ProposalError::LogFull);
        };
        let entry = Entry {
            index,
            term: self.hard_state.current_term,
            command,
        };
        let committed = self.log.commit_index;
        let outstanding = self
            .log
            .byte_end(index - 1)
            .saturating_sub(self.log.byte_end(committed));
        if let Some(error) = &*self.log.history_error.borrow() {
            return Err(ProposalError::HistoryReadFailed(error.clone()));
        }
        // A current-term entry can establish commit across an inherited suffix.
        if index - 1 != self.log.inherited_index
            && (index - committed > MAX_UNCOMMITTED_ENTRIES
                || (outstanding != 0
                    && entry.replication_bytes()
                        > self.uncommitted_bytes.saturating_sub(outstanding)))
        {
            return Err(ProposalError::Retry(entry.command));
        }
        Ok((self.log.revision, self.log.push(entry)))
    }

    pub(super) fn become_leader(&mut self, effects: &mut VecDeque<Effect>) {
        let durable = self.log.durable_index;
        self.log.inherited_index = self.last_log_index();
        if let Some(live) = &mut self.multicast {
            *live = LiveStream {
                start: durable,
                ..LiveStream::default()
            };
        }
        let peers = self
            .other_voters()
            .map(|peer| {
                (
                    peer,
                    PeerProgress {
                        probe_previous: (durable != 0).then_some(durable),
                        ..PeerProgress::default()
                    },
                )
            })
            .collect();
        self.role = RoleState::Leader(peers);
        self.replicate(None, Replicate::Retry, effects);
        effects.push_back(Effect::ResetTimer(Timer::Heartbeat));
    }

    pub(super) fn log_submitted(
        &mut self,
        revision: LogRevision,
        through: LogIndex,
        effects: &mut VecDeque<Effect>,
    ) {
        let RoleState::Leader(_) = self.role else {
            return;
        };
        if revision != self.log.revision
            || through <= self.log.replication_index
            || through > self.last_log_index()
        {
            return;
        }
        self.log.replication_index = through;
        self.replicate(None, Replicate::New, effects);
    }

    pub(super) fn replicate_pending(
        &mut self,
        commit_advanced: bool,
        effects: &mut VecDeque<Effect>,
    ) {
        let mode = if commit_advanced {
            Replicate::Commit
        } else {
            Replicate::New
        };
        self.replicate(None, mode, effects);
    }

    fn replicate(&mut self, peer: Option<NodeId>, mode: Replicate, effects: &mut VecDeque<Effect>) {
        let RoleState::Leader(peers) = &mut self.role else {
            return;
        };
        let window = self.replication_window.get().into();
        let bytes = self.replication_window_bytes;
        let term = self.hard_state.current_term;
        let mut available = self.log.replication_index;
        let mut watermark = None;
        if let Some(live) = &mut self.multicast {
            if mode == Replicate::Retry {
                available = available.min(live.start.max(live.sent));
                watermark = peer
                    .is_none()
                    .then_some(available.min(live.start.max(live.resolved_live)));
            } else {
                if peer.is_some() {
                    return;
                }
                if let Some(range) = live.plan_live(&self.log, window, bytes, peers) {
                    Self::emit_range(&self.log, term, range, AppendRoute::MulticastLive, effects);
                    return;
                }
                if mode == Replicate::New {
                    return;
                }
                // No live data to piggyback the commit watermark.
                available = 0;
            }
        }

        let start = effects.len();
        let peers = peers.range_mut(peer.unwrap_or(NodeId::MIN)..=peer.unwrap_or(NodeId::MAX));
        for (&recipient, progress) in peers {
            if progress.needs_snapshot(&self.log, term, recipient, mode, effects) {
                continue;
            }
            if let Some(through) = watermark
                && progress.probe_previous.is_none()
            {
                Self::keepalive(&self.log, term, recipient, progress.match_index, effects);
                if through > progress.match_index {
                    effects.push_back(Effect::Send {
                        recipient,
                        message: Message::AppendProbe { term, through },
                    });
                }
                continue;
            }
            let through = progress.eligible(&self.log, available, window, bytes);
            if let Some(range) = progress.plan_appends(through, mode) {
                Self::emit_range(
                    &self.log,
                    term,
                    range,
                    AppendRoute::Peer(recipient),
                    effects,
                );
            }
        }
        if peer.is_none() {
            // Equal appends stay adjacent so unicast can share one encoding.
            effects.make_contiguous()[start..].sort_unstable_by_key(|effect| {
                if let Effect::SendAppend(append) = effect {
                    let peer = match append.route {
                        AppendRoute::Peer(peer) => peer,
                        _ => 0,
                    };
                    (append.after, append.through, peer)
                } else {
                    (0, 0, 0)
                }
            });
        }
    }

    fn emit_range(
        log: &LogState,
        term: Term,
        Range { after, through }: Range,
        route: AppendRoute,
        effects: &mut VecDeque<Effect>,
    ) {
        let anchor = log.anchor.position.index;
        let mut after = after;
        let mut through = through;
        if log.cold_entry_bytes.is_some() && after < log.hot_base {
            through = through
                .min(log.hot_base)
                .min(after.saturating_add(MAX_APPEND_RANGE_ENTRIES));
        }
        loop {
            let end = through.min(after.saturating_add(MAX_APPEND_RANGE_ENTRIES));
            let previous_term = if after == anchor || after >= log.hot_base {
                log.term_at(after)
            } else {
                None
            };
            effects.push_back(Effect::SendAppend(AppendRange {
                route,
                term,
                revision: log.revision,
                leader_commit: log.commit_index,
                after,
                through: end,
                previous_term,
            }));
            if end == through {
                break;
            }
            after = end;
        }
    }

    fn keepalive(
        log: &LogState,
        term: Term,
        recipient: NodeId,
        previous: LogIndex,
        effects: &mut VecDeque<Effect>,
    ) {
        Self::emit_range(
            log,
            term,
            Range {
                after: previous,
                through: previous,
            },
            AppendRoute::Peer(recipient),
            effects,
        );
    }

    fn append_rejection(&self, leader: NodeId, retry_index: LogIndex) -> Effect {
        Effect::Send {
            recipient: leader,
            message: Message::AppendResponse {
                term: self.hard_state.current_term,
                accepted: false,
                match_index: 0,
                retry_index,
            },
        }
    }

    fn reject_append(&self, leader: NodeId, retry_index: LogIndex, effects: &mut VecDeque<Effect>) {
        effects.extend([
            self.append_rejection(leader, retry_index),
            Effect::ResetTimer(Timer::Election),
        ]);
    }
}
