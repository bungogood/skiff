use alloc::{collections::BTreeMap, vec, vec::Vec};
use bytes::Bytes;

use crate::{
    Effect, Entry, HardState, LogIndex, LogRevision, Message, NodeId, ProposalError, Term, Timer,
};

use super::{
    LogState, Node, PendingWrite, RoleState,
    append_ack::{AppendAck, MatchedAppend, append_ack},
    election::AfterHardStatePersisted,
    receipt::{advance_received, retry_after},
};

const MAX_REORDER_ENTRIES: u16 = 256;
const MAX_REORDER_BYTES: usize = 256 * 1024;
const MAX_GAP_REPAIR_ENTRIES: LogIndex = 256;
const MAX_GAP_REPAIR_BYTES: u64 = 2 * 1024;
const MAX_SELECTIVE_REPAIR_ENTRIES: LogIndex = 4_096;
const MAX_SELECTIVE_REPAIR_BYTES: u64 = 192 * 1024;
const RECOVERY_LEASE_TICKS: u8 = 4;
const MAX_UNCOMMITTED_ENTRIES: LogIndex = 1_048_576;

#[derive(Clone, Copy, Debug)]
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

    // The first value is the predecessor. Equal bounds mean an empty append.
    fn plan_appends(&mut self, through: LogIndex, mode: Replicate) -> Option<(LogIndex, LogIndex)> {
        if let Some(previous) = self.probe_previous {
            if mode != Replicate::Retry {
                return None;
            }
            let tip = previous.checked_add(1).filter(|&index| index <= through);
            let tip = tip.unwrap_or(previous);
            self.sent_through = self.sent_through.max(tip);
            return Some((previous, tip));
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
            return Some((after, through));
        }
        match mode {
            Replicate::New => None,
            Replicate::Retry => Some((after, after)),
            Replicate::Commit => Some((self.match_index, self.match_index)),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum MulticastRepairPolicy {
    #[default]
    Periodic,
    Selective,
    Directed,
    RecoveryHold,
    Tcp,
}

#[derive(Debug, Default)]
pub(super) struct LiveStream {
    pub(super) repair: MulticastRepairPolicy,
    // Inherited entries are repaired by unicast. A leader must be able to send
    // a current-term entry even if its inherited suffix exceeds a window.
    start: LogIndex,
    sent: LogIndex,
    resolved_live: LogIndex,
    repaired_through: LogIndex,
}

impl LiveStream {
    pub(super) fn selective(&self) -> bool {
        self.repair != MulticastRepairPolicy::Periodic
    }

    pub(super) fn hold_for_recovery(&self) -> bool {
        [
            MulticastRepairPolicy::RecoveryHold,
            MulticastRepairPolicy::Tcp,
        ]
        .contains(&self.repair)
    }

    fn sent_through(&self) -> LogIndex {
        self.sent.max(self.repaired_through)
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
    pub(super) leader: NodeId,
    pub(super) matched_index: LogIndex,
    pub(super) requested_commit: LogIndex,
    pub(super) pending_ack_indexes: Vec<LogIndex>,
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
    const fn new(leader: NodeId) -> Self {
        Self {
            leader,
            matched_index: 0,
            requested_commit: 0,
            pending_ack_indexes: Vec::new(),
            reported_receipt: 0,
            reported_gap: 0,
            observed_ahead: 0,
            reordered: BTreeMap::new(),
            reordered_bytes: 0,
        }
    }

    fn note_match(&mut self, through: LogIndex, leader_commit: LogIndex) {
        self.matched_index = self.matched_index.max(through);
        self.requested_commit = self.requested_commit.max(leader_commit);
    }

    fn wait_for_ack(&mut self, through: LogIndex) {
        let indexes = &mut self.pending_ack_indexes;
        if indexes.last().is_none_or(|&last| last < through) {
            indexes.push(through);
        } else if let Err(position) = indexes.binary_search(&through) {
            indexes.insert(position, through);
        }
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
    leader_commit: LogIndex,
    revision: LogRevision,
}

impl Node {
    /// Accepts an ordinary new entry from the already-established leader.
    /// The caller must reserve write capacity and reset the election timer
    /// on success, then report durability through the usual event.
    ///
    /// # Errors
    ///
    /// Returns the unchanged message for processing with [`Self::step`] if
    /// it needs term handling, repair, a barrier, or an immediate response.
    pub fn accept_next_append(
        &mut self,
        from: NodeId,
        message: Message,
    ) -> Result<(LogRevision, Entry), Message> {
        let Message::AppendEntries {
            term,
            prev_log_index,
            prev_log_term,
            leader_commit,
            entry: Some(entry),
        } = &message
        else {
            return Err(message);
        };
        if self.pending_write.is_some()
            || self.log.history_error.borrow().is_some()
            || *term == 0
            || *term != self.hard_state.current_term
            || *prev_log_index != self.last_log_index()
            || self.log.term_at(*prev_log_index) != Some(*prev_log_term)
            || prev_log_index.checked_add(1) != Some(entry.index)
            || entry.term == 0
            || entry.term > *term
        {
            return Err(message);
        }
        let RoleState::Follower(Some(progress)) = &mut self.role else {
            return Err(message);
        };
        if progress.leader != from {
            return Err(message);
        }
        progress.note_match(entry.index, *leader_commit);
        // The new index is beyond the log tail, so it cannot already be durable.
        progress.wait_for_ack(entry.index);
        self.log.push(entry.clone());
        let Message::AppendEntries {
            entry: Some(entry), ..
        } = message
        else {
            unreachable!("validated next append");
        };
        Ok((self.log.revision, entry))
    }

    pub(super) fn heartbeat_timeout(&mut self, retry: bool) -> Vec<Effect> {
        let RoleState::Leader(peers) = &mut self.role else {
            return Vec::new();
        };
        for progress in peers.values_mut() {
            progress.repaired_gap_this_tick = false;
            progress.recovery_ticks = progress.recovery_ticks.saturating_sub(1);
            if retry && progress.repair.as_mut().is_some_and(RepairAttempt::tick) {
                progress.repair = None;
            }
        }
        let mut effects = Vec::new();
        if retry {
            self.replicate_all(Replicate::Retry, &mut effects);
        } else {
            let term = self.hard_state.current_term;
            effects.extend(peers.iter().map(|(&recipient, progress)| {
                let previous = progress.probe_previous.unwrap_or(progress.match_index);
                Effect::SendKeepalive {
                    recipient,
                    message: Self::append_message(&self.log, term, previous, None),
                }
            }));
        }
        if self
            .multicast
            .as_ref()
            .is_some_and(LiveStream::hold_for_recovery)
        {
            // A lease can expire while the leader has nothing new to persist.
            self.replicate_all(Replicate::New, &mut effects);
        }
        effects.push(Effect::ResetTimer(Timer::Heartbeat));
        effects
    }

    pub(super) fn append_entries(
        &mut self,
        leader: NodeId,
        term: Term,
        message: Message,
    ) -> Vec<Effect> {
        if term == 0 || term < self.hard_state.current_term {
            return vec![self.append_rejection(leader, self.last_log_index() + 1)];
        }
        if term > self.hard_state.current_term {
            return self.persist_hard_state(
                HardState {
                    current_term: term,
                    voted_for: None,
                },
                AfterHardStatePersisted::Append { leader, message },
            );
        }
        self.accept_append(leader, message)
    }

    pub(super) fn accept_append(&mut self, leader: NodeId, message: Message) -> Vec<Effect> {
        let Message::AppendEntries {
            term,
            prev_log_index,
            prev_log_term,
            leader_commit,
            entry,
        } = message
        else {
            return Vec::new();
        };
        debug_assert_eq!(term, self.hard_state.current_term);
        if entry
            .as_ref()
            .is_some_and(|entry| entry.term == 0 || entry.term > term)
        {
            return vec![self.append_rejection(leader, self.last_log_index() + 1)];
        }
        match &self.role {
            RoleState::Follower(Some(progress)) if progress.leader == leader => {}
            _ => self.role = RoleState::Follower(Some(FollowerProgress::new(leader))),
        }
        let last = self.last_log_index();
        if prev_log_index > last {
            let distance = LogIndex::from(
                self.replication_window
                    .get()
                    .min(u32::from(MAX_REORDER_ENTRIES)),
            );
            if let Some(entry) = entry
                && prev_log_index.checked_add(1) == Some(entry.index)
                && let RoleState::Follower(Some(progress)) = &mut self.role
            {
                // Even if the body is too far ahead to retain, it shows
                // that the sender has reached beyond our missing prefix.
                progress.observed_ahead = progress.observed_ahead.max(entry.index);
                if entry.index - last <= distance {
                    progress.defer_append(DeferredAppend {
                        prev_log_term,
                        leader_commit,
                        entry,
                    });
                } else {
                    self.beyond_reorder_horizon
                        .set(self.beyond_reorder_horizon.get().saturating_add(1));
                }
            }
            return self.reject_append(leader, last + 1);
        }
        if self.log.term_at(prev_log_index) != Some(prev_log_term) {
            return self.reject_append(leader, prev_log_index.max(1));
        }
        if entry
            .as_ref()
            .is_some_and(|entry| entry.index != prev_log_index.saturating_add(1))
        {
            return self.reject_append(leader, self.last_log_index() + 1);
        }
        if let Some(incoming) = &entry
            && let Some(retained) = self.log.entry_at(incoming.index)
            && &retained != incoming
        {
            if !super::log::can_replace_suffix(
                retained.term,
                incoming.term,
                incoming.index,
                self.log.commit_index,
                self.log.durable_index,
                last,
            ) {
                return self.reject_append(leader, incoming.index);
            }
            let Some(revision) = self.log.revision.next() else {
                return self.reject_append(leader, incoming.index);
            };
            self.pending_write = Some(PendingWrite::ReplaceSuffix(PendingReplacement {
                entry: incoming.clone(),
                leader_commit,
                revision,
            }));
            return vec![
                Effect::ResetTimer(Timer::Election),
                Effect::ReplaceLogSuffix {
                    revision,
                    entry: entry.expect("conflicting entry exists"),
                },
            ];
        }
        let through = entry.as_ref().map_or(prev_log_index, |entry| entry.index);
        if entry.is_none()
            && let RoleState::Follower(Some(progress)) = &mut self.role
            && !self.multicast.as_ref().is_some_and(LiveStream::selective)
        {
            // A keepalive gives a new chance to ask for a gap if the
            // previous request or repair was lost.
            progress.reported_gap = 0;
        }
        let new_entry = entry.filter(|entry| entry.index > self.last_log_index());
        if let Some(entry) = &new_entry {
            self.log.push(entry.clone());
        }
        self.finish_append(through, leader_commit, new_entry)
    }

    /// Processes one buffered append whose predecessor is now present.
    /// Call only when the runtime can accept another persistence effect.
    #[must_use]
    pub fn resume_append(&mut self) -> Option<Vec<Effect>> {
        if self.pending_write.is_some() {
            return None;
        }
        let next = self.last_log_index().saturating_add(1);
        let RoleState::Follower(Some(progress)) = &mut self.role else {
            return None;
        };
        let (&index, _) = progress.reordered.first_key_value()?;
        if index > next {
            return None;
        }
        let (index, append) = progress.reordered.pop_first()?;
        progress.reordered_bytes -= append.entry.command.len();
        let leader = progress.leader;
        let effects = self.accept_append(
            leader,
            Message::AppendEntries {
                term: self.hard_state.current_term,
                prev_log_index: index - 1,
                prev_log_term: append.prev_log_term,
                leader_commit: append.leader_commit,
                entry: Some(append.entry),
            },
        );
        Some(self.check_history(effects))
    }

    pub(super) fn log_suffix_replaced(&mut self, revision: LogRevision) -> Vec<Effect> {
        let Some(PendingWrite::ReplaceSuffix(pending)) = &self.pending_write else {
            return Vec::new();
        };
        if pending.revision != revision {
            return Vec::new();
        }
        let Some(PendingWrite::ReplaceSuffix(pending)) = self.pending_write.take() else {
            unreachable!("matched pending replacement");
        };
        let index = pending.entry.index;
        self.log.truncate(index - 1);
        self.log.push(pending.entry);
        self.log.revision = revision;
        self.log.replication_index = index;
        self.log.durable_index = index;
        let RoleState::Follower(Some(progress)) = &mut self.role else {
            unreachable!("suffix replaced without an active leader");
        };
        progress.matched_index = 0;
        progress.requested_commit = 0;
        progress.pending_ack_indexes.clear();
        progress.reported_receipt = 0;
        progress.reported_gap = 0;
        progress.observed_ahead = 0;
        progress.reordered.clear();
        progress.reordered_bytes = 0;
        self.finish_append(index, pending.leader_commit, None)
    }

    fn finish_append(
        &mut self,
        through: LogIndex,
        leader_commit: LogIndex,
        new_entry: Option<Entry>,
    ) -> Vec<Effect> {
        let context = self.ack_context();
        let RoleState::Follower(Some(progress)) = &mut self.role else {
            unreachable!("append accepted without an active leader");
        };
        progress.note_match(through, leader_commit);
        let mut effects = vec![Effect::ResetTimer(Timer::Election)];
        let matched = MatchedAppend {
            leader: progress.leader,
            term: self.hard_state.current_term,
            through,
        };
        match append_ack(matched, context) {
            AppendAck::Send(effect) => {
                effects.push(effect);
                effects.extend(self.advance_follower_commit());
            }
            AppendAck::Wait => {
                progress.wait_for_ack(through);
                if let Some(entry) = new_entry {
                    effects.push(Effect::PersistLog {
                        revision: self.log.revision,
                        entry,
                    });
                }
            }
            AppendAck::Discard => {}
        }
        effects
    }

    pub(super) fn report_append_progress(&mut self) -> Vec<Effect> {
        let last = self.last_log_index();
        let next = last.saturating_add(1);
        let RoleState::Follower(Some(progress)) = &mut self.role else {
            return Vec::new();
        };
        let term = self.hard_state.current_term;
        let mut effects = Vec::new();
        let through = progress.matched_index;
        if through > self.log.durable_index && through > progress.reported_receipt {
            progress.reported_receipt = through;
            effects.push(Effect::Send {
                recipient: progress.leader,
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
            effects.push(Effect::Send {
                recipient: progress.leader,
                message: Message::AppendGap {
                    term,
                    first: next,
                    through: missing_through,
                },
            });
        }
        effects
    }

    pub(super) fn repair_append_gap(
        &mut self,
        follower: NodeId,
        term: Term,
        first: LogIndex,
        through: LogIndex,
    ) -> Vec<Effect> {
        if term != self.hard_state.current_term || first == 0 || first > through {
            return Vec::new();
        }
        let multicast_sent = self.multicast.as_ref().map_or(0, |live| {
            let sent = live.sent_through();
            if live.selective() {
                sent.max(live.start)
            } else {
                sent
            }
        });
        let selective = self.multicast.as_ref().is_some_and(LiveStream::selective);
        let hold_for_recovery = self
            .multicast
            .as_ref()
            .is_some_and(LiveStream::hold_for_recovery);
        let RoleState::Leader(peers) = &mut self.role else {
            return Vec::new();
        };
        let Some(progress) = peers.get_mut(&follower) else {
            return Vec::new();
        };
        if progress.probe_previous.is_some()
            || (!selective && progress.repaired_gap_this_tick)
            || through <= progress.match_index
            || through > progress.sent_through.max(multicast_sent)
        {
            return Vec::new();
        }
        // A durable ACK can overtake a gap request. Keep its missing suffix
        // and spend the repair budget only above the confirmed prefix.
        let first = first.max(progress.match_index + 1);
        if selective {
            let prefix = first - 1;
            if hold_for_recovery
                && progress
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
                return Vec::new();
            }
            // A later starting point reports that this follower has moved
            // past the old hole. A reordered report cannot move it back.
            if progress
                .pending_gap
                .is_some_and(|(pending, _)| pending >= first)
            {
                return Vec::new();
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
            return Vec::new();
        }
        progress.repaired_gap_this_tick = true;
        let capped = self.log.window_tip(
            first - 1,
            through.min(first.saturating_add(MAX_GAP_REPAIR_ENTRIES - 1)),
            MAX_GAP_REPAIR_BYTES,
        );
        if self.multicast.is_some() {
            progress.pending_gap = Some((first, capped));
            return Vec::new();
        }
        (first..=capped)
            .map(|index| Self::append_effect(&self.log, term, follower, index - 1, Some(index)))
            .collect()
    }

    pub(super) fn flush_append_repairs(&mut self) -> Vec<Effect> {
        let RoleState::Leader(peers) = &mut self.role else {
            return Vec::new();
        };
        let Some(live) = &mut self.multicast else {
            return Vec::new();
        };
        let mut ranges = Vec::new();
        for (&peer, progress) in peers {
            if let Some((first, through)) = progress.pending_gap.take()
                && through > progress.match_index
            {
                if live.selective() {
                    progress.sent_through = progress.sent_through.max(through);
                    progress.repair = Some(RepairAttempt {
                        through,
                        handed_through: first - 1,
                        ticks: 0,
                    });
                }
                ranges.push((
                    first.saturating_sub(1).max(progress.match_index),
                    through,
                    peer,
                ));
            }
        }
        let mut effects = Vec::new();
        let term = self.hard_state.current_term;
        if [
            MulticastRepairPolicy::Periodic,
            MulticastRepairPolicy::Selective,
        ]
        .contains(&live.repair)
        {
            let mut shared: Vec<_> = ranges
                .into_iter()
                .map(|(after, through, _)| (after, through))
                .collect();
            Self::emit_multicast_ranges(&self.log, term, live, &mut shared, &mut effects);
        } else {
            Self::emit_selective_ranges(&self.log, term, live, &ranges, &mut effects);
        }
        effects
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

    fn emit_selective_ranges(
        log: &LogState,
        term: Term,
        live: &mut LiveStream,
        ranges: &[(LogIndex, LogIndex, NodeId)],
        effects: &mut Vec<Effect>,
    ) {
        let mut boundaries: Vec<_> = ranges
            .iter()
            .flat_map(|&(after, through, _)| [after, through])
            .collect();
        boundaries.sort_unstable();
        boundaries.dedup();
        for pair in boundaries.windows(2) {
            let (after, through) = (pair[0], pair[1]);
            let mut demand = ranges
                .iter()
                .filter(|&&(start, end, _)| start <= after && through <= end);
            let Some(&(_, _, peer)) = demand.next() else {
                continue;
            };
            if live.repair == MulticastRepairPolicy::Tcp {
                for index in (after + 1)..=through {
                    let message = Self::append_message(log, term, index - 1, Some(index));
                    for recipient in
                        core::iter::once(peer).chain(demand.clone().map(|&(_, _, id)| id))
                    {
                        effects.push(Effect::Send {
                            recipient,
                            message: message.clone(),
                        });
                    }
                }
            } else if demand.next().is_some() {
                Self::emit_multicast_ranges(log, term, live, &mut [(after, through)], effects);
            } else {
                Self::emit_appends(log, term, peer, after, through, effects);
            }
        }
    }

    pub(super) fn append_probe(
        &mut self,
        from: NodeId,
        term: Term,
        through: LogIndex,
    ) -> Vec<Effect> {
        if term != self.hard_state.current_term {
            return Vec::new();
        }
        if let RoleState::Follower(Some(progress)) = &mut self.role
            && progress.leader == from
        {
            progress.observed_ahead = progress.observed_ahead.max(through);
            progress.reported_gap = 0;
            // The previous data or ACK may have been lost. Only the
            // locally matched prefix can be acknowledged, and the normal
            // append path still waits for its WAL completion.
            let matched = progress.matched_index;
            let requested = progress.requested_commit;
            let mut effects = self.finish_append(matched, requested, None);
            effects.extend(self.report_append_progress());
            return effects;
        }
        Vec::new()
    }

    pub(super) fn append_receipt(
        &mut self,
        follower: NodeId,
        term: Term,
        through: LogIndex,
    ) -> Vec<Effect> {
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
        Vec::new()
    }

    pub(super) fn append_response(
        &mut self,
        follower: NodeId,
        term: Term,
        accepted: bool,
        match_index: LogIndex,
        retry_index: LogIndex,
    ) -> Vec<Effect> {
        if term > self.hard_state.current_term {
            return self.persist_hard_state(
                HardState {
                    current_term: term,
                    voted_for: None,
                },
                AfterHardStatePersisted::StepDown,
            );
        }
        if term != self.hard_state.current_term {
            return Vec::new();
        }
        if !accepted && (retry_index == 0 || retry_index > self.last_log_index().saturating_add(1))
        {
            return Vec::new();
        }
        let multicast_sent = self.multicast.as_ref().map_or(0, LiveStream::sent_through);
        let RoleState::Leader(peers) = &mut self.role else {
            return Vec::new();
        };
        let Some(progress) = peers.get_mut(&follower) else {
            return Vec::new();
        };
        if accepted {
            if match_index > progress.sent_through.max(multicast_sent)
                || (match_index <= progress.match_index && progress.probe_previous.is_none())
            {
                return Vec::new();
            }
            progress.match_index = progress.match_index.max(match_index);
            if progress.probe_previous.take().is_some() {
                progress.sent_through = progress.match_index;
            }
            let old_commit = self.log.commit_index;
            let mut effects = self.advance_leader_commit();
            if self.log.commit_index > old_commit {
                self.replicate_all(Replicate::Commit, &mut effects);
            } else {
                self.replicate_peer(follower, Replicate::New, &mut effects);
            }
            return effects;
        }
        // In the pipeline a rejection can be for an out-of-order or obsolete
        // datagram. Keep the confirmed prefix and let the timer retry the gap.
        let Some(previous) = progress.probe_previous else {
            return Vec::new();
        };
        let previous = (retry_index - 1).min(previous - 1);
        progress.probe_previous = (previous != 0).then_some(previous);
        if previous == 0 {
            progress.sent_through = progress.match_index;
        }
        let mut effects = Vec::new();
        self.replicate_peer(follower, Replicate::Retry, &mut effects);
        effects
    }

    /// Admit a local proposal and return the write required to persist it.
    ///
    /// # Errors
    ///
    /// Returns the command if the caller should retry it or forward it to a
    /// leader. A completely exhausted log index is a terminal failure.
    pub fn propose(&mut self, command: Bytes) -> Result<Effect, ProposalError> {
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
        self.log.push(entry.clone());
        Ok(Effect::PersistLog {
            revision: self.log.revision,
            entry,
        })
    }

    pub(super) fn become_leader(&mut self) -> Vec<Effect> {
        let durable = self.log.durable_index;
        self.log.inherited_index = self.last_log_index();
        if let Some(live) = &mut self.multicast {
            *live = LiveStream {
                repair: live.repair,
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
                        match_index: 0,
                        sent_through: 0,
                        received_through: 0,
                        receipt_fresh: false,
                        repaired_gap_this_tick: false,
                        pending_gap: None,
                        repair: None,
                        recovery_prefix: None,
                        recovery_ticks: 0,
                        recovery_fence: None,
                        probe_previous: (durable != 0).then_some(durable),
                    },
                )
            })
            .collect();
        self.role = RoleState::Leader(peers);
        let mut effects = Vec::new();
        self.replicate_all(Replicate::Retry, &mut effects);
        effects.push(Effect::ResetTimer(Timer::Heartbeat));
        effects
    }

    pub(super) fn log_submitted(
        &mut self,
        revision: LogRevision,
        through: LogIndex,
    ) -> Vec<Effect> {
        let RoleState::Leader(_) = self.role else {
            return Vec::new();
        };
        if revision != self.log.revision
            || through <= self.log.replication_index
            || through > self.last_log_index()
        {
            return Vec::new();
        }
        self.log.replication_index = through;
        let mut effects = Vec::new();
        self.replicate_all(Replicate::New, &mut effects);
        effects
    }

    pub(super) fn replicate_pending(&mut self, commit_advanced: bool, effects: &mut Vec<Effect>) {
        let mode = if commit_advanced {
            Replicate::Commit
        } else {
            Replicate::New
        };
        self.replicate_all(mode, effects);
    }

    fn replicate_all(&mut self, mode: Replicate, effects: &mut Vec<Effect>) {
        let RoleState::Leader(peers) = &mut self.role else {
            return;
        };
        let window = self.replication_window.get().into();
        let bytes = self.replication_window_bytes;
        let term = self.hard_state.current_term;
        let mut available = self.log.replication_index;
        if let Some(live) = &mut self.multicast {
            if mode == Replicate::Retry {
                available = available.min(live.start.max(live.sent));
                let watermark = if live.hold_for_recovery() {
                    available.min(live.start.max(live.resolved_live))
                } else {
                    available
                };
                let mut ranges = Vec::new();
                for (&peer, progress) in peers {
                    if live.selective() && progress.probe_previous.is_none() {
                        effects.push(Effect::SendKeepalive {
                            recipient: peer,
                            message: Self::append_message(
                                &self.log,
                                term,
                                progress.match_index,
                                None,
                            ),
                        });
                        if watermark > progress.match_index {
                            effects.push(Effect::Send {
                                recipient: peer,
                                message: Message::AppendProbe {
                                    term,
                                    through: watermark,
                                },
                            });
                        }
                        continue;
                    }
                    let through = progress.eligible(&self.log, available, window, bytes);
                    if let Some((after, through)) = progress.plan_appends(through, mode) {
                        if after == through || live.repair == MulticastRepairPolicy::Tcp {
                            Self::emit_appends(&self.log, term, peer, after, through, effects);
                        } else {
                            ranges.push((after, through));
                        }
                    }
                }
                Self::emit_multicast_ranges(&self.log, term, live, &mut ranges, effects);
                return;
            }
            let base = self.log.commit_index.max(live.start);
            let through =
                self.log
                    .window_tip(base, available.min(base.saturating_add(window)), bytes);
            let after = live.sent.max(live.start);
            let mut recovering = false;
            if live.hold_for_recovery() {
                for peer in peers.values_mut() {
                    recovering |= peer.hold_live(after, window);
                }
            }
            if after < through && !recovering {
                for index in (after + 1)..=through {
                    effects.push(Effect::MulticastAppend(Self::append_message(
                        &self.log,
                        term,
                        index - 1,
                        Some(index),
                    )));
                }
                live.sent = through;
                return;
            }
            if mode == Replicate::New {
                return;
            }
            // With no new live data, send the commit watermark by unicast.
            available = 0;
        }
        let start = effects.len();
        for (&peer, progress) in peers {
            let through = progress.eligible(&self.log, available, window, bytes);
            if let Some((after, through)) = progress.plan_appends(through, mode) {
                Self::emit_appends(&self.log, term, peer, after, through, effects);
            }
        }
        // Keep equal appends adjacent so unicast sends can share one encoding.
        effects[start..].sort_unstable_by_key(|effect| {
            let Effect::Send {
                recipient,
                message:
                    Message::AppendEntries {
                        prev_log_index,
                        entry,
                        ..
                    },
            } = effect
            else {
                unreachable!("replication emits only append requests");
            };
            (*prev_log_index, entry.is_none(), *recipient)
        });
    }

    fn replicate_peer(&mut self, peer: NodeId, mode: Replicate, effects: &mut Vec<Effect>) {
        let RoleState::Leader(peers) = &mut self.role else {
            return;
        };
        let mut available = self.log.replication_index;
        if let Some(live) = &self.multicast {
            if mode == Replicate::New {
                return;
            }
            available = available.min(live.start.max(live.sent));
        }
        if let Some(progress) = peers.get_mut(&peer) {
            let term = self.hard_state.current_term;
            let through = progress.eligible(
                &self.log,
                available,
                self.replication_window.get().into(),
                self.replication_window_bytes,
            );
            if let Some((after, through)) = progress.plan_appends(through, mode) {
                if let Some(live) = &mut self.multicast
                    && after < through
                    && live.repair != MulticastRepairPolicy::Tcp
                {
                    Self::emit_multicast_ranges(
                        &self.log,
                        term,
                        live,
                        &mut [(after, through)],
                        effects,
                    );
                } else {
                    Self::emit_appends(&self.log, term, peer, after, through, effects);
                }
            }
        }
    }

    fn emit_multicast_ranges(
        log: &LogState,
        term: Term,
        live: &mut LiveStream,
        ranges: &mut [(LogIndex, LogIndex)],
        effects: &mut Vec<Effect>,
    ) {
        ranges.sort_unstable();
        let mut emitted = 0;
        for &(after, through) in ranges.iter() {
            let after = after.max(emitted);
            if after < through {
                for index in (after + 1)..=through {
                    effects.push(Effect::MulticastRepair(Self::append_message(
                        log,
                        term,
                        index - 1,
                        Some(index),
                    )));
                }
                emitted = through;
            }
        }
        live.repaired_through = live.repaired_through.max(emitted);
    }

    fn emit_appends(
        log: &LogState,
        term: Term,
        peer: NodeId,
        after: LogIndex,
        through: LogIndex,
        effects: &mut Vec<Effect>,
    ) {
        if after < through {
            for index in (after + 1)..=through {
                effects.push(Self::append_effect(log, term, peer, index - 1, Some(index)));
            }
        } else {
            effects.push(Self::append_effect(log, term, peer, after, None));
        }
    }

    fn append_effect(
        log: &LogState,
        term: Term,
        peer: NodeId,
        previous: LogIndex,
        index: Option<LogIndex>,
    ) -> Effect {
        Effect::Send {
            recipient: peer,
            message: Self::append_message(log, term, previous, index),
        }
    }

    fn append_message(
        log: &LogState,
        term: Term,
        previous: LogIndex,
        index: Option<LogIndex>,
    ) -> Message {
        Message::AppendEntries {
            term,
            prev_log_index: previous,
            prev_log_term: log.term_at(previous).unwrap_or(0),
            leader_commit: log.commit_index,
            entry: index.and_then(|index| log.entry_at(index)),
        }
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

    fn reject_append(&self, leader: NodeId, retry_index: LogIndex) -> Vec<Effect> {
        vec![
            self.append_rejection(leader, retry_index),
            Effect::ResetTimer(Timer::Election),
        ]
    }
}
