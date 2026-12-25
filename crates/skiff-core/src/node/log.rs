use alloc::{boxed::Box, string::String, vec::Vec};
use core::cell::RefCell;

use crate::{Entry, HistoryEntry, LogHistory, LogIndex, LogRevision, Term};

/// The in-memory tail, historical reads, and local log watermarks.
#[derive(Debug)]
pub(super) struct LogState {
    pub(super) entries: Vec<Entry>,
    // Exclusive byte end of each entry. Index zero is the empty prefix.
    pub(super) byte_ends: Vec<u64>,
    // Everything through `base` is kept in durable storage, not the hot tail.
    pub(super) base: LogIndex,
    pub(super) base_bytes: u64,
    pub(super) history: Option<Box<dyn LogHistory>>,
    pub(super) history_error: RefCell<Option<String>>,
    pub(super) inherited_index: LogIndex,
    pub(super) revision: LogRevision,
    pub(super) replication_index: LogIndex,
    pub(super) durable_index: LogIndex,
    pub(super) commit_index: LogIndex,
    pub(super) apply_requested_index: LogIndex,
    pub(super) applied_index: LogIndex,
}

impl LogState {
    pub(super) fn push(&mut self, entry: Entry) {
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

    pub(super) fn byte_end(&self, index: LogIndex) -> u64 {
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

    pub(super) fn window_tip(&self, after: LogIndex, through: LogIndex, bytes: u64) -> LogIndex {
        if through <= after {
            return through;
        }
        let end = self.byte_end(after).saturating_add(bytes);
        if after >= self.base {
            let start = usize::try_from(after - self.base).expect("hot log index fits usize");
            let limit = usize::try_from(through - self.base).expect("hot log index fits usize");
            let fit = self.byte_ends[start..limit].partition_point(|&offset| offset <= end);
            return after + fit.max(1) as LogIndex;
        }
        let history = self.history.as_ref().expect("archived log has a reader");
        let (mut low, mut high) = match history.window_bounds(after, through, end) {
            Ok(bounds) => bounds,
            Err(error) => {
                *self.history_error.borrow_mut() = Some(error);
                return after;
            }
        };
        if high == through && self.byte_end(through) <= end {
            return through;
        }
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

    pub(super) fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        if let Some(offset) = self.hot_offset(index) {
            return self.entries.get(offset).map(|entry| entry.term);
        }
        self.archived(index).map(|entry| entry.entry.term)
    }

    pub(super) fn entry_at(&self, index: LogIndex) -> Option<Entry> {
        if let Some(offset) = self.hot_offset(index) {
            return self.entries.get(offset).cloned();
        }
        self.archived(index).map(|entry| entry.entry)
    }

    pub(super) fn truncate(&mut self, keep: LogIndex) {
        if keep < self.base {
            self.base_bytes = self.byte_end(keep);
            self.base = keep;
        }
        let keep = usize::try_from(keep - self.base).expect("hot log index fits usize");
        self.entries.truncate(keep);
        self.byte_ends.truncate(keep);
    }

    pub(super) fn evict_applied(&mut self) {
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

/// A conflicting entry can replace only an uncommitted suffix, after the
/// previous revision has no outstanding appends.
pub(super) fn can_replace_suffix(
    retained_term: Term,
    incoming_term: Term,
    incoming_index: LogIndex,
    commit_index: LogIndex,
    durable_index: LogIndex,
    tail_index: LogIndex,
) -> bool {
    retained_term != incoming_term && commit_index < incoming_index && durable_index == tail_index
}
