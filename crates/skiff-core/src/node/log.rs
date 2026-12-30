use alloc::{borrow::Cow, boxed::Box, string::String, vec::Vec};
use core::cell::RefCell;

use crate::{Entry, LogHistory, LogIndex, LogPosition, LogRevision, Term};

pub(super) const MAX_APPEND_RANGE_ENTRIES: LogIndex = 256;

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Anchor {
    pub(super) position: LogPosition,
    pub(super) byte_end: u64,
}

/// The in-memory tail, historical reads, and local log watermarks.
#[derive(Debug, Default)]
pub(super) struct LogState {
    pub(super) entries: Vec<Entry>,
    // Exclusive byte end of each entry. Index zero is the empty prefix.
    pub(super) byte_ends: Vec<u64>,
    // Entries after the anchor through hot_base live only in durable storage.
    pub(super) anchor: Anchor,
    pub(super) hot_base: Anchor,
    pub(super) history: Option<Box<dyn LogHistory>>,
    pub(super) history_error: RefCell<Option<String>>,
    pub(super) cold_entry_bytes: Option<core::num::NonZeroU64>,
    pub(super) inherited_index: LogIndex,
    pub(super) revision: LogRevision,
    pub(super) replication_index: LogIndex,
    pub(super) durable_index: LogIndex,
    pub(super) commit_index: LogIndex,
    pub(super) apply_requested_index: LogIndex,
    pub(super) applied_index: LogIndex,
}

impl LogState {
    pub(super) fn push(&mut self, entry: Entry) -> &Entry {
        let end = self
            .byte_ends
            .last()
            .copied()
            .unwrap_or(self.hot_base.byte_end)
            + entry.replication_bytes();
        self.byte_ends.push(end);
        self.entries.push(entry);
        self.entries.last().expect("entry was pushed")
    }

    fn hot_offset(&self, index: LogIndex) -> Option<usize> {
        usize::try_from(index.checked_sub(self.hot_base.position.index.checked_add(1)?)?).ok()
    }

    fn archived<T>(
        &self,
        index: LogIndex,
        read: impl FnOnce(&dyn LogHistory, LogIndex, LogIndex) -> Result<T, String>,
    ) -> Option<T> {
        if index <= self.anchor.position.index
            || index > self.hot_base.position.index
            || self.history_error.borrow().is_some()
        {
            return None;
        }
        let history = self.history.as_deref().expect("archived log has a reader");
        match read(history, index, self.hot_base.position.index) {
            Ok(entry) => Some(entry),
            Err(error) => {
                *self.history_error.borrow_mut() = Some(error);
                None
            }
        }
    }

    pub(super) fn byte_end(&self, index: LogIndex) -> u64 {
        debug_assert!(index >= self.anchor.position.index);
        self.anchor_at(index).map_or(0, |anchor| anchor.byte_end)
    }

    pub(super) fn window_tip(&self, after: LogIndex, through: LogIndex, bytes: u64) -> LogIndex {
        debug_assert!(after >= self.anchor.position.index);
        if through <= after {
            return through;
        }
        let base = self.hot_base.position.index;
        if after >= base {
            let end = self.byte_end(after).saturating_add(bytes);
            let start = usize::try_from(after - base).expect("hot log index fits usize");
            let limit = usize::try_from(through - base).expect("hot log index fits usize");
            let fit = self.byte_ends[start..limit].partition_point(|&offset| offset <= end);
            return after + fit.max(1) as LogIndex;
        }
        if let Some(max_entry) = self.cold_entry_bytes {
            // Plan a safe window without reading the WAL. Keep the cold
            // request entirely in the durable archived prefix.
            let count = (bytes / max_entry).clamp(1, MAX_APPEND_RANGE_ENTRIES);
            return through.min(base).min(after.saturating_add(count));
        }
        let end = self.byte_end(after).saturating_add(bytes);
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
        self.anchor_at(index).map(|anchor| anchor.position.term)
    }

    pub(super) fn anchor_at(&self, index: LogIndex) -> Option<Anchor> {
        if index == self.anchor.position.index {
            return Some(self.anchor);
        }
        if index == self.hot_base.position.index {
            return Some(self.hot_base);
        }
        let (term, byte_end) = if let Some(offset) = self.hot_offset(index) {
            (self.entries.get(offset)?.term, self.byte_ends[offset])
        } else {
            self.archived(index, |history, index, through| {
                history.metadata(index, through)
            })?
        };
        Some(Anchor {
            position: LogPosition { index, term },
            byte_end,
        })
    }

    pub(super) fn entry_at(&self, index: LogIndex) -> Option<Cow<'_, Entry>> {
        if let Some(offset) = self.hot_offset(index) {
            return self.entries.get(offset).map(Cow::Borrowed);
        }
        self.archived(index, |history, index, through| {
            history.read(index, through)
        })
        .map(|entry| Cow::Owned(entry.entry))
    }

    pub(super) fn truncate(&mut self, keep: Anchor) {
        let index = keep.position.index;
        assert!(
            index >= self.anchor.position.index,
            "cannot truncate the anchor"
        );
        if index < self.hot_base.position.index {
            self.hot_base = keep;
        }
        let keep = usize::try_from(index - self.hot_base.position.index)
            .expect("hot log index fits usize");
        self.entries.truncate(keep);
        self.byte_ends.truncate(keep);
    }

    pub(super) fn evict_applied(&mut self) {
        const KEEP_ENTRIES: LogIndex = 65_536;
        const KEEP_BYTES: u64 = 8 * 1024 * 1024;
        let base = self.hot_base.position.index;
        if self.history.is_none() || self.applied_index <= base {
            return;
        }
        let applied_bytes = self.byte_end(self.applied_index) - self.hot_base.byte_end;
        if self.applied_index - base < 2 * KEEP_ENTRIES && applied_bytes < 2 * KEEP_BYTES {
            return;
        }
        let end = self.hot_base.byte_end + applied_bytes.saturating_sub(KEEP_BYTES);
        let by_bytes = self.byte_ends.partition_point(|&position| position <= end);
        let by_count = usize::try_from((self.applied_index - base).saturating_sub(KEEP_ENTRIES))
            .expect("hot log index fits usize");
        let discard = by_bytes.max(by_count).min(self.entries.len() - 1);
        if discard > 0 {
            self.discard_hot_prefix(base + discard as LogIndex);
        }
    }

    pub(super) fn discard_hot_prefix(&mut self, through: LogIndex) {
        let discard = usize::try_from(through - self.hot_base.position.index)
            .expect("hot log index fits usize");
        self.hot_base = Anchor {
            position: self.entries[discard - 1].position(),
            byte_end: self.byte_ends[discard - 1],
        };
        self.entries.drain(..discard);
        self.byte_ends.drain(..discard);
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

pub(super) fn cold_append_matches(
    current: (Term, LogRevision),
    planned: (Term, LogRevision),
    retained_floor: LogIndex,
    after: LogIndex,
) -> bool {
    current.0 == planned.0 && current.1 == planned.1 && retained_floor <= after
}
