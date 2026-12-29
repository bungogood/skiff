use std::ops::Range;

use skiff_core::{Entry, HardState, LogIndex, RecoveredState, Term};

use crate::{Error, Storage, hard_state::validate_transition};

#[derive(Clone, Debug, Default)]
pub struct MemoryStorage {
    entries: Vec<Entry>,
    durable: usize,
    hard_state: HardState,
}

impl MemoryStorage {
    /// Constructs storage from an already durable snapshot of its state.
    ///
    /// # Errors
    ///
    /// Returns an error when entries are not contiguous or hard state is invalid.
    pub fn from_recovered(recovered: RecoveredState) -> Result<Self, Error> {
        validate_entries(&recovered.log, 1)?;
        validate_transition(HardState::default(), recovered.hard_state)?;
        Ok(Self {
            durable: recovered.log.len(),
            entries: recovered.log,
            hard_state: recovered.hard_state,
        })
    }

    #[must_use]
    pub fn restart(mut self) -> Self {
        self.entries.truncate(self.durable);
        self
    }
    /// Inspect the durable state of the in-memory test store.
    ///
    /// # Errors
    ///
    /// This operation does not perform I/O.
    pub fn recovered_state(&self) -> Result<RecoveredState, Error> {
        Ok(RecoveredState {
            hard_state: self.hard_state,
            log: self.entries[..self.durable].to_vec(),
        })
    }

    /// Inspect one entry in the in-memory store.
    #[must_use]
    pub fn entry(&self, index: LogIndex) -> Option<&Entry> {
        entry_offset(index).and_then(|offset| self.entries.get(offset))
    }

    #[must_use]
    pub fn term(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            Some(0)
        } else {
            self.entry(index).map(|entry| entry.term)
        }
    }

    /// Borrow a half-open range of entries.
    ///
    /// # Errors
    ///
    /// Returns an error if the range is outside the log.
    pub fn entries(&self, range: Range<LogIndex>) -> Result<&[Entry], Error> {
        entry_offset(range.start)
            .zip(entry_offset(range.end))
            .and_then(|(start, end)| self.entries.get(start..end))
            .ok_or_else(|| Error::InvalidRange {
                start: range.start,
                end: range.end,
                last_index: self.entries.last().map_or(0, |entry| entry.index),
            })
    }
}

impl Storage for MemoryStorage {
    type Error = Error;

    fn persist_hard_state(&mut self, state: HardState) -> Result<(), Self::Error> {
        validate_transition(self.hard_state, state)?;
        self.hard_state = state;
        Ok(())
    }

    fn append_log(&mut self, entries: &[Entry]) -> Result<(), Self::Error> {
        let expected = self.entries.last().map_or(1, |entry| entry.index + 1);
        validate_entries(entries, expected)?;
        self.entries.extend_from_slice(entries);
        Ok(())
    }

    fn sync_log(&mut self) -> Result<LogIndex, Self::Error> {
        self.durable = self.entries.len();
        Ok(self.entries.last().map_or(0, |entry| entry.index))
    }

    fn replace_log_suffix(&mut self, entry: &Entry) -> Result<(), Self::Error> {
        let keep = entry_offset(entry.index)
            .filter(|&keep| keep < self.durable && self.durable == self.entries.len())
            .ok_or(Error::InvalidSuffixReplacement(entry.index))?;
        self.entries.truncate(keep);
        self.entries.push(entry.clone());
        self.durable = self.entries.len();
        Ok(())
    }
}

fn entry_offset(index: LogIndex) -> Option<usize> {
    usize::try_from(index.checked_sub(1)?).ok()
}

fn validate_entries(entries: &[Entry], first: LogIndex) -> Result<(), Error> {
    for (expected, entry) in (first..).zip(entries) {
        if entry.index != expected {
            return Err(Error::NonContiguous {
                expected,
                actual: entry.index,
            });
        }
    }
    Ok(())
}
