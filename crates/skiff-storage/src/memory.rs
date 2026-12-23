use std::ops::Range;

use skiff_core::{Entry, HardState, LogIndex, RecoveredState};

use crate::{Error, Storage, hard_state::validate_transition, read_range};

#[derive(Clone, Debug, Default)]
pub struct MemoryStorage {
    durable_entries: Vec<Entry>,
    unstable_entries: Vec<Entry>,
    hard_state: HardState,
}

impl MemoryStorage {
    /// Constructs storage from an already durable snapshot of its state.
    ///
    /// # Errors
    ///
    /// Returns an error when entries are not contiguous or hard state is invalid.
    pub fn from_recovered(recovered: RecoveredState) -> Result<Self, Error> {
        validate_entries(&recovered.log)?;
        validate_transition(HardState::default(), recovered.hard_state)?;
        Ok(Self {
            durable_entries: recovered.log,
            unstable_entries: Vec::new(),
            hard_state: recovered.hard_state,
        })
    }

    #[must_use]
    pub fn restart(mut self) -> Self {
        self.unstable_entries.clear();
        self
    }
}

impl Storage for MemoryStorage {
    type Error = Error;

    fn recovered_state(&self) -> Result<RecoveredState, Self::Error> {
        Ok(RecoveredState {
            hard_state: self.hard_state,
            log: self.durable_entries.clone(),
        })
    }

    fn persist_hard_state(&mut self, state: HardState) -> Result<(), Self::Error> {
        validate_transition(self.hard_state, state)?;
        self.hard_state = state;
        Ok(())
    }

    fn append_log(&mut self, entries: &[Entry]) -> Result<(), Self::Error> {
        let mut expected = self
            .unstable_entries
            .last()
            .or_else(|| self.durable_entries.last())
            .map_or(1, |entry| entry.index + 1);
        for entry in entries {
            if entry.index != expected {
                return Err(Error::NonContiguous {
                    expected,
                    actual: entry.index,
                });
            }
            expected += 1;
        }
        self.unstable_entries.extend_from_slice(entries);
        Ok(())
    }

    fn sync_log(&mut self) -> Result<LogIndex, Self::Error> {
        self.durable_entries.append(&mut self.unstable_entries);
        Ok(self.durable_entries.last().map_or(0, |entry| entry.index))
    }

    fn replace_log_suffix(&mut self, entry: &Entry) -> Result<(), Self::Error> {
        let keep = super::suffix_start(entry.index, self.durable_entries.len())?;
        if !self.unstable_entries.is_empty() {
            return Err(Error::InvalidSuffixReplacement(entry.index));
        }
        self.durable_entries.truncate(keep);
        self.durable_entries.push(entry.clone());
        Ok(())
    }

    fn entry(&self, index: LogIndex) -> Result<Option<Entry>, Self::Error> {
        let Some(offset) = index
            .checked_sub(1)
            .and_then(|value| usize::try_from(value).ok())
        else {
            return Ok(None);
        };
        Ok(self
            .durable_entries
            .iter()
            .chain(&self.unstable_entries)
            .nth(offset)
            .cloned())
    }

    fn entries(&self, range: Range<LogIndex>) -> Result<Vec<Entry>, Self::Error> {
        let entries = self
            .durable_entries
            .iter()
            .chain(&self.unstable_entries)
            .cloned()
            .collect::<Vec<_>>();
        read_range(&entries, range)
    }
}

fn validate_entries(entries: &[Entry]) -> Result<(), Error> {
    let mut expected = 1;
    for entry in entries {
        if entry.index != expected {
            return Err(Error::NonContiguous {
                expected,
                actual: entry.index,
            });
        }
        expected += 1;
    }
    Ok(())
}
