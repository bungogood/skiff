use skiff_core::{Entry, HardState, LogIndex};

use crate::{Error, HardStateStorage, LogStore, hard_state::validate_transition};

#[derive(Clone, Debug, Default)]
pub struct MemoryStorage {
    durable_entries: Vec<Entry>,
    unstable_entries: Vec<Entry>,
    hard_state: HardState,
    generation: u64,
}

impl MemoryStorage {
    /// Constructs storage from an already durable snapshot of its state.
    ///
    /// # Errors
    ///
    /// Returns an error when entries are not contiguous or hard state is invalid.
    pub fn from_durable(
        entries: Vec<Entry>,
        hard_state: HardState,
        generation: u64,
    ) -> Result<Self, Error> {
        validate_entries(&entries)?;
        validate_transition(HardState::default(), hard_state)?;
        Ok(Self {
            durable_entries: entries,
            unstable_entries: Vec::new(),
            hard_state,
            generation,
        })
    }

    pub fn entries(&self) -> impl Iterator<Item = &Entry> {
        self.durable_entries
            .iter()
            .chain(self.unstable_entries.iter())
    }

    #[must_use]
    pub fn restart(mut self) -> Self {
        self.unstable_entries.clear();
        self
    }
}

impl LogStore for MemoryStorage {
    type Error = Error;

    fn last_index(&self) -> LogIndex {
        self.unstable_entries
            .last()
            .or_else(|| self.durable_entries.last())
            .map_or(0, |entry| entry.index)
    }

    fn durable_index(&self) -> LogIndex {
        self.durable_entries.last().map_or(0, |entry| entry.index)
    }

    fn append_batch(&mut self, entries: &[Entry]) -> Result<(), Self::Error> {
        let mut expected = self.last_index() + 1;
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

    fn sync(&mut self) -> Result<LogIndex, Self::Error> {
        self.durable_entries.append(&mut self.unstable_entries);
        Ok(self.durable_index())
    }
}

impl HardStateStorage for MemoryStorage {
    type Error = Error;

    fn state(&self) -> HardState {
        self.hard_state
    }

    fn generation(&self) -> u64 {
        self.generation
    }

    fn persist(&mut self, next: HardState) -> Result<(), Self::Error> {
        validate_transition(self.hard_state, next)?;
        if self.hard_state != next {
            self.generation = self
                .generation
                .checked_add(1)
                .ok_or(Error::HardStateGenerationExhausted)?;
            self.hard_state = next;
        }
        Ok(())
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
