use std::io;
use std::path::{Path, PathBuf};

use skiff_core::{Entry, LogIndex};
use thiserror::Error;

mod fs;
mod hard_state;
mod memory;
mod wal;

pub use hard_state::HardStateStore;
pub use memory::MemoryStorage;
pub use skiff_core::HardState;
pub use wal::SegmentedWal;

use wal::format::{MIN_RECORD_BYTES, SEGMENT_HEADER_BYTES};

pub const DEFAULT_SEGMENT_BYTES: u64 = 1 << 30;

pub trait LogStore {
    type Error: std::error::Error + Send + Sync + 'static;

    fn last_index(&self) -> LogIndex;
    fn durable_index(&self) -> LogIndex;
    /// Appends a complete contiguous batch without making it durable.
    ///
    /// # Errors
    ///
    /// Returns an implementation-specific validation or storage error.
    fn append_batch(&mut self, entries: &[Entry]) -> Result<(), Self::Error>;
    /// Makes all appended entries durable and returns the durable index.
    ///
    /// # Errors
    ///
    /// Returns an implementation-specific storage error.
    fn sync(&mut self) -> Result<LogIndex, Self::Error>;
}

pub trait HardStateStorage {
    type Error: std::error::Error + Send + Sync + 'static;

    fn state(&self) -> HardState;
    fn generation(&self) -> u64;
    /// Durably publishes the next term and vote.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid transition or storage failure.
    fn persist(&mut self, next: HardState) -> Result<(), Self::Error>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Config {
    pub segment_bytes: u64,
    pub prepare_at_percent: u8,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            segment_bytes: DEFAULT_SEGMENT_BYTES,
            prepare_at_percent: 75,
        }
    }
}

impl Config {
    fn validate(self) -> Result<Self, Error> {
        if self.segment_bytes < SEGMENT_HEADER_BYTES + MIN_RECORD_BYTES as u64 {
            return Err(Error::InvalidConfig("segment is too small"));
        }
        if !(1..100).contains(&self.prepare_at_percent) {
            return Err(Error::InvalidConfig(
                "prepare threshold must be between 1 and 99 percent",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("WAL configuration error: {0}")]
    InvalidConfig(&'static str),
    #[error("WAL I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("WAL corruption in {path} at byte {offset}: {detail}")]
    Corruption {
        path: PathBuf,
        offset: u64,
        detail: &'static str,
    },
    #[error("WAL entry index {actual} is not the expected contiguous index {expected}")]
    NonContiguous {
        expected: LogIndex,
        actual: LogIndex,
    },
    #[error("WAL record for index {index} does not fit in an empty segment")]
    RecordTooLarge { index: LogIndex },
    #[error("WAL segment preparation thread panicked")]
    PreparationPanicked,
    #[error("storage lock is already held by another writer")]
    Locked,
    #[error("storage writer is poisoned after a partial failure; restart and recover")]
    Poisoned,
    #[error("invalid Raft hard state: {0}")]
    InvalidHardState(&'static str),
    #[error("Raft hard-state generation is exhausted")]
    HardStateGenerationExhausted,
}

impl Error {
    pub(crate) fn corruption(path: &Path, offset: u64, detail: &'static str) -> Self {
        Self::Corruption {
            path: path.to_path_buf(),
            offset,
            detail,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Stats {
    pub appended_entries: u64,
    pub appended_bytes: u64,
    pub syncs: u64,
    pub fdatasyncs: u64,
    pub fdatasync_total_ns: u64,
    pub fdatasync_max_ns: u64,
    pub rotations: u64,
    pub rotation_total_ns: u64,
    pub rotation_max_ns: u64,
}

impl HardStateStorage for HardStateStore {
    type Error = Error;

    fn state(&self) -> HardState {
        HardStateStore::state(self)
    }

    fn generation(&self) -> u64 {
        HardStateStore::generation(self)
    }

    fn persist(&mut self, next: HardState) -> Result<(), Self::Error> {
        HardStateStore::persist(self, next)
    }
}
