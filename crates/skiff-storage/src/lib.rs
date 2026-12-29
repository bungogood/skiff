use std::io;
use std::path::{Path, PathBuf};

use skiff_core::{Entry, HardState, LogIndex, LogPosition};
use thiserror::Error;

mod file_storage;
mod fs;
mod hard_state;
mod memory;
mod snapshot;
mod wal;

pub use file_storage::{FileStorage, VoterStorage};
pub use hard_state::HardStateStore;
pub use memory::MemoryStorage;
pub use snapshot::{PreparedSnapshot, SnapshotImage, SnapshotStager};
pub use wal::{SegmentedWal, SnapshotLog, wal_record_bytes};

use wal::format::{MIN_RECORD_BYTES, SEGMENT_HEADER_BYTES};

pub const DEFAULT_SEGMENT_BYTES: u64 = 1 << 30;

/// Durable state used to execute [`skiff_core::Node`] persistence effects.
///
/// Log appends are contiguous. [`Storage::sync_log`] confirms the durable
/// frontier; segment rotation can publish an earlier prefix during append.
/// Suffix replacement is a separate durable operation. Recovery and history
/// reads are separate from this write interface.
pub trait Storage {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Durably publishes the next term and vote.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid transition or storage failure.
    fn persist_hard_state(&mut self, state: HardState) -> Result<(), Self::Error>;
    /// Appends a complete contiguous batch without confirming durability.
    ///
    /// # Errors
    ///
    /// Returns an implementation-specific validation or storage error.
    fn append_log(&mut self, entries: &[Entry]) -> Result<(), Self::Error>;
    /// Makes all appended entries durable and returns the durable index.
    ///
    /// # Errors
    ///
    /// Returns an implementation-specific storage error.
    fn sync_log(&mut self) -> Result<LogIndex, Self::Error>;
    /// Returns the sync duration of the latest successful WAL checkpoint, if available.
    fn last_checkpoint_sync_ns(&self) -> Option<u64> {
        None
    }

    /// Discards the suffix starting at `entry.index` and durably appends `entry`.
    /// The caller must ensure the suffix contains no committed entries and
    /// finish all prior writes first. An interrupted replacement can recover
    /// the old log, the retained prefix alone, or the prefix with the new entry.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid cut, outstanding writes, or I/O failure.
    /// After an I/O failure, reopen storage before continuing.
    fn replace_log_suffix(&mut self, entry: &Entry) -> Result<(), Self::Error>;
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
    #[error("cannot replace the log suffix at index {0}")]
    InvalidSuffixReplacement(LogIndex),
    #[error("snapshot position {0:?} does not advance the selected durable log boundary")]
    InvalidSnapshotPosition(LogPosition),
    #[error("operation requires the full log, which is compacted through {0:?}")]
    CompactedLog(LogPosition),
    #[error("log range {start}..{end} is outside the available log ending at {last_index}")]
    InvalidRange {
        start: LogIndex,
        end: LogIndex,
        last_index: LogIndex,
    },
    #[error("WAL record for index {index} does not fit in an empty segment")]
    RecordTooLarge { index: LogIndex },
    #[error("WAL segment preparation thread panicked")]
    PreparationPanicked,
    #[error("initialized storage in {directory} has no WAL segment files")]
    MissingWalSegments { directory: PathBuf },
    #[error("storage lock is already held by another writer")]
    Locked,
    #[error("storage writer is poisoned after a partial failure; restart and recover")]
    Poisoned,
    #[error("invalid Raft hard state: {0}")]
    InvalidHardState(&'static str),
    #[error(transparent)]
    Recovery(#[from] skiff_core::RecoveryError),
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
