use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};

use skiff_core::{Entry, HardState, LogIndex, RecoveredState, Term};
use thiserror::Error;

mod file_storage;
mod fs;
mod hard_state;
mod memory;
mod wal;

pub use file_storage::FileStorage;
pub use hard_state::HardStateStore;
pub use memory::MemoryStorage;
pub use wal::{PreparedLog, SegmentedWal, wal_record_bytes};

use wal::format::{MIN_RECORD_BYTES, SEGMENT_HEADER_BYTES};

pub const DEFAULT_SEGMENT_BYTES: u64 = 1 << 30;

/// Durable state used to execute [`skiff_core::Node`] persistence effects.
///
/// Log appends are contiguous and become part of recovery only after
/// [`Storage::sync_log`]. Suffix replacement is a separate durable operation.
pub trait Storage {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Reads durable hard state and log.
    ///
    /// # Errors
    ///
    /// Returns a storage read or validation error.
    fn recovered_state(&self) -> Result<RecoveredState, Self::Error>;
    /// Durably publishes the next term and vote.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid transition or storage failure.
    fn persist_hard_state(&mut self, state: HardState) -> Result<(), Self::Error>;
    /// Appends a complete contiguous batch without making it durable.
    ///
    /// # Errors
    ///
    /// Returns an implementation-specific validation or storage error.
    fn append_log(&mut self, entries: &[Entry]) -> Result<(), Self::Error>;
    /// Appends a group encoded independently of the storage writer.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Self::append_log`].
    fn append_prepared_log(&mut self, batch: &PreparedLog) -> Result<(), Self::Error> {
        self.append_log(batch.entries())
    }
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
    /// Reads one appended entry by index.
    ///
    /// # Errors
    ///
    /// Returns an implementation-specific read error.
    fn entry(&self, index: LogIndex) -> Result<Option<Entry>, Self::Error>;
    /// Reads an appended, half-open index range.
    ///
    /// # Errors
    ///
    /// Returns an error when the range is outside the available log.
    fn entries(&self, range: Range<LogIndex>) -> Result<Vec<Entry>, Self::Error>;

    /// Looks up a log term, treating index zero as Raft's sentinel term zero.
    ///
    /// # Errors
    ///
    /// Returns an implementation-specific read error.
    fn term(&self, index: LogIndex) -> Result<Option<Term>, Self::Error> {
        if index == 0 {
            return Ok(Some(0));
        }
        Ok(self.entry(index)?.map(|entry| entry.term))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Config {
    pub segment_bytes: u64,
    pub prepare_at_percent: u8,
}

/// Encoding for newly written WAL data. Older segments remain readable.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum WalCompression {
    #[default]
    Off,
    Lz4,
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

fn suffix_start(index: LogIndex, len: usize) -> Result<usize, Error> {
    index
        .checked_sub(1)
        .and_then(|keep| usize::try_from(keep).ok())
        .filter(|&keep| keep < len)
        .ok_or(Error::InvalidSuffixReplacement(index))
}

fn read_range(entries: &[Entry], range: Range<LogIndex>) -> Result<Vec<Entry>, Error> {
    let last_index = entries.last().map_or(0, |entry| entry.index);
    let valid_end = last_index.saturating_add(1);
    if range.start == 0 || range.start > range.end || range.end > valid_end {
        return Err(Error::InvalidRange {
            start: range.start,
            end: range.end,
            last_index,
        });
    }
    let start = usize::try_from(range.start - 1).map_err(|_| Error::InvalidRange {
        start: range.start,
        end: range.end,
        last_index,
    })?;
    let end = usize::try_from(range.end - 1).map_err(|_| Error::InvalidRange {
        start: range.start,
        end: range.end,
        last_index,
    })?;
    Ok(entries[start..end].to_vec())
}
