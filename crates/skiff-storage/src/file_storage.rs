use std::fs::{self, OpenOptions};
use std::io::Write;
use std::ops::Range;
use std::path::Path;

use skiff_core::{Entry, HardState, LogIndex, RecoveredState};

use crate::fs::sync_directory;
use crate::{Config, Error, HardStateStore, PreparedLog, SegmentedWal, Storage, read_range};

const MANIFEST_FILE_NAME: &str = "storage.manifest";
const MANIFEST_PREP_FILE_NAME: &str = "storage.manifest.prep";
const MANIFEST: &[u8] = b"SKIFFSTORAGE\x02";

/// File-backed node storage composed from the segmented WAL and hard-state file.
pub struct FileStorage {
    wal: SegmentedWal,
    hard_state: HardStateStore,
    entries: Vec<Entry>,
    durable_len: usize,
}

impl FileStorage {
    /// Opens both durable stores and captures one coherent recovery snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error for locking, I/O, configuration, or recovered WAL
    /// corruption failures. An initialized directory missing its hard state
    /// or committed WAL segments is rejected rather than treated as a new node.
    pub fn open(directory: impl AsRef<Path>, config: Config) -> Result<Self, Error> {
        let directory = directory.as_ref().to_path_buf();
        let initialized = read_manifest(&directory)?;
        if initialized && !crate::wal::has_committed_segments(&directory)? {
            return Err(Error::MissingWalSegments { directory });
        }

        let hard_state = if initialized {
            HardStateStore::open_existing(&directory)?
        } else {
            HardStateStore::open(&directory)?
        };
        let (wal, entries) = SegmentedWal::open(&directory, config)?;
        if !initialized {
            publish_manifest(&directory)?;
        }
        let durable_len = entries.len();
        Ok(Self {
            wal,
            hard_state,
            entries,
            durable_len,
        })
    }
}

fn read_manifest(directory: &Path) -> Result<bool, Error> {
    let path = directory.join(MANIFEST_FILE_NAME);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    if bytes != MANIFEST {
        return Err(Error::corruption(
            &path,
            0,
            "expected a version 2 storage manifest",
        ));
    }
    Ok(true)
}

fn publish_manifest(directory: &Path) -> Result<(), Error> {
    let prep_path = directory.join(MANIFEST_PREP_FILE_NAME);
    let manifest_path = directory.join(MANIFEST_FILE_NAME);
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&prep_path)?;
    file.write_all(MANIFEST)?;
    file.sync_all()?;
    fs::rename(prep_path, manifest_path)?;
    sync_directory(directory)?;
    Ok(())
}

impl Storage for FileStorage {
    type Error = Error;

    fn recovered_state(&self) -> RecoveredState {
        RecoveredState {
            hard_state: self.hard_state.state(),
            log: self.entries[..self.durable_len].to_vec(),
        }
    }

    fn persist_hard_state(&mut self, state: HardState) -> Result<(), Self::Error> {
        self.hard_state.persist(state)
    }

    fn append_log(&mut self, entries: &[Entry]) -> Result<(), Self::Error> {
        self.wal.append_batch(entries)?;
        self.entries.extend_from_slice(entries);
        Ok(())
    }

    fn append_prepared_log(&mut self, batch: &PreparedLog) -> Result<(), Self::Error> {
        self.wal.append_prepared(batch)?;
        self.entries.extend_from_slice(batch.entries());
        Ok(())
    }

    fn sync_log(&mut self) -> Result<LogIndex, Self::Error> {
        let durable_index = self.wal.sync()?;
        self.durable_len = usize::try_from(durable_index).map_err(|_| Error::InvalidRange {
            start: durable_index,
            end: durable_index,
            last_index: durable_index,
        })?;
        Ok(durable_index)
    }

    fn last_checkpoint_sync_ns(&self) -> Option<u64> {
        self.wal.last_checkpoint_sync_ns()
    }

    fn replace_log_suffix(&mut self, entry: &Entry) -> Result<(), Self::Error> {
        let keep = crate::suffix_start(entry.index, self.durable_len)?;
        self.wal.replace_suffix(&self.entries[..keep], entry)?;
        self.entries.truncate(keep);
        self.entries.push(entry.clone());
        self.durable_len = self.entries.len();
        Ok(())
    }

    fn entry(&self, index: LogIndex) -> Result<Option<Entry>, Self::Error> {
        let Some(offset) = index
            .checked_sub(1)
            .and_then(|value| usize::try_from(value).ok())
        else {
            return Ok(None);
        };
        Ok(self.entries.get(offset).cloned())
    }

    fn entries(&self, range: Range<LogIndex>) -> Result<Vec<Entry>, Self::Error> {
        read_range(&self.entries, range)
    }
}
