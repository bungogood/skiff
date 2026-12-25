use std::fs::{self, OpenOptions};
use std::io::Write;
use std::ops::Range;
use std::path::Path;

use skiff_core::{Entry, HardState, LogIndex, Node, NodeId, RecoveredState, RecoveryScan};

use crate::fs::sync_directory;
use crate::wal::ScannedLog;
use crate::{Config, Error, HardStateStore, SegmentedWal, Storage};

const MANIFEST_FILE_NAME: &str = "storage.manifest";
const MANIFEST_PREP_FILE_NAME: &str = "storage.manifest.prep";
const MANIFEST: &[u8] = b"SKIFFSTORAGE\x02";

/// File-backed node storage composed from the segmented WAL and hard-state file.
pub struct FileStorage {
    wal: SegmentedWal,
    hard_state: HardStateStore,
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
        Ok(Self::open_storage(directory.as_ref(), config, false, |_, _| Ok(()))?.0)
    }

    /// Opens storage and validates Raft's durable prefix in one scan.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid voter set, hard state, or durable log.
    pub fn open_node(
        directory: impl AsRef<Path>,
        config: Config,
        id: NodeId,
        peers: impl IntoIterator<Item = NodeId>,
    ) -> Result<(Self, Node), Error> {
        let directory = directory.as_ref();
        Self::open_storage(directory, config, true, |wal, scanned| {
            let (scan, tail) = scanned
                .ok_or_else(|| Error::corruption(directory, 0, "missing Raft recovery scan"))?;
            Ok(Node::recover_from_scan(
                id,
                peers,
                scan,
                wal.durable_index(),
                tail,
                Box::new(wal.reader()),
            )?)
        })
    }

    fn open_storage<T>(
        directory: &Path,
        config: Config,
        recover_node: bool,
        validate: impl FnOnce(&SegmentedWal, Option<ScannedLog>) -> Result<T, Error>,
    ) -> Result<(Self, T), Error> {
        let initialized = read_manifest(directory)?;
        if initialized && !crate::wal::has_committed_segments(directory)? {
            return Err(Error::MissingWalSegments {
                directory: directory.to_path_buf(),
            });
        }

        let hard_state = if initialized {
            HardStateStore::open_existing(directory)?
        } else {
            HardStateStore::open(directory)?
        };
        let scan = recover_node.then(|| RecoveryScan::new(hard_state.state()));
        let (wal, validated) = SegmentedWal::open_scanned(directory, config, scan, validate)?;
        if !initialized {
            publish_manifest(directory)?;
        }
        Ok((Self { wal, hard_state }, validated))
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

    fn recovered_state(&self) -> Result<RecoveredState, Self::Error> {
        Ok(RecoveredState {
            hard_state: self.hard_state.state(),
            log: self
                .wal
                .entries(1..self.wal.durable_index().saturating_add(1))?,
        })
    }

    fn persist_hard_state(&mut self, state: HardState) -> Result<(), Self::Error> {
        self.hard_state.persist(state)
    }

    fn append_log(&mut self, entries: &[Entry]) -> Result<(), Self::Error> {
        self.wal.append_batch(entries)
    }

    fn sync_log(&mut self) -> Result<LogIndex, Self::Error> {
        self.wal.sync()
    }

    fn last_checkpoint_sync_ns(&self) -> Option<u64> {
        self.wal.last_checkpoint_sync_ns()
    }

    fn replace_log_suffix(&mut self, entry: &Entry) -> Result<(), Self::Error> {
        self.wal.replace_suffix(entry)
    }

    fn entry(&self, index: LogIndex) -> Result<Option<Entry>, Self::Error> {
        if index == 0 || index > self.wal.last_index() {
            return Ok(None);
        }
        Ok(self.wal.entries(index..index.saturating_add(1))?.pop())
    }

    fn entries(&self, range: Range<LogIndex>) -> Result<Vec<Entry>, Self::Error> {
        self.wal.entries(range)
    }
}
