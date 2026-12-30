use std::fs;
use std::io::{self, Read};
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use skiff_core::{Entry, HardState, LogIndex, LogPosition, Node, NodeId};

use crate::fs::{publish_file, sync_directory};
use crate::wal::ScannedLog;
use crate::{
    Config, Error, HardStateStore, PreparedSnapshot, SegmentedWal, SnapshotLog, SnapshotStager,
    Storage,
};

pub(crate) const MANIFEST_FILE_NAME: &str = "storage.manifest";
const MANIFEST: &[u8] = b"SKIFFSTORAGE\x07";

/// How to open a voter directory bound to a configured Raft identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VoterStorage {
    /// Initialize a new voter, or finish an interrupted empty initialization.
    Bootstrap,
    /// Open existing bound storage. Never initializes missing state.
    Reopen,
}

/// File-backed node storage composed from the segmented WAL and hard-state file.
pub struct FileStorage {
    wal: SegmentedWal,
    hard_state: HardStateStore,
}

impl FileStorage {
    #[must_use]
    pub fn hard_state(&self) -> HardState {
        self.hard_state.state()
    }

    #[must_use]
    pub fn durable_index(&self) -> LogIndex {
        self.wal.durable_index()
    }

    /// Read an explicit half-open range of retained entries.
    ///
    /// # Errors
    ///
    /// Returns an error if the range is not retained or cannot be read.
    pub fn entries(&self, range: Range<LogIndex>) -> Result<Vec<Entry>, Error> {
        self.wal.entries(range)
    }

    /// Create a range reader that can run on another thread while the WAL
    /// writer appends. Ranges must still be retained when the read begins.
    /// Returns the first entry's cumulative replication byte end (zero for
    /// an empty range), followed by the entries.
    pub fn retained_reader(
        &self,
    ) -> impl FnMut(Range<LogIndex>) -> Result<(u64, Vec<Entry>), Error> + Send + use<> {
        let reader = self.wal.reader();
        let lock = Arc::clone(self.hard_state.lock_handle());
        move |range| {
            let _voter_lock = &lock;
            reader.entries(range)
        }
    }

    /// Hold the voter lock while a background worker stages snapshot images.
    ///
    /// # Errors
    ///
    /// Returns an error if the storage directory cannot be resolved.
    pub fn snapshot_stager(&self) -> io::Result<SnapshotStager> {
        Ok(SnapshotStager::new(
            self.wal.directory().canonicalize()?,
            Arc::clone(self.hard_state.lock_handle()),
        ))
    }

    /// Select a staged image of a committed prefix and its WAL range.
    ///
    /// Keeping any entries requires a matching durable anchor.
    /// The caller must ensure that no committed entry is discarded.
    ///
    /// # Errors
    ///
    /// Returns an error for a foreign image, an invalid snapshot position, or a
    /// publication or reclamation failure. Reopen after a publication I/O failure.
    pub fn select_snapshot(
        &mut self,
        prepared: PreparedSnapshot,
        log: SnapshotLog,
    ) -> Result<LogPosition, Error> {
        if !prepared.belongs_to(self.hard_state.lock_handle()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot was staged by a different storage writer",
            )
            .into());
        }
        self.wal.select_snapshot(prepared, log)
    }

    /// Decode the selected image. The decoded value is returned only after
    /// the entire image and its envelope have been verified.
    ///
    /// # Errors
    ///
    /// Returns an error if the selected file is missing, unreadable or malformed,
    /// or if the decoder fails or does not consume the whole payload.
    pub fn restore_snapshot<T>(
        &self,
        restore: impl FnOnce(&mut dyn Read) -> io::Result<T>,
    ) -> io::Result<Option<(LogPosition, T)>> {
        self.wal
            .snapshot_position()?
            .map(|position| {
                crate::snapshot::restore(self.wal.directory(), position, restore)
                    .map(|decoded| (position, decoded))
            })
            .transpose()
    }

    /// Opens both durable stores and captures one coherent recovery snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error for locking, I/O, configuration, or recovered WAL
    /// corruption failures. An initialized directory missing its hard state
    /// or committed WAL segments is rejected rather than treated as a new node.
    pub fn open(directory: impl AsRef<Path>, config: Config) -> Result<Self, Error> {
        Ok(Self::open_storage(directory.as_ref(), config, None, false, |_, _| Ok(()))?.0)
    }

    /// Opens unbound storage and validates Raft's durable prefix in one scan.
    /// Use [`Self::open_voter`] when the directory must be bound to an identity.
    /// Restore the selected image with [`Self::restore_snapshot`] before
    /// processing events on the recovered node.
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
        Self::open_raft(directory.as_ref(), config, id, peers, None)
    }

    /// Opens and validates a disk voter by its identity and cluster frame budget.
    /// Restore the selected image with [`Self::restore_snapshot`] before
    /// processing events on the recovered node.
    ///
    /// # Errors
    ///
    /// Returns an error for an incompatible manifest or invalid recovered state.
    pub fn open_voter(
        directory: impl AsRef<Path>,
        config: Config,
        id: NodeId,
        peers: impl IntoIterator<Item = NodeId>,
        application_id: &str,
        frame_budget: u16,
        mode: VoterStorage,
    ) -> Result<(Self, Node), Error> {
        let mut peers: Vec<_> = peers.into_iter().collect();
        peers.sort_unstable();
        let mut manifest = MANIFEST.to_vec();
        manifest.extend_from_slice(&frame_budget.to_be_bytes());
        manifest.extend_from_slice(&id.to_be_bytes());
        manifest.extend_from_slice(&(peers.len() as u64).to_be_bytes());
        for peer in &peers {
            manifest.extend_from_slice(&peer.to_be_bytes());
        }
        manifest.extend_from_slice(application_id.as_bytes());
        Self::open_raft(
            directory.as_ref(),
            config,
            id,
            peers,
            Some((mode, &manifest)),
        )
    }

    fn open_raft(
        directory: &Path,
        config: Config,
        id: NodeId,
        peers: impl IntoIterator<Item = NodeId>,
        binding: Option<(VoterStorage, &[u8])>,
    ) -> Result<(Self, Node), Error> {
        Self::open_storage(directory, config, binding, true, |wal, scanned| {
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
        binding: Option<(VoterStorage, &[u8])>,
        recover_node: bool,
        validate: impl FnOnce(&SegmentedWal, Option<ScannedLog>) -> Result<T, Error>,
    ) -> Result<(Self, T), Error> {
        let (mode, manifest) =
            binding.map_or((None, MANIFEST), |(mode, bytes)| (Some(mode), bytes));
        let bootstrap = mode == Some(VoterStorage::Bootstrap);
        if mode != Some(VoterStorage::Reopen) {
            fs::create_dir_all(directory)?;
        }
        if bootstrap {
            for parent in directory.ancestors().skip(1) {
                sync_directory(if parent.as_os_str().is_empty() {
                    Path::new(".")
                } else {
                    parent
                })?;
            }
        }
        let lock = crate::fs::lock_directory(directory)?;
        let initialized = check_manifest(directory, manifest, mode)?;
        let hard_state = HardStateStore::open_locked(directory, Arc::clone(&lock), !initialized)?;
        if bootstrap && hard_state.state() != HardState::default() {
            return Err(Error::corruption(
                directory,
                0,
                "bootstrap found existing Raft hard state",
            ));
        }
        let scan_state = recover_node.then(|| hard_state.state());
        let (wal, validated) = SegmentedWal::open_scanned(
            directory,
            config,
            lock,
            scan_state,
            initialized,
            |wal, scanned| {
                if bootstrap && wal.snapshot_position()?.is_some() {
                    return Err(Error::corruption(
                        directory,
                        0,
                        "bootstrap found an existing snapshot",
                    ));
                }
                if bootstrap && wal.durable_index() != 0 {
                    return Err(Error::corruption(
                        directory,
                        0,
                        "bootstrap found existing WAL entries",
                    ));
                }
                validate(wal, scanned)
            },
        )?;
        if !initialized {
            publish_file(
                directory,
                MANIFEST_FILE_NAME,
                "storage.manifest.prep",
                manifest,
            )?;
        }
        Ok((Self { wal, hard_state }, validated))
    }
}

fn check_manifest(
    directory: &Path,
    expected: &[u8],
    mode: Option<VoterStorage>,
) -> Result<bool, Error> {
    let path = directory.join(MANIFEST_FILE_NAME);
    let existing = match fs::read(&path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    let error = match (mode, existing.as_deref()) {
        (Some(VoterStorage::Reopen), None) => "voter storage is not initialized",
        (_, None) => return Ok(false),
        (Some(VoterStorage::Bootstrap), _) => "voter storage is already initialized",
        (_, Some(actual)) if actual == expected => return Ok(true),
        (_, _) => "storage manifest format, voter identity, or cluster frame budget does not match",
    };
    Err(Error::corruption(&path, 0, error))
}

impl Storage for FileStorage {
    type Error = Error;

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
}
