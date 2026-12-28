use std::fs;
use std::ops::Range;
use std::path::Path;

use skiff_core::{Entry, HardState, LogIndex, Node, NodeId, RecoveredState, RecoveryScan};

use crate::fs::{publish_file, sync_directory};
use crate::wal::ScannedLog;
use crate::{Config, Error, HardStateStore, SegmentedWal, Storage};

const MANIFEST_FILE_NAME: &str = "storage.manifest";
const MANIFEST: &[u8] = b"SKIFFSTORAGE\x03";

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
        Self::open_raft(
            directory.as_ref(),
            config,
            id,
            peers.into_iter().collect(),
            None,
        )
    }

    /// Opens and validates a disk voter by its node ID, peer IDs and application ID.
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
        mode: VoterStorage,
    ) -> Result<(Self, Node), Error> {
        let mut peers: Vec<_> = peers.into_iter().collect();
        peers.sort_unstable();
        let mut manifest = MANIFEST.to_vec();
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
        peers: Vec<NodeId>,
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
        let lock = HardStateStore::lock(directory)?;
        let initialized = check_manifest(directory, manifest, mode)?;
        if initialized && !crate::wal::has_committed_segments(directory)? {
            return Err(Error::MissingWalSegments {
                directory: directory.to_path_buf(),
            });
        }

        let hard_state = HardStateStore::open_locked(directory, lock, !initialized)?;
        if bootstrap && hard_state.state() != HardState::default() {
            return Err(Error::corruption(
                directory,
                0,
                "bootstrap found existing Raft hard state",
            ));
        }
        let scan = recover_node.then(|| RecoveryScan::new(hard_state.state()));
        let (wal, validated) =
            SegmentedWal::open_scanned(directory, config, scan, initialized, |wal, scanned| {
                if bootstrap && wal.durable_index() != 0 {
                    return Err(Error::corruption(
                        directory,
                        0,
                        "bootstrap found existing WAL entries",
                    ));
                }
                validate(wal, scanned)
            })?;
        if !initialized {
            publish_file(directory, MANIFEST_FILE_NAME, manifest)?;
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
        (_, _) => "storage manifest format or voter identity does not match",
    };
    Err(Error::corruption(&path, 0, error))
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
