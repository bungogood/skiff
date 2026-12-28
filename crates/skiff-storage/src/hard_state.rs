use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

#[cfg(unix)]
use std::os::unix::fs::FileExt;

use crc32c::crc32c;
use skiff_core::HardState;

use crate::Error;
use crate::fs::{acquire_lock, sync_directory};

const FILE_NAME: &str = "hard-state";
const PREP_FILE_NAME: &str = "hard-state.prep";
const LOCK_FILE_NAME: &str = "hard-state.lock";
const MAGIC: &[u8; 8] = b"SKIFFHST";
const VERSION: u32 = 1;
const SLOT_BYTES: usize = 4096;
const SLOT_BYTES_U32: u32 = 4096;
const FILE_BYTES: u64 = (SLOT_BYTES * 2) as u64;
const CHECKSUM_OFFSET: usize = 40;

#[derive(Clone, Copy)]
struct Generation {
    number: u64,
    slot: usize,
    state: HardState,
}

pub struct HardStateStore {
    _lock_file: File,
    file: File,
    path: PathBuf,
    generation: Generation,
    poisoned: bool,
}

impl HardStateStore {
    /// Opens the durable Raft hard-state file, creating an initial empty state
    /// through a synchronized temporary file when necessary.
    ///
    /// # Errors
    ///
    /// Returns an error when another hard-state writer owns the directory,
    /// storage operations fail, or neither generation has a valid checksum.
    pub fn open(directory: impl AsRef<Path>) -> Result<Self, Error> {
        let directory = directory.as_ref();
        fs::create_dir_all(directory)?;
        Self::open_locked(directory, Self::lock(directory)?, true)
    }

    pub(crate) fn lock(directory: &Path) -> Result<File, Error> {
        acquire_lock(directory, LOCK_FILE_NAME)
    }

    pub(crate) fn open_locked(
        directory: &Path,
        lock_file: File,
        create: bool,
    ) -> Result<Self, Error> {
        sync_directory(directory)?;
        let path = directory.join(FILE_NAME);
        let open = || OpenOptions::new().read(true).write(true).open(&path);
        let (mut file, existing) = match open() {
            Ok(file) => (file, true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if !create {
                    return Err(Error::corruption(
                        &path,
                        0,
                        "initialized storage is missing hard state",
                    ));
                }
                initialize(directory, &path)?;
                (open()?, false)
            }
            Err(error) => return Err(error.into()),
        };
        if file.metadata()?.len() != FILE_BYTES {
            return Err(Error::corruption(
                &path,
                0,
                "hard-state file has an invalid length",
            ));
        }
        let mut bytes = [0_u8; SLOT_BYTES * 2];
        file.read_exact(&mut bytes)?;
        let generation = decode_file(&path, &bytes)?;
        if existing {
            // A process restart can read a complete slot from the page cache
            // before the previous process finished syncing that vote.
            file.sync_data()?;
        }
        Ok(Self {
            _lock_file: lock_file,
            file,
            path,
            generation,
            poisoned: false,
        })
    }

    #[must_use]
    pub fn state(&self) -> HardState {
        self.generation.state
    }

    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation.number
    }

    /// Durably publishes a term and vote before callers expose that state to
    /// the Raft protocol.
    ///
    /// # Errors
    ///
    /// Returns an error for term regression, changing or clearing a vote in the
    /// same term, invalid node IDs, or storage failure. A storage failure poisons
    /// this instance; reopen it to recover the newest valid generation.
    pub fn persist(&mut self, next: HardState) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        validate_transition(self.generation.state, next)?;
        if next == self.generation.state {
            return Ok(());
        }
        let number = self
            .generation
            .number
            .checked_add(1)
            .ok_or(Error::HardStateGenerationExhausted)?;
        let first_slot = 1 - self.generation.slot;
        let second_slot = self.generation.slot;
        let bytes = encode_slot(number, next);
        let result = write_slot(&self.file, first_slot, &bytes)
            .and_then(|()| self.file.sync_data())
            .and_then(|()| write_slot(&self.file, second_slot, &bytes))
            .and_then(|()| self.file.sync_data());
        if let Err(error) = result {
            self.poisoned = true;
            return Err(Error::Io(error));
        }
        self.generation = Generation {
            number,
            slot: second_slot,
            state: next,
        };
        Ok(())
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn initialize(directory: &Path, path: &Path) -> Result<(), Error> {
    let prep = directory.join(PREP_FILE_NAME);
    match fs::remove_file(&prep) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let mut file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&prep)?;
    file.set_len(FILE_BYTES)?;
    file.seek(SeekFrom::Start(0))?;
    let initial = encode_slot(0, HardState::default());
    file.write_all(&initial)?;
    file.write_all(&initial)?;
    file.sync_data()?;
    fs::rename(&prep, path)?;
    sync_directory(directory)?;
    Ok(())
}

pub(crate) fn validate_transition(previous: HardState, next: HardState) -> Result<(), Error> {
    match transition_violation(previous, next) {
        None => Ok(()),
        Some(violation) => Err(Error::InvalidHardState(match violation {
            TransitionViolation::ZeroVoter => "voted-for node ID cannot be zero",
            TransitionViolation::VoteInTermZero => "term zero cannot contain a vote",
            TransitionViolation::TermRegressed => "term cannot move backwards",
            TransitionViolation::VoteChanged => "vote cannot change within the same term",
            TransitionViolation::VoteCleared => "vote cannot be cleared within the same term",
        })),
    }
}

enum TransitionViolation {
    ZeroVoter,
    VoteInTermZero,
    TermRegressed,
    VoteChanged,
    VoteCleared,
}

fn transition_violation(previous: HardState, next: HardState) -> Option<TransitionViolation> {
    if matches!(next.voted_for, Some(0)) {
        return Some(TransitionViolation::ZeroVoter);
    }
    if next.current_term == 0 && next.voted_for.is_some() {
        return Some(TransitionViolation::VoteInTermZero);
    }
    if next.current_term < previous.current_term {
        return Some(TransitionViolation::TermRegressed);
    }
    if next.current_term == previous.current_term {
        match (previous.voted_for, next.voted_for) {
            (Some(previous), Some(next)) if previous != next => {
                return Some(TransitionViolation::VoteChanged);
            }
            (Some(_), None) => {
                return Some(TransitionViolation::VoteCleared);
            }
            _ => {}
        }
    }
    None
}

fn encode_slot(number: u64, state: HardState) -> [u8; SLOT_BYTES] {
    let mut bytes = [0_u8; SLOT_BYTES];
    bytes[0..8].copy_from_slice(MAGIC);
    bytes[8..12].copy_from_slice(&VERSION.to_be_bytes());
    bytes[12..16].copy_from_slice(&SLOT_BYTES_U32.to_be_bytes());
    bytes[16..24].copy_from_slice(&number.to_be_bytes());
    bytes[24..32].copy_from_slice(&state.current_term.to_be_bytes());
    bytes[32..36].copy_from_slice(&state.voted_for.unwrap_or(0).to_be_bytes());
    let checksum = crc32c(&bytes[..CHECKSUM_OFFSET]);
    bytes[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4].copy_from_slice(&checksum.to_be_bytes());
    bytes
}

fn decode_file(path: &Path, bytes: &[u8; SLOT_BYTES * 2]) -> Result<Generation, Error> {
    let first = decode_slot(0, &bytes[..SLOT_BYTES]);
    let second = decode_slot(1, &bytes[SLOT_BYTES..]);
    match (first, second) {
        (None, None) => Err(Error::corruption(path, 0, "no valid hard-state generation")),
        (Some(generation), None) | (None, Some(generation)) => Ok(generation),
        (Some(first), Some(second)) if first.number == second.number => {
            if first.state == second.state {
                Ok(first)
            } else {
                Err(Error::corruption(
                    path,
                    0,
                    "hard-state generations conflict",
                ))
            }
        }
        (Some(first), Some(second)) => Ok(if first.number > second.number {
            first
        } else {
            second
        }),
    }
}

fn decode_slot(slot: usize, bytes: &[u8]) -> Option<Generation> {
    if &bytes[0..8] != MAGIC
        || read_u32(&bytes[8..12]) != VERSION
        || read_u32(&bytes[12..16]) != SLOT_BYTES_U32
        || bytes[36..40] != [0; 4]
        || read_u32(&bytes[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4])
            != crc32c(&bytes[..CHECKSUM_OFFSET])
        || bytes[CHECKSUM_OFFSET + 4..].iter().any(|byte| *byte != 0)
    {
        return None;
    }
    let voted_for = match read_u32(&bytes[32..36]) {
        0 => None,
        node_id => Some(node_id),
    };
    let current_term = read_u64(&bytes[24..32]);
    if current_term == 0 && voted_for.is_some() {
        return None;
    }
    Some(Generation {
        number: read_u64(&bytes[16..24]),
        slot,
        state: HardState {
            current_term,
            voted_for,
        },
    })
}

fn write_slot(file: &File, slot: usize, bytes: &[u8; SLOT_BYTES]) -> std::io::Result<()> {
    #[cfg(unix)]
    return file.write_all_at(bytes, (slot * SLOT_BYTES) as u64);
    #[cfg(not(unix))]
    {
        let _ = (file, slot, bytes);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "hard-state pwrite requires Unix",
        ))
    }
}

fn read_u32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().expect("fixed u32 slice"))
}

fn read_u64(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().expect("fixed u64 slice"))
}
