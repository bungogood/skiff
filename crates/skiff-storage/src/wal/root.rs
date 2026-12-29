use std::{fs, io, path::Path};

use crc32c::crc32c;
use skiff_core::LogPosition;

use super::SnapshotLog;
use crate::{Error, fs::publish_file};

const FILE_NAME: &str = "wal.root";
const MAGIC: [u8; 8] = *b"SKIFFWR2";
const BODY_BYTES: usize = 48;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Root {
    pub(super) first: u64,
    pub(super) active: u64,
    // The snapshot index also names its immutable image.
    pub(super) snapshot: Option<(LogPosition, SnapshotLog)>,
}

impl Root {
    pub(super) fn floor(self) -> Option<LogPosition> {
        self.snapshot
            .filter(|(_, log)| *log != SnapshotLog::Full)
            .map(|(position, _)| position)
    }

    pub(super) fn snapshot_position(self) -> Option<LogPosition> {
        self.snapshot.map(|(position, _)| position)
    }

    pub(super) fn read(directory: &Path, required: bool) -> Result<Option<Self>, Error> {
        let path = directory.join(FILE_NAME);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound && !required => return Ok(None),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Err(Error::corruption(&path, 0, "WAL root is missing"));
            }
            Err(err) => return Err(err.into()),
        };
        let invalid = || Error::corruption(&path, 0, "invalid WAL root");
        let (body, checksum) = bytes.split_at_checked(BODY_BYTES).ok_or_else(invalid)?;
        let [magic, first, active, index, term, layout]: [[u8; 8]; 6] =
            std::array::from_fn(|i| body[i * 8..(i + 1) * 8].try_into().unwrap());
        if magic != MAGIC || checksum != crc32c(body).to_be_bytes() {
            return Err(invalid());
        }
        let first = u64::from_be_bytes(first);
        let active = u64::from_be_bytes(active);
        let log = match u64::from_be_bytes(layout) {
            0 if first == 0 => SnapshotLog::Full,
            1 => SnapshotLog::Suffix,
            2 if first != 0 => SnapshotLog::Empty,
            _ => return Err(invalid()),
        };
        let snapshot = match (u64::from_be_bytes(index), u64::from_be_bytes(term), log) {
            (0, 0, SnapshotLog::Full) => None,
            (index, term, log)
                if index > 0 && term > 0 && (index != u64::MAX || log == SnapshotLog::Full) =>
            {
                Some((LogPosition { index, term }, log))
            }
            _ => return Err(invalid()),
        };
        if first > active {
            return Err(invalid());
        }
        Ok(Some(Self {
            first,
            active,
            snapshot,
        }))
    }

    pub(super) fn publish(self, directory: &Path) -> Result<(), Error> {
        let (LogPosition { index, term }, layout) = self
            .snapshot
            .unwrap_or((LogPosition::default(), SnapshotLog::Full));
        let fields = [
            MAGIC,
            self.first.to_be_bytes(),
            self.active.to_be_bytes(),
            index.to_be_bytes(),
            term.to_be_bytes(),
            (layout as u64).to_be_bytes(),
        ];
        let body = fields.as_flattened();
        let mut bytes = [0; BODY_BYTES + 4];
        bytes[..BODY_BYTES].copy_from_slice(body);
        bytes[BODY_BYTES..].copy_from_slice(&crc32c(body).to_be_bytes());
        publish_file(directory, FILE_NAME, "wal.root.prep", &bytes)?;
        Ok(())
    }
}
