use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crc32c::{Crc32cReader, Crc32cWriter, crc32c_append};
use skiff_core::{LogIndex, LogPosition};
use tempfile::{Builder, NamedTempFile};

use crate::{file_storage::MANIFEST_FILE_NAME, fs::sync_directory};

// Magic, index, term, manifest length, manifest, payload, payload length, CRC32C.
const MAGIC: &[u8; 8] = b"SKIFFSN1";
const HEADER_BYTES: usize = 32;
const FOOTER_BYTES: usize = 12;
const BUFFER_BYTES: usize = 64 * 1024;

/// Writes full snapshot images without selecting them for recovery.
pub struct SnapshotStager {
    directory: PathBuf,
    lock: Arc<File>,
}

/// A complete synced image awaiting publication by its storage writer.
pub struct PreparedSnapshot {
    // Remove the preparation before releasing the voter lock.
    file: NamedTempFile,
    lock: Arc<File>,
    position: LogPosition,
}

/// An open snapshot's payload. Reading its last bytes verifies the envelope.
pub struct SnapshotImage {
    reader: BufReader<File>,
    len: u64,
    remaining: u64,
    checksum: Option<u32>,
}

impl SnapshotStager {
    pub(crate) fn new(directory: PathBuf, lock: Arc<File>) -> Self {
        Self { directory, lock }
    }

    /// Stream and sync an image without making it visible to recovery.
    ///
    /// # Errors
    ///
    /// Returns an error if the image cannot be staged or the callback fails.
    pub fn stage(
        &self,
        position: LogPosition,
        write: impl FnOnce(&mut dyn Write) -> io::Result<()>,
    ) -> io::Result<PreparedSnapshot> {
        let manifest = File::open(self.directory.join(MANIFEST_FILE_NAME))?;
        let manifest_len = manifest.metadata()?.len();
        let mut file = Builder::new()
            .prefix("snapshot-")
            .suffix(".prep")
            .tempfile_in(&self.directory)?;
        write_prepared(file.as_file_mut(), manifest, manifest_len, position, write)?;
        Ok(PreparedSnapshot {
            file,
            lock: Arc::clone(&self.lock),
            position,
        })
    }

    /// Open an immutable image at the position selected by the storage writer.
    /// The open handle remains readable if a newer image replaces it.
    ///
    /// # Errors
    ///
    /// Returns an error if the image is unavailable or its header is invalid.
    /// Payload and footer errors are reported while reading.
    pub fn open_snapshot(&self, position: LogPosition) -> io::Result<SnapshotImage> {
        SnapshotImage::open(
            &self.directory,
            File::open(image_path(&self.directory, position.index))?,
            position,
        )
    }
}

impl PreparedSnapshot {
    #[must_use]
    pub fn position(&self) -> LogPosition {
        self.position
    }

    /// Decode the prepared payload and verify its entire envelope.
    ///
    /// # Errors
    ///
    /// Returns an error if the file or decoder fails, or if the decoder does
    /// not consume the entire payload.
    pub fn decode<T>(&self, decode: impl FnOnce(&mut dyn Read) -> io::Result<T>) -> io::Result<T> {
        let directory = self
            .file
            .path()
            .parent()
            .ok_or_else(|| invalid_snapshot("snapshot directory is missing"))?;
        let image = SnapshotImage::open(directory, self.file.reopen()?, self.position)?;
        image.decode(decode)
    }

    pub(crate) fn belongs_to(&self, lock: &Arc<File>) -> bool {
        Arc::ptr_eq(&self.lock, lock)
    }

    pub(crate) fn make_reachable(self, directory: &Path) -> io::Result<()> {
        // The previous root cannot select this index; it may replace an orphan.
        self.file
            .persist(image_path(directory, self.position.index))?;
        sync_directory(directory)
    }
}

pub(crate) fn image_path(directory: &Path, index: LogIndex) -> PathBuf {
    directory.join(format!("snapshot-{index:020}.image"))
}

pub(crate) fn obsolete_images(directory: &Path, selected: LogIndex) -> io::Result<Vec<PathBuf>> {
    let mut images = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let index = name
            .to_str()
            .and_then(|name| name.strip_prefix("snapshot-"))
            .and_then(|name| name.strip_suffix(".image"))
            .and_then(|index| index.parse::<LogIndex>().ok());
        if let Some(index) = index
            && index < selected
            && entry.path() == image_path(directory, index)
            && entry.file_type()?.is_file()
        {
            images.push(entry.path());
        }
    }
    Ok(images)
}

pub(crate) fn reclaim_images(directory: &Path, images: Vec<PathBuf>) -> io::Result<()> {
    if !images.is_empty() {
        for image in images {
            fs::remove_file(image)?;
        }
        sync_directory(directory)?;
    }
    Ok(())
}

pub(crate) fn restore<T>(
    directory: &Path,
    position: LogPosition,
    restore: impl FnOnce(&mut dyn Read) -> io::Result<T>,
) -> io::Result<T> {
    let file = File::open(image_path(directory, position.index))?;
    SnapshotImage::open(directory, file, position)?.decode(restore)
}

impl SnapshotImage {
    fn open(directory: &Path, file: File, position: LogPosition) -> io::Result<Self> {
        let body_len = file
            .metadata()?
            .len()
            .checked_sub((HEADER_BYTES + FOOTER_BYTES) as u64)
            .ok_or_else(|| invalid_snapshot("snapshot is too short"))?;
        let mut reader = Crc32cReader::new(BufReader::with_capacity(BUFFER_BYTES, file));
        let mut header = [[0; 8]; 4];
        reader.read_exact(header.as_flattened_mut())?;
        let [magic, index, term, manifest_len] = header;
        if &magic != MAGIC {
            return Err(invalid_snapshot("invalid snapshot magic"));
        }
        if index != position.index.to_be_bytes() || term != position.term.to_be_bytes() {
            return Err(invalid_snapshot("snapshot position does not match"));
        }
        let manifest_len = u64::from_be_bytes(manifest_len);
        let len = body_len
            .checked_sub(manifest_len)
            .ok_or_else(|| invalid_snapshot("invalid snapshot manifest length"))?;
        check_manifest(directory, &mut reader, manifest_len)?;
        let mut image = Self {
            checksum: Some(reader.crc32c()),
            reader: reader.into_inner(),
            len,
            remaining: len,
        };
        if image.is_empty() {
            image.verify_footer()?;
        }
        Ok(image)
    }

    /// Total payload length in bytes.
    #[must_use]
    pub fn len(&self) -> u64 {
        self.len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn decode<T>(mut self, decode: impl FnOnce(&mut dyn Read) -> io::Result<T>) -> io::Result<T> {
        let decoded = decode(&mut self)?;
        if self.checksum.is_some() {
            return Err(invalid_snapshot("snapshot payload was not fully verified"));
        }
        Ok(decoded)
    }

    fn verify_footer(&mut self) -> io::Result<()> {
        let checksum = self.checksum.expect("snapshot checksum pending");
        let mut footer = [0; FOOTER_BYTES];
        self.reader.read_exact(&mut footer)?;
        let (stored_len, stored_checksum) = footer.split_at(8);
        if stored_len != self.len.to_be_bytes() {
            return Err(invalid_snapshot("invalid snapshot payload length"));
        }
        if stored_checksum != crc32c_append(checksum, stored_len).to_be_bytes() {
            return Err(invalid_snapshot("invalid snapshot checksum"));
        }
        self.checksum = None;
        Ok(())
    }
}

impl Read for SnapshotImage {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let Some(checksum) = self.checksum else {
            return Ok(0);
        };
        if self.remaining == 0 {
            return Err(invalid_snapshot("snapshot footer verification failed"));
        }
        let limit = buffer
            .len()
            .min(self.remaining.try_into().unwrap_or(usize::MAX));
        let read = self.reader.read(&mut buffer[..limit])?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "snapshot payload ended early",
            ));
        }
        self.checksum = Some(crc32c_append(checksum, &buffer[..read]));
        self.remaining -= read as u64;
        if self.remaining == 0 {
            self.verify_footer()?;
        }
        Ok(read)
    }
}

fn write_prepared(
    file: &mut File,
    manifest: File,
    manifest_len: u64,
    position: LogPosition,
    write: impl FnOnce(&mut dyn Write) -> io::Result<()>,
) -> io::Result<()> {
    let header = [
        *MAGIC,
        position.index.to_be_bytes(),
        position.term.to_be_bytes(),
        manifest_len.to_be_bytes(),
    ];
    let mut writer = Crc32cWriter::new(BufWriter::with_capacity(BUFFER_BYTES, file));
    writer.write_all(header.as_flattened())?;
    if io::copy(&mut manifest.take(manifest_len), &mut writer)? != manifest_len {
        return Err(invalid_snapshot("truncated storage manifest"));
    }
    write(&mut writer)?;
    let checksum = writer.crc32c();
    let file = writer
        .into_inner()
        .into_inner()
        .map_err(io::IntoInnerError::into_error)?;
    let payload_len = (file.stream_position()? - HEADER_BYTES as u64 - manifest_len).to_be_bytes();
    file.write_all(&payload_len)?;
    file.write_all(&crc32c_append(checksum, &payload_len).to_be_bytes())?;
    file.sync_all()
}

fn check_manifest(directory: &Path, snapshot: &mut impl Read, mut len: u64) -> io::Result<()> {
    let mut manifest = File::open(directory.join(MANIFEST_FILE_NAME))?;
    let mismatch = || invalid_snapshot("snapshot does not match storage manifest");
    if manifest.metadata()?.len() != len {
        return Err(mismatch());
    }
    let mut expected = [0; 8192];
    let mut actual = [0; 8192];
    while len > 0 {
        let count = expected
            .len()
            .min(usize::try_from(len).unwrap_or(usize::MAX));
        manifest.read_exact(&mut expected[..count])?;
        snapshot.read_exact(&mut actual[..count])?;
        if expected[..count] != actual[..count] {
            return Err(mismatch());
        }
        len -= count as u64;
    }
    Ok(())
}

fn invalid_snapshot(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Config, Error, FileStorage, SnapshotLog, Storage, VoterStorage};
    use skiff_core::{Entry, HardState};
    use std::fs;

    const FIRST: LogPosition = LogPosition { index: 1, term: 7 };
    const NEXT: LogPosition = LogPosition { index: 2, term: 7 };
    const CONFIG: Config = Config {
        segment_bytes: 4096 + 40,
        prepare_at_percent: 75,
    };

    fn entries(storage: &mut FileStorage) {
        storage
            .persist_hard_state(HardState {
                current_term: 7,
                voted_for: None,
            })
            .unwrap();
        storage
            .append_log(&[FIRST, NEXT].map(|position| Entry {
                index: position.index,
                term: position.term,
                command: b"x".as_slice().into(),
            }))
            .unwrap();
    }

    fn read_payload(storage: &FileStorage) -> io::Result<Option<(LogPosition, Vec<u8>)>> {
        storage.restore_snapshot(|reader| {
            let mut payload = Vec::new();
            reader.read_to_end(&mut payload)?;
            Ok(payload)
        })
    }

    #[test]
    fn staged_image_holds_the_voter_lock_until_dropped() -> Result<(), Error> {
        let directory = tempfile::tempdir()?;
        let storage = FileStorage::open(directory.path(), CONFIG)?;
        let stager = storage.snapshot_stager()?;
        let prepared = stager.stage(FIRST, |_| Ok(()))?;
        drop(storage);
        drop(stager);
        assert!(matches!(
            FileStorage::open(directory.path(), CONFIG),
            Err(Error::Locked)
        ));
        drop(prepared);
        FileStorage::open(directory.path(), CONFIG)?;
        Ok(())
    }

    #[test]
    fn round_trips_streamed_and_empty_payloads_across_rotation() -> Result<(), Error> {
        let directory = tempfile::tempdir()?;
        let directory = directory.path();
        let mut storage = FileStorage::open(directory, CONFIG)?;
        entries(&mut storage);
        let stager = storage.snapshot_stager()?;
        let chunk = [0xA5; 6000];
        let prepared = stager.stage(FIRST, |writer| {
            for _ in 0..3 {
                writer.write_all(&chunk)?;
            }
            Ok(())
        })?;
        assert!(read_payload(&storage)?.is_none());
        assert_eq!(storage.select_snapshot(prepared, SnapshotLog::Full)?, FIRST);
        assert_eq!(read_payload(&storage)?, Some((FIRST, chunk.repeat(3))));
        assert!(storage.restore_snapshot(|_| Ok(())).is_err());

        assert!(matches!(
            storage.select_snapshot(stager.stage(NEXT, |_| Ok(()))?, SnapshotLog::Full),
            Err(Error::InvalidSnapshotPosition(NEXT))
        ));
        storage.sync_log()?;
        let third = Entry {
            index: 3,
            term: 7,
            command: b"x".as_slice().into(),
        };
        storage.append_log(std::slice::from_ref(&third))?;
        storage.sync_log()?;
        drop(stager);
        drop(storage);
        let mut storage = FileStorage::open(directory, CONFIG)?;
        assert_eq!(read_payload(&storage)?, Some((FIRST, chunk.repeat(3))));
        assert_eq!(storage.entries(3..4)?, [third]);
        let stager = storage.snapshot_stager()?;
        assert_eq!(
            storage.select_snapshot(stager.stage(NEXT, |_| Ok(()))?, SnapshotLog::Full)?,
            NEXT
        );
        assert_eq!(read_payload(&storage)?, Some((NEXT, Vec::new())));
        assert!(!image_path(directory, FIRST.index).exists());
        Ok(())
    }

    #[test]
    fn publication_failure_preserves_old_root_and_ignores_orphan_image() -> Result<(), Error> {
        let directory = tempfile::tempdir()?;
        let directory = directory.path();
        let mut storage = FileStorage::open(directory, CONFIG)?;
        entries(&mut storage);
        storage.sync_log()?;
        let stager = storage.snapshot_stager()?;
        storage.select_snapshot(
            stager.stage(FIRST, |writer| writer.write_all(b"old"))?,
            SnapshotLog::Full,
        )?;
        let result = stager.stage(NEXT, |writer| {
            writer.write_all(b"incomplete")?;
            Err(io::Error::other("snapshot callback failed"))
        });
        assert_eq!(
            result.err().unwrap().to_string(),
            "snapshot callback failed"
        );
        let abandoned = stager.stage(NEXT, |_| Ok(()))?;
        let prep = abandoned.file.path().to_path_buf();
        drop(abandoned);
        assert!(!prep.exists());
        assert_eq!(
            storage.select_snapshot(stager.stage(FIRST, |_| Ok(()))?, SnapshotLog::Full)?,
            FIRST
        );
        let wrong_term = LogPosition { term: 6, ..NEXT };
        assert!(matches!(
            storage.select_snapshot(stager.stage(wrong_term, |_| Ok(()))?, SnapshotLog::Full),
            Err(Error::InvalidSnapshotPosition(position)) if position == wrong_term
        ));
        let blocked = directory.join("wal.root.prep");
        fs::create_dir(&blocked)?;
        assert!(
            storage
                .select_snapshot(stager.stage(NEXT, |_| Ok(()))?, SnapshotLog::Full)
                .is_err()
        );
        assert!(matches!(storage.sync_log(), Err(Error::Poisoned)));
        assert!(image_path(directory, NEXT.index).exists());
        drop(stager);
        drop(storage);
        fs::remove_dir(blocked)?;

        let mut storage = FileStorage::open(directory, CONFIG)?;
        assert_eq!(read_payload(&storage)?, Some((FIRST, b"old".to_vec())));
        let stager = storage.snapshot_stager()?;
        storage.select_snapshot(
            stager.stage(NEXT, |writer| writer.write_all(b"new"))?,
            SnapshotLog::Full,
        )?;
        assert_eq!(read_payload(&storage)?, Some((NEXT, b"new".to_vec())));
        Ok(())
    }

    #[test]
    fn open_image_keeps_its_payload_after_reclamation_and_verifies_before_its_last_read()
    -> Result<(), Error> {
        let directory = tempfile::tempdir()?;
        let mut storage = FileStorage::open(directory.path(), CONFIG)?;
        entries(&mut storage);
        storage.sync_log()?;
        let stager = storage.snapshot_stager()?;
        let prepared = stager.stage(FIRST, |writer| writer.write_all(b"old image"))?;
        assert_eq!(prepared.position(), FIRST);
        assert!(prepared.decode(|_| Ok(())).is_err());
        let mut payload = Vec::new();
        prepared.decode(|reader| reader.read_to_end(&mut payload))?;
        assert_eq!(payload, b"old image");
        storage.select_snapshot(prepared, SnapshotLog::Suffix)?;
        let mut image = stager.open_snapshot(FIRST)?;
        assert_eq!(image.len(), 9);

        let path = image_path(directory.path(), FIRST.index);
        let mut corrupt = fs::read(&path)?;
        *corrupt.last_mut().unwrap() ^= 1;
        // Unlink and replace the path while the original descriptor is still open.
        fs::remove_file(&path)?;
        fs::write(&path, corrupt)?;
        let mut corrupted = stager.open_snapshot(FIRST)?;
        let mut bytes = [0; 9];
        assert_eq!(
            corrupted.read_exact(&mut bytes).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        storage.select_snapshot(stager.stage(NEXT, |_| Ok(()))?, SnapshotLog::Suffix)?;
        assert!(!path.exists());
        assert!(stager.open_snapshot(NEXT)?.is_empty());
        image.read_exact(&mut bytes)?;
        assert_eq!(&bytes, b"old image");
        assert_eq!(image.read(&mut bytes)?, 0);
        Ok(())
    }

    #[test]
    fn rejects_missing_corrupt_truncated_and_trailing_bytes() -> Result<(), Error> {
        let directory = tempfile::tempdir()?;
        let directory = directory.path();
        let mut storage = FileStorage::open(directory, CONFIG)?;
        entries(&mut storage);
        let stager = storage.snapshot_stager()?;
        storage.select_snapshot(
            stager.stage(FIRST, |writer| writer.write_all(b"payload"))?,
            SnapshotLog::Full,
        )?;
        let path = image_path(directory, FIRST.index);
        let valid = fs::read(&path)?;
        let footer_offset = valid.len() - FOOTER_BYTES;
        for offset in [
            0,
            8,
            16,
            24,
            HEADER_BYTES,
            footer_offset - 1,
            footer_offset,
            valid.len() - 1,
        ] {
            let mut corrupt = valid.clone();
            corrupt[offset] ^= 1;
            fs::write(&path, corrupt)?;
            assert!(read_payload(&storage).is_err(), "corruption at {offset}");
        }
        for len in 0..valid.len() {
            fs::write(&path, &valid[..len])?;
            assert!(read_payload(&storage).is_err(), "truncated to {len}");
        }
        let mut trailing = valid;
        trailing.push(0);
        fs::write(&path, trailing)?;
        assert!(read_payload(&storage).is_err());
        fs::remove_file(path)?;
        assert_eq!(
            read_payload(&storage).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        Ok(())
    }

    #[test]
    fn rejects_snapshot_copied_to_a_different_voter_or_application() -> Result<(), Error> {
        let source = tempfile::tempdir()?;
        let (mut source_storage, _) = FileStorage::open_voter(
            source.path(),
            CONFIG,
            1,
            [2],
            "app1",
            1452,
            VoterStorage::Bootstrap,
        )?;
        entries(&mut source_storage);
        let source_stager = source_storage.snapshot_stager()?;
        source_storage
            .select_snapshot(source_stager.stage(FIRST, |_| Ok(()))?, SnapshotLog::Full)?;
        for (id, peer, app, budget) in [
            (2, 1, "app1", 1452),
            (1, 2, "app2", 1452),
            (1, 2, "app1", 512),
        ] {
            let target = tempfile::tempdir()?;
            let (mut target_storage, _) = FileStorage::open_voter(
                target.path(),
                CONFIG,
                id,
                [peer],
                app,
                budget,
                VoterStorage::Bootstrap,
            )?;
            entries(&mut target_storage);
            assert!(
                target_storage
                    .select_snapshot(source_stager.stage(FIRST, |_| Ok(()))?, SnapshotLog::Full)
                    .is_err()
            );
            let target_stager = target_storage.snapshot_stager()?;
            target_storage
                .select_snapshot(target_stager.stage(FIRST, |_| Ok(()))?, SnapshotLog::Full)?;
            fs::copy(
                image_path(source.path(), FIRST.index),
                image_path(target.path(), FIRST.index),
            )?;
            assert!(matches!(
                read_payload(&target_storage),
                Err(error) if error.kind() == io::ErrorKind::InvalidData
            ));
        }
        Ok(())
    }
}
