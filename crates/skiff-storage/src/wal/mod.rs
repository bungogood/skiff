pub(crate) mod format;
mod head;
pub(crate) mod history;
mod segment;
mod truncate;

pub use format::wal_record_bytes;

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::thread::{self, JoinHandle};

use crc32c::crc32c_append;
use skiff_core::{Entry, LogIndex, RecoveryScan};

use crate::fs::{acquire_lock, sync_directory, sync_with_timing};
use crate::{Config, Error};

use format::{
    HEADER_SLOT_BYTES, SEGMENT_HEADER_BYTES, SegmentHeader, encode_header_slot, encode_record,
    record_len,
};
use history::{INDEX_STRIDE, Index, Position, Reader};
use segment::{ActiveSegment, PreparedSegment};

pub(crate) fn has_committed_segments(directory: &Path) -> Result<bool, Error> {
    Ok(!segment::committed(directory)?.is_empty())
}

pub(crate) type ScannedLog = (RecoveryScan, Option<Entry>);

pub struct SegmentedWal {
    _lock_file: File,
    directory: PathBuf,
    config: Config,
    active: ActiveSegment,
    last_index: LogIndex,
    durable_index: LogIndex,
    index: Arc<RwLock<Index>>,
    preparation: Option<JoinHandle<Result<PreparedSegment, Error>>>,
    write_buffer: Vec<u8>,
    batch_start: u64,
    batch_crc: u32,
    last_checkpoint_sync_ns: Option<u64>,
    poisoned: bool,
}

impl SegmentedWal {
    /// Opens a WAL and builds its sparse index, or creates its first segment.
    ///
    /// # Errors
    ///
    /// Returns an error when configuration is invalid, storage operations fail,
    /// or an existing segment fails format, checksum, or continuity validation.
    pub fn open(directory: impl AsRef<Path>, config: Config) -> Result<Self, Error> {
        Ok(Self::open_scanned(directory.as_ref(), config, None, false, |_, _| Ok(()))?.0)
    }

    pub(crate) fn open_scanned<T>(
        directory: &Path,
        config: Config,
        scan: Option<RecoveryScan>,
        require_head: bool,
        validate: impl FnOnce(&Self, Option<ScannedLog>) -> Result<T, Error>,
    ) -> Result<(Self, T), Error> {
        let config = config.validate()?;
        let directory = directory.to_path_buf();
        fs::create_dir_all(&directory)?;
        let lock_file = acquire_lock(&directory, "writer.lock")?;
        sync_directory(&directory)?;
        let expected_head = head::read(&directory, require_head)?;
        let cut = truncate::resume(&directory)?;

        let mut segment_paths = segment::committed(&directory)?;
        segment_paths.sort_by_key(|(id, _)| *id);
        let expected_head = cut.or(expected_head);
        let last_segment = segment_paths.last().map(|(id, _)| *id);
        if let Some(expected) = expected_head
            && !last_segment.is_some_and(|id| id == expected || expected.checked_add(1) == Some(id))
        {
            return Err(Error::corruption(
                &directory,
                0,
                "WAL head segment is missing or unexpected",
            ));
        }
        let (active, index, scanned) = recover_index(&directory, config, &segment_paths, scan)?;
        if expected_head != Some(active.id)
            && (active.generation != 0 || expected_head.is_none() && active.id != 0)
        {
            return Err(Error::corruption(
                &directory,
                0,
                "WAL contains entries beyond its published head segment",
            ));
        }
        let last_index = index.last;
        let mut wal = Self {
            _lock_file: lock_file,
            directory,
            config,
            batch_start: active.write_offset,
            active,
            last_index,
            durable_index: last_index,
            index: Arc::new(RwLock::new(index)),
            preparation: None,
            write_buffer: Vec::new(),
            batch_crc: 0,
            last_checkpoint_sync_ns: None,
            poisoned: false,
        };
        let validated = validate(&wal, scanned)?;
        if !segment_paths.is_empty() {
            segment::stabilize(&mut wal.active.file, wal.active.generation)?;
        }
        if expected_head != Some(wal.active.id) {
            head::publish(&wal.directory, wal.active.id)?;
        }
        wal.maybe_prepare_next();
        Ok((wal, validated))
    }

    /// Reads an explicit half-open range of appended entries.
    ///
    /// # Errors
    ///
    /// Returns an error if the range is out of bounds or the records cannot be read.
    pub fn entries(&self, range: Range<LogIndex>) -> Result<Vec<Entry>, Error> {
        let mut entries = Vec::new();
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        self.index.read().map_err(|_| Error::Poisoned)?.visit(
            &self.directory,
            range,
            |_, entry| entries.push(entry),
        )?;
        Ok(entries)
    }

    pub(crate) fn reader(&self) -> Reader {
        Reader::new(self.directory.clone(), Arc::clone(&self.index))
    }

    #[must_use]
    pub fn last_index(&self) -> LogIndex {
        self.last_index
    }

    #[must_use]
    pub fn durable_index(&self) -> LogIndex {
        self.durable_index
    }

    pub(crate) fn last_checkpoint_sync_ns(&self) -> Option<u64> {
        self.last_checkpoint_sync_ns
    }

    /// Appends a contiguous batch without making it durable.
    ///
    /// # Errors
    ///
    /// Returns an error for noncontiguous indexes, oversized records, failed
    /// storage operations, or segment preparation and rotation failures.
    pub fn append_batch(&mut self, entries: &[Entry]) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        let mut bytes = 0_u64;
        for (expected, entry) in (self.last_index + 1..).zip(entries) {
            if entry.index != expected {
                return Err(Error::NonContiguous {
                    expected,
                    actual: entry.index,
                });
            }
            bytes = bytes.saturating_add(u64::from(self.checked_record_len(entry)?));
        }

        let result = self.append_validated(entries, bytes);
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }

    fn checked_record_len(&self, entry: &Entry) -> Result<u32, Error> {
        let length = record_len(entry)?;
        if format::SEGMENT_HEADER_BYTES + u64::from(length) > self.config.segment_bytes {
            return Err(Error::RecordTooLarge { index: entry.index });
        }
        Ok(length)
    }

    pub(crate) fn replace_suffix(&mut self, entry: &Entry) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        if self.durable_index != self.last_index
            || entry.index == 0
            || entry.index > self.durable_index
        {
            return Err(Error::InvalidSuffixReplacement(entry.index));
        }
        let length = self.checked_record_len(entry)?;
        let result = self.cut_and_append(entry, length);
        self.poisoned = result.is_err();
        result
    }

    fn cut_and_append(&mut self, entry: &Entry, length: u32) -> Result<(), Error> {
        if let Some(preparation) = self.preparation.take()
            && let Ok(Ok(prepared)) = preparation.join()
        {
            prepared.discard()?;
        }
        let mut indexed = self.index.write().map_err(|_| Error::Poisoned)?;
        let mut cut = None;
        indexed.visit(
            &self.directory,
            entry.index..entry.index.saturating_add(1),
            |position, _| cut = Some(position),
        )?;
        let cut = cut.expect("replacement index is present");
        let header = truncate::plan(&self.directory, cut.segment, cut.offset, entry.index - 1)?;
        let file = truncate::publish(&self.directory, header)?;
        self.active = ActiveSegment {
            id: header.id,
            first_index: header.first_index,
            file,
            write_offset: header.write_offset,
            generation: header.generation,
        };
        self.batch_start = header.write_offset;
        self.batch_crc = 0;
        self.last_index = header.durable_index;
        self.durable_index = header.durable_index;
        indexed.positions.split_off(&entry.index);
        if cut.offset == SEGMENT_HEADER_BYTES {
            indexed.positions.insert(entry.index, cut);
        }
        indexed.end = cut;
        indexed.last = self.last_index;
        indexed.revision += 1;
        drop(indexed);
        self.append_validated(std::slice::from_ref(entry), u64::from(length))?;
        self.sync()?;
        Ok(())
    }

    fn append_validated(&mut self, entries: &[Entry], mut bytes: u64) -> Result<(), Error> {
        let mut position = 0;
        while position < entries.len() {
            let available = self.config.segment_bytes - self.active.write_offset;
            self.write_buffer.clear();
            self.write_buffer
                .reserve(usize::try_from(available.min(bytes)).map_err(|_| {
                    Error::RecordTooLarge {
                        index: entries[position].index,
                    }
                })?);
            let mut accepted = 0;
            for entry in &entries[position..] {
                let length = record_len(entry).expect("validated WAL record length");
                if self.write_buffer.len() as u64 + u64::from(length) > available {
                    break;
                }
                let checksum = encode_record(entry, length, &mut self.write_buffer);
                self.batch_crc = crc32c_append(self.batch_crc, &checksum.to_be_bytes());
                accepted += 1;
            }

            if accepted == 0 {
                self.rotate(entries[position].index)?;
                continue;
            }

            self.active.write_records(&self.write_buffer)?;
            let written = self.write_buffer.len() as u64;
            self.record_append(written, &entries[position..position + accepted])?;
            position += accepted;
            bytes -= written;
        }
        Ok(())
    }

    fn record_append(&mut self, bytes: u64, entries: &[Entry]) -> Result<(), Error> {
        let mut index = self.index.write().map_err(|_| Error::Poisoned)?;
        let mut position = index.end;
        for entry in entries {
            if entry.index.is_multiple_of(INDEX_STRIDE) {
                index.positions.insert(entry.index, position);
            }
            position.offset += u64::from(record_len(entry).expect("validated WAL record length"));
            position.bytes_before += entry.replication_bytes();
        }
        index.end = position;
        self.active.write_offset += bytes;
        self.last_index += entries.len() as u64;
        index.last = self.last_index;
        drop(index);
        self.maybe_prepare_next();
        Ok(())
    }

    /// Makes all entries through [`Self::last_index`] durable.
    ///
    /// # Errors
    ///
    /// Returns an error when the active segment cannot be synchronized.
    pub fn sync(&mut self) -> Result<LogIndex, Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        if let Err(error) = self.checkpoint_active() {
            self.poisoned = true;
            return Err(error);
        }
        Ok(self.durable_index)
    }

    fn rotate(&mut self, first_index: LogIndex) -> Result<(), Error> {
        self.checkpoint_active()?;
        let prepared = if let Some(preparation) = self.preparation.take() {
            preparation
                .join()
                .map_err(|_| Error::PreparationPanicked)??
        } else {
            segment::prepare(
                &self.directory,
                self.config.segment_bytes,
                self.active.id + 1,
            )?
        };
        self.active = segment::activate(
            prepared,
            &self.directory,
            first_index,
            self.config.segment_bytes,
        )?;
        // An activated segment can be recovered empty after a crash. Publish
        // its ID before any append can make it necessary for recovery.
        head::publish(&self.directory, self.active.id)?;
        let mut index = self.index.write().map_err(|_| Error::Poisoned)?;
        index.end.segment = self.active.id;
        index.end.offset = self.active.write_offset;
        let end = index.end;
        index.positions.insert(first_index, end);
        drop(index);
        self.batch_start = self.active.write_offset;
        self.batch_crc = 0;
        Ok(())
    }

    fn next_checkpoint_header(&self) -> Result<SegmentHeader, Error> {
        let generation = self.active.generation.checked_add(1).ok_or_else(|| {
            Error::corruption(
                &segment::path(&self.directory, self.active.id),
                0,
                "segment header generation is exhausted",
            )
        })?;
        Ok(SegmentHeader {
            id: self.active.id,
            first_index: self.active.first_index,
            capacity: self.config.segment_bytes,
            durable_index: self.last_index,
            write_offset: self.active.write_offset,
            generation,
            batch_start: self.batch_start,
            batch_crc: self.batch_crc,
        })
    }

    fn checkpoint_active(&mut self) -> Result<(), Error> {
        let header = self.next_checkpoint_header()?;
        let slot_offset = header.generation % 2 * HEADER_SLOT_BYTES as u64;
        self.active.file.seek(SeekFrom::Start(slot_offset))?;
        self.active.file.write_all(&encode_header_slot(header))?;
        let sync_ns = sync_with_timing(&self.active.file)?;
        self.active.generation = header.generation;
        self.durable_index = self.last_index;
        self.batch_start = self.active.write_offset;
        self.batch_crc = 0;
        self.last_checkpoint_sync_ns = Some(sync_ns);
        Ok(())
    }

    fn maybe_prepare_next(&mut self) {
        if self.preparation.is_some() {
            return;
        }
        let threshold = self.config.segment_bytes * u64::from(self.config.prepare_at_percent) / 100;
        if self.active.write_offset < threshold {
            return;
        }
        let directory = self.directory.clone();
        let segment_bytes = self.config.segment_bytes;
        let id = self.active.id + 1;
        self.preparation = Some(thread::spawn(move || {
            segment::prepare(&directory, segment_bytes, id)
        }));
    }
}

fn recover_index(
    directory: &Path,
    config: Config,
    paths: &[(u64, PathBuf)],
    mut scan: Option<RecoveryScan>,
) -> Result<(ActiveSegment, Index, Option<ScannedLog>), Error> {
    let mut index = Index {
        positions: BTreeMap::new(),
        last: 0,
        revision: 0,
        end: Position {
            segment: 0,
            offset: SEGMENT_HEADER_BYTES,
            bytes_before: 0,
        },
    };
    if paths.is_empty() {
        let prepared = segment::prepare(directory, config.segment_bytes, 0)?;
        let active = segment::activate(prepared, directory, 1, config.segment_bytes)?;
        index.positions.insert(1, index.end);
        return Ok((active, index, scan.map(|scan| (scan, None))));
    }
    let mut tail = None;
    for (position, (id, path)) in paths.iter().enumerate() {
        if *id != position as u64 {
            return Err(Error::corruption(path, 0, "segment IDs are not contiguous"));
        }
        let active = position + 1 == paths.len();
        let base = index.end.bytes_before;
        let (header, (marks, byte_end, selected, segment_tail)) = segment::recover(
            path,
            active,
            || (Vec::new(), base, scan.clone(), None),
            |(marks, byte_end, candidate, entry), offset, record, buffer| {
                if record.index.is_multiple_of(INDEX_STRIDE) {
                    marks.push((
                        record.index,
                        Position {
                            segment: *id,
                            offset,
                            bytes_before: *byte_end,
                        },
                    ));
                }
                *byte_end = byte_end
                    .checked_add(Entry::replication_bytes_for(record.command_len))
                    .ok_or_else(|| {
                        Error::corruption(path, offset, "replication byte position overflow")
                    })?;
                if let Some(scan) = candidate {
                    scan.record(record.index, record.term, record.command_len, *byte_end);
                    if let Some(buffer) = buffer {
                        *entry = Some(record.into_entry(std::mem::take(buffer)));
                    }
                }
                Ok(())
            },
        )?;
        validate_segment(path, header, *id, config.segment_bytes, index.last + 1)?;
        scan = selected;
        if segment_tail.is_some() {
            tail = segment_tail;
        }
        index.positions.extend(marks);
        index.positions.insert(
            header.first_index,
            Position {
                segment: *id,
                offset: SEGMENT_HEADER_BYTES,
                bytes_before: base,
            },
        );
        index.last = header.durable_index;
        index.end = Position {
            segment: *id,
            offset: header.write_offset,
            bytes_before: byte_end,
        };
        if active {
            let active = ActiveSegment {
                id: header.id,
                first_index: header.first_index,
                file: segment::reopen(path)?,
                write_offset: header.write_offset,
                generation: header.generation,
            };
            return Ok((active, index, scan.map(|scan| (scan, tail))));
        }
    }
    unreachable!("last segment is active");
}

fn validate_segment(
    path: &Path,
    header: SegmentHeader,
    id: u64,
    capacity: u64,
    first: LogIndex,
) -> Result<(), Error> {
    if header.id != id {
        return Err(Error::corruption(
            path,
            0,
            "segment ID does not match filename",
        ));
    }
    if header.capacity != capacity {
        return Err(Error::corruption(
            path,
            0,
            "segment capacity does not match configuration",
        ));
    }
    if header.first_index != first {
        return Err(Error::corruption(
            path,
            0,
            "segment first index is not contiguous",
        ));
    }
    Ok(())
}

impl Drop for SegmentedWal {
    fn drop(&mut self) {
        if let Some(preparation) = self.preparation.take() {
            let _ = preparation.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use skiff_core::{HardState, Node};
    use tempfile::tempdir;

    use super::*;

    fn config() -> Config {
        Config {
            segment_bytes: 16 * 1024,
            ..Config::default()
        }
    }

    fn entry(index: LogIndex, term: u64) -> Entry {
        Entry {
            index,
            term,
            command: vec![u8::try_from(term).unwrap(); 32].into(),
        }
    }

    // Materialize a crash image in which the new header reached storage.
    // The test controls which bytes of the batch reached storage with it.
    fn persist_image_header(wal: &mut SegmentedWal, header: SegmentHeader) {
        let slot = header.generation % 2 * HEADER_SLOT_BYTES as u64;
        wal.active.file.seek(SeekFrom::Start(slot)).unwrap();
        wal.active
            .file
            .write_all(&encode_header_slot(header))
            .unwrap();
        wal.active.file.sync_data().unwrap();
    }

    #[test]
    fn empty_active_segment_keeps_the_previous_segments_tail() {
        let dir = tempdir().unwrap();
        let tail = entry(1, 1);
        {
            let mut wal = SegmentedWal::open(dir.path(), config()).unwrap();
            wal.append_batch(std::slice::from_ref(&tail)).unwrap();
            wal.rotate(2).unwrap();
        }
        let scan = RecoveryScan::new(HardState {
            current_term: 1,
            voted_for: None,
        });
        let (wal, scanned) =
            SegmentedWal::open_scanned(dir.path(), config(), Some(scan), false, |_, scanned| {
                Ok(scanned)
            })
            .unwrap();
        let (scan, recovered_tail) = scanned.unwrap();
        let node = Node::recover_from_scan(
            1,
            [2, 3],
            scan,
            wal.durable_index(),
            recovered_tail,
            Box::new(wal.reader()),
        )
        .unwrap();
        assert_eq!(node.durable_index(), 1);
        assert_eq!(node.log(), &[tail]);
        assert_eq!(node.take_history_read_stats().pages_loaded, 0);
    }

    #[test]
    fn recovery_finishes_head_publication_for_an_empty_rotated_segment() {
        let dir = tempdir().unwrap();
        let config = config();
        let mut wal = SegmentedWal::open(dir.path(), config).unwrap();
        wal.append_batch(&[entry(1, 1)]).unwrap();
        wal.sync().unwrap();
        drop(wal);

        let prepared = segment::prepare(dir.path(), config.segment_bytes, 1).unwrap();
        drop(segment::activate(prepared, dir.path(), 2, config.segment_bytes).unwrap());
        assert_eq!(head::read(dir.path(), true).unwrap(), Some(0));

        let wal = SegmentedWal::open(dir.path(), config).unwrap();
        assert_eq!(wal.durable_index(), 1);
        assert_eq!(head::read(dir.path(), true).unwrap(), Some(1));
    }

    #[test]
    fn one_sync_checkpoint_recovers_only_a_complete_verified_batch() {
        for written in 0_u8..8 {
            let dir = tempdir().unwrap();
            let prefix = [entry(1, 1)];
            let batch = [entry(2, 1), entry(3, 1)];
            let mut wal = SegmentedWal::open(dir.path(), config()).unwrap();
            wal.append_batch(&prefix).unwrap();
            wal.sync().unwrap();
            assert_eq!(wal.active.generation, 1);

            wal.append_batch(&batch).unwrap();
            let header = wal.next_checkpoint_header().unwrap();
            let mut offset = header.batch_start;
            for (i, record) in batch.iter().enumerate() {
                if written & (1 << i) == 0 {
                    wal.active.file.seek(SeekFrom::Start(offset + 8)).unwrap();
                    wal.active.file.write_all(&[0; 8]).unwrap();
                }
                offset += u64::from(record_len(record).unwrap());
            }
            persist_image_header(&mut wal, header);
            if written & 4 == 0 {
                let slot = header.generation % 2 * HEADER_SLOT_BYTES as u64;
                wal.active.file.seek(SeekFrom::Start(slot)).unwrap();
                wal.active.file.write_all(&[0]).unwrap();
                wal.active.file.sync_data().unwrap();
            }
            drop(wal);

            let mut wal = SegmentedWal::open(dir.path(), config()).unwrap();
            let recovered = wal
                .entries(1..wal.durable_index().saturating_add(1))
                .unwrap();
            if written == 7 {
                assert_eq!(recovered, [&prefix[..], &batch[..]].concat());
            } else {
                assert_eq!(recovered, prefix);
                // Reuse the offsets after fallback, then confirm the old
                // unpublished tail is absent on the next restart.
                wal.append_batch(&[entry(2, 2)]).unwrap();
                wal.sync().unwrap();
                drop(wal);
                let wal = SegmentedWal::open(dir.path(), config()).unwrap();
                let recovered = wal
                    .entries(1..wal.durable_index().saturating_add(1))
                    .unwrap();
                assert_eq!(recovered, [entry(1, 1), entry(2, 2)]);
            }
        }
    }

    #[test]
    fn a_torn_replacement_cannot_republish_valid_records_from_the_old_suffix() {
        let dir = tempdir().unwrap();
        let old = [entry(1, 1), entry(2, 1)];
        let mut wal = SegmentedWal::open(dir.path(), config()).unwrap();
        wal.append_batch(&old).unwrap();
        wal.sync().unwrap();
        drop(wal);

        let offset = format::SEGMENT_HEADER_BYTES + u64::from(record_len(&old[0]).unwrap());
        let cut = truncate::plan(dir.path(), 0, offset, 1).unwrap();
        truncate::publish(dir.path(), cut).unwrap();
        let mut wal = SegmentedWal::open(dir.path(), config()).unwrap();
        assert_eq!(wal.entries(1..2).unwrap(), old[..1]);
        assert_eq!(wal.durable_index(), 1);

        let replacement = entry(2, 2);
        wal.append_batch(std::slice::from_ref(&replacement))
            .unwrap();
        let header = wal.next_checkpoint_header().unwrap();
        // Simulate the new header reaching disk while the corresponding record
        // write did not. The bytes from the old suffix pass per-record checks.
        let mut stale = Vec::new();
        encode_record(&old[1], record_len(&old[1]).unwrap(), &mut stale);
        wal.active
            .file
            .seek(SeekFrom::Start(header.batch_start))
            .unwrap();
        wal.active.file.write_all(&stale).unwrap();
        persist_image_header(&mut wal, header);
        drop(wal);

        let mut wal = SegmentedWal::open(dir.path(), config()).unwrap();
        assert_eq!(wal.entries(1..2).unwrap(), old[..1]);
        assert_eq!(wal.durable_index(), 1);
        wal.append_batch(std::slice::from_ref(&replacement))
            .unwrap();
        wal.sync().unwrap();
        drop(wal);
        let wal = SegmentedWal::open(dir.path(), config()).unwrap();
        let recovered = wal
            .entries(1..wal.durable_index().saturating_add(1))
            .unwrap();
        assert_eq!(recovered, [old[0].clone(), replacement]);
    }
}
