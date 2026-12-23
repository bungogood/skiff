pub(crate) mod format;
mod prepared;
mod segment;
mod truncate;

pub use format::wal_record_bytes;
pub use prepared::PreparedLog;

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufReader, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use crc32c::crc32c_append;
use skiff_core::{Entry, LogIndex};

use crate::fs::{acquire_lock, duration_ns, sync_directory, sync_with_timing};
use crate::{Config, Error, Stats};

use format::{
    HEADER_SLOT_BYTES, SEGMENT_HEADER_BYTES, SegmentHeader, encode_header_slot, encode_record,
    record_len,
};
use segment::{ActiveSegment, PreparedSegment};

pub(crate) fn has_committed_segments(directory: &Path) -> Result<bool, Error> {
    Ok(!segment::committed(directory)?.is_empty())
}

// Seek directly to a small neighborhood without keeping a record or an
// offset for every entry. Segment starts are always indexed.
const INDEX_STRIDE: LogIndex = 256;

#[derive(Clone, Copy)]
struct Position {
    segment: u64,
    offset: u64,
}

pub struct SegmentedWal {
    _lock_file: File,
    directory: PathBuf,
    config: Config,
    active: ActiveSegment,
    last_index: LogIndex,
    durable_index: LogIndex,
    positions: BTreeMap<LogIndex, Position>,
    preparation: Option<JoinHandle<Result<PreparedSegment, Error>>>,
    write_buffer: Vec<u8>,
    batch_start: u64,
    batch_crc: u32,
    last_checkpoint_sync_ns: Option<u64>,
    poisoned: bool,
    stats: Stats,
}

impl SegmentedWal {
    /// Opens an existing WAL or creates its first preallocated segment.
    ///
    /// # Errors
    ///
    /// Returns an error when configuration is invalid, storage operations fail,
    /// or an existing segment fails format, checksum, or continuity validation.
    pub fn open(directory: impl AsRef<Path>, config: Config) -> Result<(Self, Vec<Entry>), Error> {
        let wal = Self::open_indexed(directory, config)?;
        let entries = wal.entries(1..wal.durable_index.saturating_add(1))?;
        Ok((wal, entries))
    }

    pub(crate) fn open_indexed(directory: impl AsRef<Path>, config: Config) -> Result<Self, Error> {
        let config = config.validate()?;
        let directory = directory.as_ref().to_path_buf();
        fs::create_dir_all(&directory)?;
        let lock_file = acquire_lock(&directory, "writer.lock")?;
        sync_directory(&directory)?;
        truncate::resume(&directory)?;

        let mut segment_paths = segment::committed(&directory)?;
        segment_paths.sort_by_key(|(id, _)| *id);
        let mut positions = BTreeMap::new();
        let mut last_index = 0;

        let active = if segment_paths.is_empty() {
            let prepared = segment::prepare(&directory, config.segment_bytes, 0)?;
            segment::activate(prepared, &directory, 1, config.segment_bytes)?.0
        } else {
            let mut last = None;
            for (position, (id, path)) in segment_paths.iter().enumerate() {
                let active = position + 1 == segment_paths.len();
                let (header, marks) = segment::recover(
                    path,
                    active,
                    |marks: &mut Vec<(LogIndex, Position)>, offset, entry| {
                        if entry.index.is_multiple_of(INDEX_STRIDE) {
                            marks.push((
                                entry.index,
                                Position {
                                    segment: *id,
                                    offset,
                                },
                            ));
                        }
                    },
                )?;
                validate_segment(path, header, *id, config.segment_bytes, last_index + 1)?;
                positions.extend(marks);
                positions.insert(
                    header.first_index,
                    Position {
                        segment: *id,
                        offset: SEGMENT_HEADER_BYTES,
                    },
                );
                last_index = header.durable_index;
                if active {
                    let mut file = segment::reopen(path)?;
                    segment::stabilize(&mut file, header)?;
                    last = Some(ActiveSegment {
                        id: header.id,
                        first_index: header.first_index,
                        file,
                        write_offset: header.write_offset,
                        generation: header.generation,
                    });
                }
            }
            last.ok_or_else(|| {
                Error::corruption(&directory, 0, "no active segment after recovery")
            })?
        };

        positions.insert(
            active.first_index,
            Position {
                segment: active.id,
                offset: SEGMENT_HEADER_BYTES,
            },
        );
        let mut wal = Self {
            _lock_file: lock_file,
            directory,
            config,
            batch_start: active.write_offset,
            active,
            last_index,
            durable_index: last_index,
            positions,
            preparation: None,
            write_buffer: Vec::new(),
            batch_crc: 0,
            last_checkpoint_sync_ns: None,
            poisoned: false,
            stats: Stats::default(),
        };
        wal.maybe_prepare_next();
        Ok(wal)
    }

    pub(crate) fn entries(&self, range: Range<LogIndex>) -> Result<Vec<Entry>, Error> {
        let mut entries = Vec::new();
        self.visit_entries(range, |_, _, entry| entries.push(entry))?;
        Ok(entries)
    }

    fn visit_entries(
        &self,
        range: Range<LogIndex>,
        mut visit: impl FnMut(u64, u64, Entry),
    ) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        if range.start == 0 || range.start > range.end || range.end - 1 > self.last_index {
            return Err(Error::InvalidRange {
                start: range.start,
                end: range.end,
                last_index: self.last_index,
            });
        }
        if range.is_empty() {
            return Ok(());
        }
        let (&first, &start) = self
            .positions
            .range(..=range.start)
            .next_back()
            .expect("first WAL segment is indexed");
        let mut index = first;
        let mut offset = start.offset;
        for id in start.segment..=self.active.id {
            let path = segment::path(&self.directory, id);
            let mut file = File::open(&path)?;
            let limit = if id == self.active.id {
                self.active.write_offset
            } else {
                segment::read_header(&mut file, &path)?.write_offset
            };
            file.seek(SeekFrom::Start(offset))?;
            let mut reader = BufReader::new(file);
            while offset < limit && index < range.end {
                let (entry, _, end) = segment::read_record(&mut reader, &path, offset, limit)?;
                if entry.index != index {
                    return Err(Error::corruption(
                        &path,
                        offset,
                        "record index is not contiguous",
                    ));
                }
                if index >= range.start {
                    visit(id, offset, entry);
                }
                index += 1;
                offset = end;
            }
            if index == range.end {
                return Ok(());
            }
            offset = SEGMENT_HEADER_BYTES;
        }
        Err(Error::corruption(
            &self.directory,
            0,
            "WAL range ended early",
        ))
    }

    #[must_use]
    pub fn last_index(&self) -> LogIndex {
        self.last_index
    }

    #[must_use]
    pub fn durable_index(&self) -> LogIndex {
        self.durable_index
    }

    #[must_use]
    pub fn stats(&self) -> Stats {
        self.stats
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

    pub(crate) fn append_prepared(&mut self, batch: &PreparedLog) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        let Some(first) = batch.entries().first() else {
            return Ok(());
        };
        let expected = self.last_index + 1;
        if first.index != expected {
            return Err(Error::NonContiguous {
                expected,
                actual: first.index,
            });
        }
        let written = batch.records.len() as u64;
        if written > self.config.segment_bytes - self.active.write_offset {
            // Rotation must checkpoint only the records in each segment.
            return self.append_batch(batch.entries());
        }
        if let Err(error) = self.active.write_records(&batch.records) {
            self.poisoned = true;
            return Err(error.into());
        }
        self.batch_crc = crc32c_append(self.batch_crc, &batch.checksums);
        self.record_append(written, batch.entries());
        Ok(())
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
        let mut cut = None;
        self.visit_entries(
            entry.index..entry.index.saturating_add(1),
            |segment, offset, _| {
                cut = Some(Position { segment, offset });
            },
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
        self.positions.split_off(&entry.index);
        self.positions.insert(entry.index, cut);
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
            self.record_append(written, &entries[position..position + accepted]);
            position += accepted;
            bytes -= written;
        }
        Ok(())
    }

    fn record_append(&mut self, bytes: u64, entries: &[Entry]) {
        let mut offset = self.active.write_offset;
        for entry in entries {
            if entry.index.is_multiple_of(INDEX_STRIDE) {
                self.positions.insert(
                    entry.index,
                    Position {
                        segment: self.active.id,
                        offset,
                    },
                );
            }
            offset += u64::from(record_len(entry).expect("validated WAL record length"));
        }
        self.active.write_offset += bytes;
        self.last_index += entries.len() as u64;
        self.stats.appended_entries += entries.len() as u64;
        self.stats.appended_bytes += bytes;
        self.maybe_prepare_next();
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
        let started = Instant::now();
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
        let (active, activation_sync_ns) = segment::activate(
            prepared,
            &self.directory,
            first_index,
            self.config.segment_bytes,
        )?;
        self.active = active;
        self.positions.insert(
            first_index,
            Position {
                segment: self.active.id,
                offset: self.active.write_offset,
            },
        );
        self.batch_start = self.active.write_offset;
        self.batch_crc = 0;
        self.record_fdatasync(activation_sync_ns);
        self.stats.rotations += 1;
        let elapsed = duration_ns(started);
        self.stats.rotation_total_ns = self.stats.rotation_total_ns.saturating_add(elapsed);
        self.stats.rotation_max_ns = self.stats.rotation_max_ns.max(elapsed);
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
        self.record_fdatasync(sync_ns);
        self.active.generation = header.generation;
        self.durable_index = self.last_index;
        self.batch_start = self.active.write_offset;
        self.batch_crc = 0;
        self.stats.syncs += 1;
        self.last_checkpoint_sync_ns = Some(sync_ns);
        Ok(())
    }

    fn record_fdatasync(&mut self, elapsed_ns: u64) {
        self.stats.fdatasyncs += 1;
        self.stats.fdatasync_total_ns = self.stats.fdatasync_total_ns.saturating_add(elapsed_ns);
        self.stats.fdatasync_max_ns = self.stats.fdatasync_max_ns.max(elapsed_ns);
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
    fn one_sync_checkpoint_recovers_only_a_complete_verified_batch() {
        for written in 0_u8..8 {
            let dir = tempdir().unwrap();
            let prefix = [entry(1, 1)];
            let batch = [entry(2, 1), entry(3, 1)];
            let (mut wal, _) = SegmentedWal::open(dir.path(), config()).unwrap();
            wal.append_batch(&prefix).unwrap();
            wal.sync().unwrap();
            assert_eq!(wal.stats().fdatasyncs, 1);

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

            let (mut wal, recovered) = SegmentedWal::open(dir.path(), config()).unwrap();
            if written == 7 {
                assert_eq!(recovered, [&prefix[..], &batch[..]].concat());
            } else {
                assert_eq!(recovered, prefix);
                // Reuse the offsets after fallback, then confirm the old
                // unpublished tail is absent on the next restart.
                wal.append_batch(&[entry(2, 2)]).unwrap();
                wal.sync().unwrap();
                drop(wal);
                let (_, recovered) = SegmentedWal::open(dir.path(), config()).unwrap();
                assert_eq!(recovered, [entry(1, 1), entry(2, 2)]);
            }
        }
    }

    #[test]
    fn a_torn_replacement_cannot_republish_valid_records_from_the_old_suffix() {
        let dir = tempdir().unwrap();
        let old = [entry(1, 1), entry(2, 1)];
        let (mut wal, _) = SegmentedWal::open(dir.path(), config()).unwrap();
        wal.append_batch(&old).unwrap();
        wal.sync().unwrap();
        drop(wal);

        let offset = format::SEGMENT_HEADER_BYTES + u64::from(record_len(&old[0]).unwrap());
        let cut = truncate::plan(dir.path(), 0, offset, 1).unwrap();
        truncate::publish(dir.path(), cut).unwrap();
        let (mut wal, recovered) = SegmentedWal::open(dir.path(), config()).unwrap();
        assert_eq!(recovered, old[..1]);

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

        let (mut wal, recovered) = SegmentedWal::open(dir.path(), config()).unwrap();
        assert_eq!(recovered, old[..1]);
        wal.append_batch(std::slice::from_ref(&replacement))
            .unwrap();
        wal.sync().unwrap();
        drop(wal);
        let (_, recovered) = SegmentedWal::open(dir.path(), config()).unwrap();
        assert_eq!(recovered, [old[0].clone(), replacement]);
    }
}
