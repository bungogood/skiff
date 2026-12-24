mod block;
pub(crate) mod format;
pub(crate) mod history;
mod prepared;
mod segment;
mod truncate;

pub use format::wal_record_bytes;
pub use prepared::PreparedLog;

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use crc32c::crc32c_append;
use skiff_core::{Entry, LogIndex};

use crate::fs::{acquire_lock, duration_ns, sync_directory, sync_with_timing};
use crate::{Config, Error, Stats, WalCompression};

use format::{
    HEADER_SLOT_BYTES, SEGMENT_HEADER_BYTES, SegmentHeader, encode_header_slot, encode_record,
    record_len,
};
use history::{INDEX_STRIDE, Index, Position, Reader};
use segment::{ActiveSegment, PreparedSegment};

pub(crate) fn has_committed_segments(directory: &Path) -> Result<bool, Error> {
    Ok(!segment::committed(directory)?.is_empty())
}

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
    blocks: Option<BlockBuffers>,
    batch_start: u64,
    batch_crc: u32,
    last_checkpoint_sync_ns: Option<u64>,
    poisoned: bool,
    stats: Stats,
}

#[derive(Default)]
struct BlockBuffers {
    plain: Vec<u8>,
    scratch: block::CompressionScratch,
    marks: Vec<(LogIndex, u64, u64)>,
}

impl SegmentedWal {
    /// Opens an existing WAL or creates its first preallocated segment.
    ///
    /// # Errors
    ///
    /// Returns an error when configuration is invalid, storage operations fail,
    /// or an existing segment fails format, checksum, or continuity validation.
    pub fn open(directory: impl AsRef<Path>, config: Config) -> Result<(Self, Vec<Entry>), Error> {
        let wal = Self::open_indexed(directory, config, WalCompression::Off)?;
        let entries = wal.entries(1..wal.durable_index.saturating_add(1))?;
        Ok((wal, entries))
    }

    pub(crate) fn open_indexed(
        directory: impl AsRef<Path>,
        config: Config,
        compression: WalCompression,
    ) -> Result<Self, Error> {
        let config = config.validate()?;
        let directory = directory.as_ref().to_path_buf();
        fs::create_dir_all(&directory)?;
        let lock_file = acquire_lock(&directory, "writer.lock")?;
        sync_directory(&directory)?;
        truncate::resume(&directory)?;

        let mut segment_paths = segment::committed(&directory)?;
        segment_paths.sort_by_key(|(id, _)| *id);
        let blocks = compression == WalCompression::Lz4;
        let (active, index) = recover_index(&directory, config, &segment_paths, blocks)?;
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
            blocks: blocks.then(BlockBuffers::default),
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
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        self.index.read().map_err(|_| Error::Poisoned)?.visit(
            &self.directory,
            range,
            |_, _, entry| entries.push(entry),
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
        if self.blocks.is_some() {
            for entry in batch.entries() {
                self.checked_record_len(entry)?;
            }
            let result = self.append_blocks(batch.entries(), Some(batch));
            self.poisoned = result.is_err();
            return result;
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
        self.record_append(written, batch.entries())?;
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
        let mut indexed = self.index.write().map_err(|_| Error::Poisoned)?;
        let mut cut = None;
        indexed.visit(
            &self.directory,
            entry.index..entry.index.saturating_add(1),
            |position, block, _| cut = Some((position, block)),
        )?;
        let (mut cut, block) = cut.expect("replacement index is present");
        let offset = if block.prefix_entries == 0 {
            cut.offset
        } else {
            block.end
        };
        let header = truncate::plan(&self.directory, cut.segment, offset, entry.index - 1)?;
        let file = if block.prefix_entries == 0 {
            truncate::publish(&self.directory, header)?
        } else {
            truncate::publish_block_cut(&self.directory, header, cut.offset, block.prefix_entries)?
        };
        cut.offset = offset;
        self.active = ActiveSegment {
            blocks: header.blocks,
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
        indexed.active_blocks = header.blocks;
        indexed.last = self.last_index;
        indexed.revision += 1;
        drop(indexed);
        self.append_validated(std::slice::from_ref(entry), u64::from(length))?;
        self.sync()?;
        Ok(())
    }

    fn append_validated(&mut self, entries: &[Entry], mut bytes: u64) -> Result<(), Error> {
        if self.blocks.is_some() {
            return self.append_blocks(entries, None);
        }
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

    fn append_blocks(
        &mut self,
        entries: &[Entry],
        prepared: Option<&PreparedLog>,
    ) -> Result<(), Error> {
        let mut next = 0;
        let mut plain_offset = 0;
        while next < entries.len() {
            if !self.active.blocks {
                self.rotate(entries[next].index)?;
            }
            let available = self.config.segment_bytes - self.active.write_offset;
            let buffers = self.blocks.as_mut().expect("compression enabled");
            self.write_buffer.clear();
            buffers.marks.clear();
            let start = next;
            let mut logical_bytes = 0;
            while next < entries.len() {
                let index = entries[next].index;
                let stride_left = usize::try_from(INDEX_STRIDE - index % INDEX_STRIDE)
                    .expect("bounded index stride");
                let block_start = next;
                let output_offset = self.write_buffer.len() as u64;
                let room = available - output_offset;
                buffers.plain.clear();
                let mut batch_logical_bytes = 0;
                let mut plain_len = 0_usize;
                for entry in entries[next..].iter().take(stride_left) {
                    let length = record_len(entry).expect("validated record");
                    let Some(bytes) = plain_len.checked_add(length as usize) else {
                        break;
                    };
                    if bytes as u64 > room
                        || (next != block_start && bytes > block::MAX_EXPANDED_BYTES)
                    {
                        break;
                    }
                    if prepared.is_none() {
                        let checksum = encode_record(entry, length, &mut buffers.plain);
                        self.batch_crc = crc32c_append(self.batch_crc, &checksum.to_be_bytes());
                    }
                    plain_len = bytes;
                    batch_logical_bytes += entry.replication_bytes();
                    next += 1;
                }
                if next == block_start {
                    break;
                }
                if index.is_multiple_of(INDEX_STRIDE) {
                    buffers.marks.push((index, output_offset, logical_bytes));
                }
                let plain = if let Some(batch) = prepared {
                    let checksum_bytes = size_of::<u32>();
                    self.batch_crc = crc32c_append(
                        self.batch_crc,
                        &batch.checksums[block_start * checksum_bytes..next * checksum_bytes],
                    );
                    let start = plain_offset;
                    plain_offset += plain_len;
                    &batch.records[start..plain_offset]
                } else {
                    &buffers.plain
                };
                block::append(
                    plain,
                    u32::try_from(next - block_start).expect("bounded block"),
                    &mut self.write_buffer,
                    &mut buffers.scratch,
                );
                logical_bytes += batch_logical_bytes;
            }
            if next == start {
                self.rotate(entries[next].index)?;
                continue;
            }
            self.active.write_records(&self.write_buffer)?;
            let written = self.write_buffer.len() as u64;
            let mut index = self.index.write().map_err(|_| Error::Poisoned)?;
            let position = index.end;
            for &(log_index, offset, bytes_before) in &buffers.marks {
                index.positions.insert(
                    log_index,
                    Position {
                        segment: position.segment,
                        offset: position.offset + offset,
                        bytes_before: position.bytes_before + bytes_before,
                    },
                );
            }
            index.end.offset += written;
            index.end.bytes_before += logical_bytes;
            self.active.write_offset += written;
            self.last_index += (next - start) as u64;
            self.stats.appended_entries += (next - start) as u64;
            self.stats.appended_bytes += written;
            index.last = self.last_index;
            drop(index);
            self.maybe_prepare_next();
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
        self.stats.appended_entries += entries.len() as u64;
        self.stats.appended_bytes += bytes;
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
            self.blocks.is_some(),
        )?;
        self.active = active;
        let mut index = self.index.write().map_err(|_| Error::Poisoned)?;
        index.end.segment = self.active.id;
        index.end.offset = self.active.write_offset;
        index.active_blocks = self.active.blocks;
        let end = index.end;
        index.positions.insert(first_index, end);
        drop(index);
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
            blocks: self.active.blocks,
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

fn recover_index(
    directory: &Path,
    config: Config,
    paths: &[(u64, PathBuf)],
    blocks: bool,
) -> Result<(ActiveSegment, Index), Error> {
    let mut index = Index {
        positions: BTreeMap::new(),
        last: 0,
        revision: 0,
        active_blocks: blocks,
        end: Position {
            segment: 0,
            offset: SEGMENT_HEADER_BYTES,
            bytes_before: 0,
        },
    };
    if paths.is_empty() {
        let prepared = segment::prepare(directory, config.segment_bytes, 0)?;
        let (active, _) = segment::activate(prepared, directory, 1, config.segment_bytes, blocks)?;
        index.positions.insert(1, index.end);
        return Ok((active, index));
    }
    for (position, (id, path)) in paths.iter().enumerate() {
        let active = position + 1 == paths.len();
        let base = index.end.bytes_before;
        let (header, (marks, bytes)) = segment::recover(
            path,
            active,
            |(marks, bytes): &mut (Vec<(LogIndex, Position)>, u64), offset, entry| {
                if entry.index.is_multiple_of(INDEX_STRIDE) {
                    marks.push((
                        entry.index,
                        Position {
                            segment: *id,
                            offset,
                            bytes_before: base + *bytes,
                        },
                    ));
                }
                *bytes += entry.replication_bytes();
            },
        )?;
        validate_segment(path, header, *id, config.segment_bytes, index.last + 1)?;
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
            bytes_before: base + bytes,
        };
        if active {
            index.active_blocks = header.blocks;
            let mut file = segment::reopen(path)?;
            segment::stabilize(&mut file, header)?;
            let active = ActiveSegment {
                blocks: header.blocks,
                id: header.id,
                first_index: header.first_index,
                file,
                write_offset: header.write_offset,
                generation: header.generation,
            };
            return Ok((active, index));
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
    fn mixed_segments_keep_indexed_history_and_nominal_replication_offsets() {
        let directory = tempdir().unwrap();
        let config = Config {
            segment_bytes: 8 * 1024,
            ..config()
        };
        let entries: Vec<_> = (1..=1_500).map(|index| entry(index, 1)).collect();
        {
            let (mut wal, _) = SegmentedWal::open(directory.path(), config).unwrap();
            wal.append_batch(&entries[..41]).unwrap();
            wal.sync().unwrap();
        }
        {
            let mut wal =
                SegmentedWal::open_indexed(directory.path(), config, WalCompression::Lz4).unwrap();
            let mut prepared = PreparedLog::default();
            for entry in &entries[41..] {
                prepared.push(entry.clone()).unwrap();
            }
            wal.append_prepared(&prepared).unwrap();
            assert!(wal.stats().rotations > 1);
            assert!(wal.stats().appended_bytes < 1459 * 64 / 2);
            assert_eq!(wal.entries(253..519).unwrap(), entries[252..518]);
            let reader = wal.reader();
            let last = skiff_core::LogHistory::read(&reader, 1_499, 1_500).unwrap();
            assert_eq!(last.entry, entries[1498]);
            assert_eq!(
                last.byte_end,
                entries[..1499].iter().map(Entry::replication_bytes).sum()
            );
            wal.sync().unwrap();
        }
        let (mut wal, recovered) = SegmentedWal::open(directory.path(), config).unwrap();
        assert_eq!(recovered, entries);
        let replacement = entry(764, 2);
        wal.replace_suffix(&replacement).unwrap();
        drop(wal);
        let (_, recovered) = SegmentedWal::open(directory.path(), config).unwrap();
        assert_eq!(recovered, [&entries[..763], &[replacement]].concat());
    }

    #[test]
    fn incompressible_blocks_keep_the_plain_record_encoding() {
        const COMMAND_BYTES: usize = 32 * 1024;
        let directory = tempdir().unwrap();
        let config = Config {
            segment_bytes: 256 * 1024,
            ..Config::default()
        };
        let mut random = 17_u64;
        let entries: Vec<_> = (1..=4)
            .map(|index| {
                let mut command = Vec::with_capacity(COMMAND_BYTES);
                for _ in 0..COMMAND_BYTES / size_of::<u64>() {
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    command.extend_from_slice(&random.to_le_bytes());
                }
                Entry {
                    index,
                    term: 1,
                    command: command.into(),
                }
            })
            .collect();
        let mut wal =
            SegmentedWal::open_indexed(directory.path(), config, WalCompression::Lz4).unwrap();
        wal.append_batch(&entries).unwrap();
        assert_eq!(
            wal.stats().appended_bytes,
            4 * u64::from(wal_record_bytes(COMMAND_BYTES).unwrap())
        );
        wal.sync().unwrap();
        drop(wal);
        let (_, recovered) = SegmentedWal::open(directory.path(), config).unwrap();
        assert_eq!(recovered, entries);
    }

    #[test]
    fn compressed_checkpoint_recovers_previous_prefix_if_header_or_payload_is_torn() {
        for corrupt_at in [None, Some(8), Some(block::HEADER_BYTES as u64)] {
            let directory = tempdir().unwrap();
            let config = config();
            let mut wal =
                SegmentedWal::open_indexed(directory.path(), config, WalCompression::Lz4).unwrap();
            let entries: Vec<_> = (1..=100).map(|index| entry(index, 1)).collect();
            wal.append_batch(&entries[..10]).unwrap();
            assert_eq!(wal.sync().unwrap(), 10);
            wal.append_batch(&entries[10..]).unwrap();
            let checkpoint = wal.next_checkpoint_header().unwrap();
            if let Some(at) = corrupt_at {
                wal.active
                    .file
                    .seek(SeekFrom::Start(checkpoint.batch_start + at))
                    .unwrap();
                wal.active.file.write_all(&[0xff]).unwrap();
            }
            persist_image_header(&mut wal, checkpoint);
            drop(wal);

            let mut wal =
                SegmentedWal::open_indexed(directory.path(), config, WalCompression::Lz4).unwrap();
            let expected = if corrupt_at.is_none() { 100 } else { 10 };
            assert_eq!(wal.durable_index(), expected);
            assert_eq!(
                wal.entries(1..expected.saturating_add(1)).unwrap(),
                entries[..usize::try_from(expected).unwrap()]
            );
            wal.append_batch(&[entry(expected + 1, 2)]).unwrap();
            assert_eq!(wal.sync().unwrap(), expected + 1);
        }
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
