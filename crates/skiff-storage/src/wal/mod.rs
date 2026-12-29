pub(crate) mod format;
pub(crate) mod history;
mod root;
mod segment;
mod truncate;

pub use format::wal_record_bytes;

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::thread::{self, JoinHandle};

use crc32c::crc32c_append;
use skiff_core::{Entry, HardState, LogIndex, LogPosition, RecoveryScan};

use crate::fs::{lock_directory, sync_with_timing};
use crate::{Config, Error, PreparedSnapshot, snapshot};

use format::{Record, SEGMENT_HEADER_BYTES, SegmentHeader, encode_record, record_len};
use history::{INDEX_STRIDE, Index, Position, Reader};
use root::Root;
use segment::{ActiveSegment, PreparedSegment};

pub(crate) type ScannedLog = (RecoveryScan, Option<Entry>);

/// Which WAL entries remain visible after a snapshot is selected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotLog {
    /// Keep all entries for replay and follower repair.
    Full = 0,
    /// Keep entries after a matching durable anchor.
    Suffix = 1,
    /// Start a new WAL with no physical record for the snapshot anchor.
    Empty = 2,
}

pub struct SegmentedWal {
    _lock_file: Arc<File>,
    directory: PathBuf,
    config: Config,
    active: ActiveSegment,
    root: Root,
    last_index: LogIndex,
    durable_index: LogIndex,
    index: Arc<RwLock<Index>>,
    rewrites: Arc<RwLock<()>>,
    preparation: Option<JoinHandle<Result<PreparedSegment, Error>>>,
    write_buffer: Vec<u8>,
    append_marks: Vec<(LogIndex, Position)>,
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
        let directory = directory.as_ref();
        fs::create_dir_all(directory)?;
        let lock = lock_directory(directory)?;
        Ok(Self::open_scanned(directory, config, lock, None, false, |_, _| Ok(()))?.0)
    }

    pub(crate) fn open_scanned<T>(
        directory: &Path,
        config: Config,
        lock_file: Arc<File>,
        hard_state: Option<HardState>,
        require_root: bool,
        validate: impl FnOnce(&Self, Option<ScannedLog>) -> Result<T, Error>,
    ) -> Result<(Self, T), Error> {
        let config = config.validate()?;
        let directory = directory.to_path_buf();
        let discovered = segment::committed(&directory)?;
        if require_root && discovered.is_empty() {
            return Err(Error::MissingWalSegments { directory });
        }
        let mut root = Root::read(&directory, require_root)?;
        if let Some(snapshot) = root.and_then(Root::floor) {
            File::open(snapshot::image_path(&directory, snapshot.index))?;
        }
        truncate::resume(&directory, root.as_mut(), &discovered)?;
        let segment_paths = if let Some(selected) = root {
            let start = discovered.partition_point(|(id, _)| *id < selected.first);
            let end = discovered.partition_point(|(id, _)| *id <= selected.active);
            let segment_paths = &discovered[start..end];
            if segment_paths.last().map(|(id, _)| *id) != Some(selected.active) {
                return Err(Error::corruption(
                    &directory,
                    0,
                    "WAL root's active segment is missing",
                ));
            }
            if segment_paths.first().map(|(id, _)| *id) != Some(selected.first) {
                return Err(Error::corruption(
                    &directory,
                    0,
                    "WAL root's first segment is missing",
                ));
            }
            segment_paths
        } else {
            &discovered
        };
        let (active, index, scanned) = recover_index(
            &directory,
            config,
            segment_paths,
            root.unwrap_or_default(),
            hard_state,
        )?;
        if root.is_none() && (active.id != 0 || active.generation != 0 || index.last != 0) {
            return Err(Error::corruption(
                &directory,
                0,
                "WAL contains entries without a published root",
            ));
        }
        let last_index = index.last;
        let mut wal = Self {
            _lock_file: lock_file,
            directory,
            config,
            batch_start: active.write_offset,
            active,
            root: root.unwrap_or_default(),
            last_index,
            durable_index: last_index,
            index: Arc::new(RwLock::new(index)),
            rewrites: Arc::new(RwLock::new(())),
            preparation: None,
            write_buffer: Vec::new(),
            append_marks: Vec::new(),
            batch_crc: 0,
            last_checkpoint_sync_ns: None,
            poisoned: false,
        };
        let validated = validate(&wal, scanned)?;
        if !segment_paths.is_empty() {
            segment::stabilize(&mut wal.active.file, wal.active.generation)?;
        }
        if root.is_none() {
            wal.root.publish(&wal.directory)?;
        }
        if let Some(floor) = wal.root.floor() {
            let images = snapshot::obsolete_images(&wal.directory, floor.index)?;
            if !images.is_empty()
                || discovered
                    .first()
                    .is_some_and(|(id, _)| *id < wal.root.first)
            {
                // Validate the selected image before deleting anything left
                // behind by an interrupted activation.
                snapshot::restore(&wal.directory, floor, |reader| {
                    io::copy(reader, &mut io::sink())
                })?;
                segment::reclaim_prefix(&wal.directory, &discovered, wal.root.first)?;
                snapshot::reclaim_images(&wal.directory, images)?;
            }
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
        let plan = self
            .index
            .read()
            .map_err(|_| Error::Poisoned)?
            .plan(range)?;
        if let Some(plan) = plan {
            plan.visit(&self.directory, |_, record, buffer| {
                entries.push(record.take_entry(buffer));
            })?;
        }
        Ok(entries)
    }

    pub(crate) fn reader(&self) -> Reader {
        Reader::new(
            self.directory.clone(),
            Arc::clone(&self.index),
            Arc::clone(&self.rewrites),
        )
    }

    fn lookup<T>(
        &self,
        index: LogIndex,
        mut select: impl FnMut(Position, Record) -> T,
    ) -> Result<Option<T>, Error> {
        let indexed = self.index.read().map_err(|_| Error::Poisoned)?;
        if !(indexed.first..=indexed.last).contains(&index) {
            return Ok(None);
        }
        let plan = indexed.plan(index..index + 1)?.expect("single entry range");
        drop(indexed);
        let mut result = None;
        plan.visit(&self.directory, |position, record, _| {
            result = Some(select(position, record));
        })?;
        Ok(result)
    }

    #[must_use]
    pub fn last_index(&self) -> LogIndex {
        self.last_index
    }

    #[must_use]
    pub fn durable_index(&self) -> LogIndex {
        self.durable_index
    }

    pub(crate) fn directory(&self) -> &Path {
        &self.directory
    }

    pub(crate) fn snapshot_position(&self) -> std::io::Result<Option<LogPosition>> {
        if self.poisoned {
            return Err(std::io::Error::other(Error::Poisoned));
        }
        Ok(self.root.snapshot_position())
    }

    pub(crate) fn select_snapshot(
        &mut self,
        prepared: PreparedSnapshot,
        log: SnapshotLog,
    ) -> Result<LogPosition, Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        let position = prepared.position();
        let previous = self.root.snapshot_position();
        let floor = self.root.floor();
        if previous == Some(position)
            && (log == SnapshotLog::Full || log == SnapshotLog::Suffix && floor.is_some())
        {
            return Ok(position);
        }
        if log == SnapshotLog::Full
            && let Some(floor) = floor
        {
            return Err(Error::CompactedLog(floor));
        }
        if position.index == 0
            || position.index == LogIndex::MAX
            || position.term == 0
            || previous.is_some_and(|previous| {
                position.index < previous.index
                    || position.term < previous.term
                    || (position.index == previous.index
                        && (log == SnapshotLog::Empty || position != previous))
            })
        {
            return Err(Error::InvalidSnapshotPosition(position));
        }
        let anchor_segment = if log == SnapshotLog::Empty {
            None
        } else {
            if position.index > self.durable_index {
                return Err(Error::InvalidSnapshotPosition(position));
            }
            let anchor = self.lookup(position.index, |location, record| {
                (location.segment, record.term)
            })?;
            let Some((id, term)) = anchor else {
                return Err(Error::InvalidSnapshotPosition(position));
            };
            if position.term != term {
                return Err(Error::InvalidSnapshotPosition(position));
            }
            Some(id)
        };
        let result = if log == SnapshotLog::Full {
            let next = Root {
                snapshot: Some((position, log)),
                ..self.root
            };
            select_image(&self.directory, &mut self.root, prepared, next).map(|()| {
                if let Some(previous) = previous {
                    let _ = fs::remove_file(snapshot::image_path(&self.directory, previous.index));
                }
            })
        } else {
            self.compact_snapshot(prepared, anchor_segment)
        };
        if result.is_err() {
            self.poisoned = true;
        }
        result.map(|()| position)
    }

    fn compact_snapshot(
        &mut self,
        prepared: PreparedSnapshot,
        anchor_segment: Option<u64>,
    ) -> Result<(), Error> {
        let position = prepared.position();
        let first_index = position.index + 1;
        let segments = segment::committed(&self.directory)?;
        let mut next = Root { ..self.root };
        let fresh = if let Some(id) = anchor_segment {
            next.first = id;
            next.snapshot = Some((position, SnapshotLog::Suffix));
            None
        } else {
            let id = segments
                .last()
                .map_or(self.root.active, |(id, _)| *id)
                .max(self.root.active)
                .checked_add(1)
                .ok_or_else(|| {
                    Error::corruption(&self.directory, 0, "segment IDs are exhausted")
                })?;
            if let Some(preparation) = self.preparation.take()
                && let Ok(Ok(prepared)) = preparation.join()
            {
                prepared.discard()?;
            }
            let prepared = segment::prepare(&self.directory, self.config.segment_bytes, id)?;
            let active = segment::activate(
                prepared,
                &self.directory,
                first_index,
                self.config.segment_bytes,
            )?;
            next.first = id;
            next.active = id;
            next.snapshot = Some((position, SnapshotLog::Empty));
            Some(active)
        };
        let first = if let Some(active) = &fresh {
            Position::segment_start(active.id, 0)
        } else if let Some(first) = self.lookup(first_index, |location, _| location)? {
            first
        } else {
            self.index.read().map_err(|_| Error::Poisoned)?.end
        };
        let stable_files = self.rewrites.write().map_err(|_| Error::Poisoned)?;
        select_image(&self.directory, &mut self.root, prepared, next)?;
        let mut indexed = self.index.write().map_err(|_| Error::Poisoned)?;
        if let Some(active) = fresh {
            self.active = active;
            self.batch_start = self.active.write_offset;
            self.batch_crc = 0;
            self.last_index = position.index;
            self.durable_index = position.index;
            indexed.last = position.index;
            indexed.end = first;
            indexed.positions.clear();
        } else {
            indexed.positions = indexed.positions.split_off(&first_index);
        }
        indexed.first = first_index;
        indexed.positions.insert(first_index, first);
        indexed.revision += 1;
        drop(indexed);
        segment::reclaim_prefix(&self.directory, &segments, next.first)?;
        drop(stable_files);
        let images = snapshot::obsolete_images(&self.directory, position.index)?;
        snapshot::reclaim_images(&self.directory, images)?;
        Ok(())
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
            || self
                .root
                .snapshot_position()
                .is_some_and(|snapshot| entry.index <= snapshot.index)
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
        let cut = self
            .lookup(entry.index, |position, _| position)?
            .expect("replacement index is present");
        let rewrites = Arc::clone(&self.rewrites);
        let _stable_files = rewrites.write().map_err(|_| Error::Poisoned)?;
        let header = truncate::plan(&self.directory, cut.segment, cut.offset, entry.index - 1)?;
        let file = truncate::publish(&self.directory, header, &mut self.root)?;
        let mut indexed = self.index.write().map_err(|_| Error::Poisoned)?;
        self.active = ActiveSegment::new(file, header);
        self.batch_start = header.write_offset;
        self.batch_crc = 0;
        self.last_index = header.durable_index;
        self.durable_index = header.durable_index;
        indexed.positions.split_off(&entry.index);
        if entry.index == indexed.first || cut.offset == SEGMENT_HEADER_BYTES {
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
        let mut pending = entries;
        while let Some(first) = pending.first() {
            let available = self.config.segment_bytes - self.active.write_offset;
            self.write_buffer.clear();
            self.append_marks.clear();
            self.write_buffer.reserve(
                usize::try_from(available.min(bytes))
                    .map_err(|_| Error::RecordTooLarge { index: first.index })?,
            );
            let mut end = Position {
                segment: self.active.id,
                offset: self.active.write_offset,
                bytes_before: 0,
            };
            let mut accepted = 0;
            for entry in pending {
                let length = record_len(entry).expect("validated WAL record length");
                if self.write_buffer.len() as u64 + u64::from(length) > available {
                    break;
                }
                if entry.index.is_multiple_of(INDEX_STRIDE) {
                    self.append_marks.push((entry.index, end));
                }
                let checksum = encode_record(entry, length, &mut self.write_buffer);
                self.batch_crc = crc32c_append(self.batch_crc, &checksum.to_be_bytes());
                end.advance(u64::from(length), entry.replication_bytes());
                accepted += 1;
            }

            if accepted == 0 {
                self.rotate(first.index)?;
                continue;
            }

            self.active.write_records(&self.write_buffer)?;
            bytes -= self.write_buffer.len() as u64;
            self.active.write_offset = end.offset;
            self.last_index = pending[accepted - 1].index;
            pending = &pending[accepted..];
            let mut index = self.index.write().map_err(|_| Error::Poisoned)?;
            let base = index.end.bytes_before;
            for (entry, mut mark) in self.append_marks.drain(..) {
                mark.bytes_before += base;
                index.positions.insert(entry, mark);
            }
            end.bytes_before += base;
            index.end = end;
            index.last = self.last_index;
            drop(index);
            self.maybe_prepare_next();
        }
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
        self.root.active = self.active.id;
        self.root.publish(&self.directory)?;
        let mut index = self.index.write().map_err(|_| Error::Poisoned)?;
        index.end = Position::segment_start(self.active.id, index.end.bytes_before);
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
        // Activation and the last successful checkpoint already persisted
        // this boundary. Rotation may reach here with no pending records.
        if self.active.write_offset == self.batch_start {
            return Ok(());
        }
        let header = self.next_checkpoint_header()?;
        segment::write_header(&self.active.file, header)?;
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

fn select_image(
    directory: &Path,
    current: &mut Root,
    prepared: PreparedSnapshot,
    next: Root,
) -> Result<(), Error> {
    // An already selected image stays reachable while retaining less of its WAL.
    if current.snapshot_position() != next.snapshot_position() {
        prepared.make_reachable(directory)?;
    }
    next.publish(directory)?;
    *current = next;
    Ok(())
}

fn recover_index(
    directory: &Path,
    config: Config,
    paths: &[(u64, PathBuf)],
    root: Root,
    hard_state: Option<HardState>,
) -> Result<(ActiveSegment, Index, Option<ScannedLog>), Error> {
    let floor = root.floor().unwrap_or_default();
    let mut scan = hard_state.map(|state| match root.snapshot {
        Some((position, SnapshotLog::Full)) => RecoveryScan::new(state).with_checkpoint(position),
        Some((position, _)) => RecoveryScan::from_snapshot(state, position, 0),
        None => RecoveryScan::new(state),
    });
    let anchor = root.snapshot.filter(|(_, log)| *log != SnapshotLog::Empty);
    let mut index = Index {
        positions: BTreeMap::new(),
        first: floor.index + 1,
        last: floor.index,
        revision: 0,
        end: Position::segment_start(root.first, 0),
    };
    if paths.is_empty() {
        let prepared = segment::prepare(directory, config.segment_bytes, 0)?;
        let active = segment::activate(prepared, directory, 1, config.segment_bytes)?;
        index.positions.insert(1, index.end);
        return Ok((active, index, scan.map(|scan| (scan, None))));
    }
    let mut tail = None;
    let mut tail_buffer = Vec::new();
    let mut buffer = Vec::new();
    let mut anchor_found = false;
    for (ordinal, (id, path)) in paths.iter().enumerate() {
        if id.checked_sub(root.first) != Some(ordinal as u64) {
            return Err(Error::corruption(path, 0, "segment IDs are not contiguous"));
        }
        let active = ordinal + 1 == paths.len();
        let straddles_floor = ordinal == 0 && matches!(anchor, Some((_, SnapshotLog::Suffix)));
        let base = index.end.bytes_before;
        let mut retry = false;
        let (header, candidate, record) = segment::recover(path, active, |file, header| {
            if std::mem::replace(&mut retry, true) {
                index.positions.split_off(&(index.last + 1));
            }
            let mut candidate = SegmentScan {
                raft: scan.clone(),
                end: Position {
                    segment: *id,
                    offset: header.write_offset,
                    bytes_before: base,
                },
                contains_anchor: false,
            };
            let record =
                segment::read_prefix(file, path, header, &mut buffer, |offset, record| {
                    candidate.record(path, offset, record, anchor.map(|(pos, _)| pos), &mut index)
                })?;
            Ok((header, candidate, record))
        })?;
        let expected = (!straddles_floor).then_some(index.last + 1);
        validate_segment(path, header, *id, config.segment_bytes, expected)?;
        if straddles_floor && !candidate.contains_anchor {
            return Err(Error::corruption(
                path,
                0,
                "first WAL segment lacks the retained anchor",
            ));
        }
        anchor_found |= candidate.contains_anchor;
        scan = candidate.raft;
        if scan.is_some()
            && let Some(record) = record.filter(|record| record.index > floor.index)
        {
            tail = Some(record);
            std::mem::swap(&mut tail_buffer, &mut buffer);
        }
        if !straddles_floor {
            index
                .positions
                .insert(header.first_index, Position::segment_start(*id, base));
        }
        index.last = header.durable_index;
        index.end = candidate.end;
        if active {
            if anchor.is_some() && !anchor_found {
                return Err(Error::corruption(
                    directory,
                    0,
                    "WAL root's snapshot anchor is not durable",
                ));
            }
            // Preserve a starting offset for an empty suffix and its first append.
            if index.last < index.first {
                index.positions.insert(index.first, index.end);
            }
            let active = ActiveSegment::new(segment::reopen(path)?, header);
            return Ok((
                active,
                index,
                scan.map(|scan| (scan, tail.map(|tail| tail.into_entry(tail_buffer)))),
            ));
        }
    }
    unreachable!("last segment is active");
}

struct SegmentScan {
    raft: Option<RecoveryScan>,
    end: Position,
    contains_anchor: bool,
}

impl SegmentScan {
    fn record(
        &mut self,
        path: &Path,
        offset: u64,
        record: &Record,
        snapshot: Option<LogPosition>,
        index: &mut Index,
    ) -> Result<(), Error> {
        self.contains_anchor |= snapshot
            .is_some_and(|position| record.index == position.index && record.term == position.term);
        // Hidden physical records are checked by the prefix scan, not indexed.
        if record.index < index.first {
            return Ok(());
        }
        if record.index == index.first || record.index.is_multiple_of(INDEX_STRIDE) {
            index
                .positions
                .insert(record.index, Position { offset, ..self.end });
        }
        self.end.bytes_before = self
            .end
            .bytes_before
            .checked_add(Entry::replication_bytes_for(record.command_len))
            .ok_or_else(|| Error::corruption(path, offset, "replication byte position overflow"))?;
        if let Some(scan) = &mut self.raft {
            scan.record(
                record.index,
                record.term,
                record.command_len,
                self.end.bytes_before,
            );
        }
        Ok(())
    }
}

fn validate_segment(
    path: &Path,
    header: SegmentHeader,
    id: u64,
    capacity: u64,
    expected_first: Option<LogIndex>,
) -> Result<(), Error> {
    let detail = if header.id != id {
        "segment ID does not match filename"
    } else if header.capacity != capacity {
        "segment capacity does not match configuration"
    } else if expected_first.is_some_and(|first| header.first_index != first) {
        "segment first index is not contiguous"
    } else {
        return Ok(());
    };
    Err(Error::corruption(path, 0, detail))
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
    use std::io::{Seek, SeekFrom, Write};

    use skiff_core::{LogHistory, Node};
    use tempfile::tempdir;

    use super::*;
    use crate::{FileStorage, SnapshotStager, Storage};
    use format::HEADER_SLOT_BYTES;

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

    #[test]
    fn a_cold_read_plan_survives_append_and_rotation() {
        let dir = tempdir().unwrap();
        let mut wal = SegmentedWal::open(dir.path(), config()).unwrap();
        let initial = entry(1, 1);
        wal.append_batch(std::slice::from_ref(&initial)).unwrap();
        let rewrites = Arc::clone(&wal.rewrites);
        let stable_files = rewrites.read().unwrap();
        let plan = wal.index.read().unwrap().plan(1..2).unwrap().unwrap();
        let initial_segment = wal.active.id;

        let (done, appended) = std::sync::mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(|| {
                let tail: Vec<_> = (2..=600).map(|index| entry(index, 1)).collect();
                wal.append_batch(&tail).unwrap();
                wal.sync().unwrap();
                assert!(wal.active.id > initial_segment);
                done.send(()).unwrap();
            });
            let finished = appended.recv_timeout(std::time::Duration::from_secs(5));
            if finished.is_ok() {
                let mut read = Vec::new();
                plan.visit(dir.path(), |_, record, buffer| {
                    read.push(record.take_entry(buffer));
                })
                .unwrap();
                assert_eq!(read, [initial]);
            }
            drop(stable_files);
            finished.unwrap();
        });
    }

    fn publish_retained_fixture(
        directory: &Path,
        last: LogIndex,
        floor_index: LogIndex,
        first_segment: u64,
    ) -> Vec<Entry> {
        let entries: Vec<_> = (1..=last)
            .map(|index| Entry {
                index,
                term: 1,
                command: vec![42; 3000].into(),
            })
            .collect();
        let floor = LogPosition {
            index: floor_index,
            term: 1,
        };
        let mut storage = FileStorage::open(directory, config()).unwrap();
        storage
            .persist_hard_state(HardState {
                current_term: 2,
                voted_for: None,
            })
            .unwrap();
        storage.append_log(&entries).unwrap();
        storage.sync_log().unwrap();
        let stager = storage.snapshot_stager().unwrap();
        storage
            .select_snapshot(stager.stage(floor, |_| Ok(())).unwrap(), SnapshotLog::Full)
            .unwrap();
        assert_eq!(storage.durable_index(), last);
        assert_eq!(storage.entries(1..last + 1).unwrap(), entries);
        drop(stager);
        drop(storage);

        let (storage, node) = FileStorage::open_node(directory, config(), 1, [2]).unwrap();
        assert_eq!(node.commit_index(), floor.index);
        assert_eq!(storage.durable_index(), last);
        assert_eq!(storage.entries(1..last + 1).unwrap(), entries);
        drop(storage);

        // Simulate the writer selecting the segment containing the anchor.
        let root = Root::read(directory, true).unwrap().unwrap();
        Root {
            first: first_segment,
            snapshot: Some((floor, SnapshotLog::Suffix)),
            ..root
        }
        .publish(directory)
        .unwrap();
        entries
    }

    #[test]
    fn recovers_anchor_only_and_appends_at_the_retained_floor() {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let entries = publish_retained_fixture(path, 2, 2, 0);

        let (mut storage, node) = FileStorage::open_node(path, config(), 1, [2]).unwrap();
        assert_eq!(node.durable_index(), 2);
        assert_eq!(node.commit_index(), 2);
        assert_eq!(node.log(), []);
        let (restored, ()) = storage.restore_snapshot(|_| Ok(())).unwrap().unwrap();
        assert_eq!(restored, entries[1].position());
        assert_eq!(node.retained_floor(), restored);
        assert_eq!(storage.entries(3..3).unwrap(), [] as [Entry; 0]);
        assert!(matches!(
            storage.entries(2..3),
            Err(Error::InvalidRange { .. })
        ));
        let appended = [entry(3, 2), entry(4, 2)];
        storage.append_log(&appended).unwrap();
        assert_eq!(storage.sync_log().unwrap(), 4);
        assert_eq!(storage.entries(3..5).unwrap(), appended);
        drop(storage);

        let (storage, node) = FileStorage::open_node(path, config(), 1, [2]).unwrap();
        assert_eq!(node.log(), &appended[1..]);
        assert_eq!(storage.entries(3..5).unwrap(), appended);
    }

    #[test]
    fn activation_keeps_the_straddling_segment_and_live_byte_coordinates() {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let mut storage = FileStorage::open(path, config()).unwrap();
        storage
            .persist_hard_state(HardState {
                current_term: 2,
                voted_for: Some(1),
            })
            .unwrap();
        let entries: Vec<_> = (1..=12)
            .map(|index| Entry {
                index,
                term: 1,
                command: vec![42; 3000].into(),
            })
            .collect();
        storage.append_log(&entries).unwrap();
        storage.sync_log().unwrap();
        drop(storage);

        let mut wal = SegmentedWal::open(path, config()).unwrap();
        let stager = SnapshotStager::new(path.to_path_buf(), Arc::new(File::open(path).unwrap()));
        let reader = wal.reader();
        let tail_before = reader.metadata(12, 12).unwrap();
        let position = entries[5].position();
        assert_eq!(
            wal.select_snapshot(
                stager.stage(position, |_| Ok(())).unwrap(),
                SnapshotLog::Suffix
            )
            .unwrap(),
            position
        );
        assert!(!segment::path(path, 0).exists());
        assert!(segment::path(path, 1).exists());
        assert!(reader.read(6, 12).is_err());
        assert_eq!(reader.metadata(12, 12).unwrap(), tail_before);
        assert_eq!(wal.entries(7..13).unwrap(), entries[6..]);
        assert_eq!(wal.durable_index(), 12);
        drop(wal);

        let (storage, node) = FileStorage::open_node(path, config(), 1, [2]).unwrap();
        assert_eq!(node.commit_index(), 6);
        assert_eq!(node.durable_index(), 12);
        assert_eq!(storage.entries(7..13).unwrap(), entries[6..]);
    }

    #[test]
    fn drop_activation_does_not_reclaim_or_select_new_files_before_root_publication() {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let mut storage = FileStorage::open(path, config()).unwrap();
        let hard_state = HardState {
            current_term: 2,
            voted_for: Some(1),
        };
        storage.persist_hard_state(hard_state).unwrap();
        let old = [entry(1, 1), entry(2, 1)];
        storage.append_log(&old).unwrap();
        storage.sync_log().unwrap();
        let position = LogPosition { index: 8, term: 2 };
        let stager = storage.snapshot_stager().unwrap();
        let blocked = path.join("wal.root.prep");
        fs::create_dir(&blocked).unwrap();
        let prepared = stager.stage(position, |_| Ok(())).unwrap();
        assert!(
            storage
                .select_snapshot(prepared, SnapshotLog::Empty)
                .is_err()
        );
        assert!(matches!(storage.sync_log(), Err(Error::Poisoned)));
        assert!(segment::path(path, 0).exists());
        assert!(segment::path(path, 1).exists());
        assert_eq!(Root::read(path, true).unwrap(), Some(Root::default()));
        drop(stager);
        drop(storage);
        fs::remove_dir(blocked).unwrap();

        let mut storage = FileStorage::open(path, config()).unwrap();
        assert_eq!(storage.durable_index(), old.len() as u64);
        assert_eq!(
            storage.entries(1..storage.durable_index() + 1).unwrap(),
            old
        );
        assert!(storage.restore_snapshot(|_| Ok(())).unwrap().is_none());
        // Discard both the durable old log and a conflicting unsynced append.
        storage.append_log(&[entry(3, 1)]).unwrap();
        let stager = storage.snapshot_stager().unwrap();
        let prepared = stager.stage(position, |_| Ok(())).unwrap();
        assert!(matches!(
            storage.select_snapshot(prepared, SnapshotLog::Suffix),
            Err(Error::InvalidSnapshotPosition(invalid)) if invalid == position
        ));
        let prepared = stager.stage(position, |_| Ok(())).unwrap();
        assert_eq!(
            storage
                .select_snapshot(prepared, SnapshotLog::Empty)
                .unwrap(),
            position
        );
        assert!(!segment::path(path, 0).exists());
        assert!(!segment::path(path, 1).exists());
        assert!(segment::path(path, 2).exists());
        assert!(matches!(
            storage.entries(2..3),
            Err(Error::InvalidRange { .. })
        ));
        assert_eq!(storage.sync_log().unwrap(), 8);
        let suffix = [entry(9, 2), entry(10, 2)];
        storage.append_log(&suffix).unwrap();
        storage.sync_log().unwrap();
        drop(stager);
        drop(storage);

        // Simulate an old segment left on disk by a crash before reclamation.
        let old_segment = segment::path(path, 0);
        let old_image = snapshot::image_path(path, 1);
        fs::write(&old_segment, b"obsolete segment").unwrap();
        fs::write(&old_image, b"obsolete image").unwrap();
        let selected_image = snapshot::image_path(path, position.index);
        let valid = fs::read(&selected_image).unwrap();
        let mut corrupt = valid.clone();
        *corrupt.last_mut().unwrap() ^= 1;
        fs::write(&selected_image, corrupt).unwrap();
        assert!(FileStorage::open_node(path, config(), 1, [2]).is_err());
        assert!(old_segment.exists());
        assert!(old_image.exists());
        fs::write(selected_image, valid).unwrap();
        let (mut storage, node) = FileStorage::open_node(path, config(), 1, [2]).unwrap();
        assert!(!old_segment.exists());
        assert!(!old_image.exists());
        assert_eq!(node.commit_index(), 8);
        assert_eq!(node.retained_floor(), position);
        assert_eq!(node.durable_index(), 10);
        assert_eq!(storage.entries(9..11).unwrap(), suffix);
        let same_vote = HardState {
            voted_for: Some(2),
            ..hard_state
        };
        assert!(storage.persist_hard_state(same_vote).is_err());
    }

    #[test]
    fn recovers_straddling_suffix_and_can_cut_its_first_entry() {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let entries = publish_retained_fixture(path, 10, 6, 1);
        // Old files may still be present when recovery selects the new root.
        let old_segment = segment::path(path, 0);
        fs::write(&old_segment, b"outside selected range").unwrap();

        let mut wal = SegmentedWal::open(path, config()).unwrap();
        assert_eq!(wal.entries(7..11).unwrap(), entries[6..]);
        let reader = wal.reader();
        assert!(reader.read(6, 10).is_err());
        assert!(reader.window_bounds(5, 10, 0).is_err());
        assert_eq!(
            reader.metadata(7, 10).unwrap(),
            (entries[6].term, entries[6].replication_bytes())
        );
        assert_eq!(reader.read(9, 10).unwrap().entry, entries[8]);
        assert_eq!(reader.take_read_stats().pages_loaded, 1);
        assert!(matches!(
            wal.replace_suffix(&entry(6, 2)),
            Err(Error::InvalidSuffixReplacement(6))
        ));
        let replacement = entry(7, 2);
        wal.replace_suffix(&replacement).unwrap();
        assert_eq!(
            reader.metadata(7, 7).unwrap(),
            (replacement.term, replacement.replication_bytes())
        );
        assert_eq!(reader.read(7, 7).unwrap().entry, replacement);
        assert_eq!(reader.take_read_stats().pages_loaded, 1);
        assert_eq!(
            wal.entries(7..8).unwrap(),
            std::slice::from_ref(&replacement)
        );
        assert!(!segment::path(path, 2).exists());
        assert!(!old_segment.exists());
        drop(wal);

        let (mut storage, node) = FileStorage::open_node(path, config(), 1, [2]).unwrap();
        assert_eq!(node.commit_index(), 6);
        assert_eq!(node.log(), std::slice::from_ref(&replacement));
        let stager = storage.snapshot_stager().unwrap();
        assert!(matches!(
            storage.select_snapshot(stager.stage(replacement.position(), |_| Ok(())).unwrap(), SnapshotLog::Full),
            Err(Error::CompactedLog(position)) if position == entries[5].position()
        ));
        let (restored, ()) = storage.restore_snapshot(|_| Ok(())).unwrap().unwrap();
        assert_eq!(restored, entries[5].position());
    }

    #[test]
    fn selected_straddling_segment_is_required_and_its_hidden_records_are_checked() {
        let dir = tempdir().unwrap();
        let path = dir.path();
        publish_retained_fixture(path, 10, 6, 1);
        let first = segment::path(path, 1);
        let mut file = segment::reopen(&first).unwrap();
        file.seek(SeekFrom::Start(SEGMENT_HEADER_BYTES + 32))
            .unwrap();
        file.write_all(&[0]).unwrap();
        file.sync_all().unwrap();
        drop(file);
        assert!(matches!(
            SegmentedWal::open(path, config()),
            Err(Error::Corruption {
                detail: "bad record checksum",
                ..
            })
        ));
        fs::remove_file(first).unwrap();
        assert!(matches!(
            SegmentedWal::open(path, config()),
            Err(Error::Corruption {
                detail: "WAL root's first segment is missing",
                ..
            })
        ));
    }

    // Materialize a crash image in which the new header reached storage.
    // The test controls which bytes of the batch reached storage with it.
    fn persist_image_header(wal: &mut SegmentedWal, header: SegmentHeader) {
        segment::write_header(&wal.active.file, header).unwrap();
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
        let hard_state = HardState {
            current_term: 1,
            voted_for: None,
        };
        let (wal, scanned) = SegmentedWal::open_scanned(
            dir.path(),
            config(),
            lock_directory(dir.path()).unwrap(),
            Some(hard_state),
            false,
            |_, scanned| Ok(scanned),
        )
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
    fn recovery_ignores_an_unselected_rotated_segment() {
        let dir = tempdir().unwrap();
        let config = config();
        let mut wal = SegmentedWal::open(dir.path(), config).unwrap();
        wal.append_batch(&[entry(1, 1)]).unwrap();
        wal.sync().unwrap();
        drop(wal);

        let prepared = segment::prepare(dir.path(), config.segment_bytes, 1).unwrap();
        drop(segment::activate(prepared, dir.path(), 2, config.segment_bytes).unwrap());
        assert_eq!(Root::read(dir.path(), true).unwrap(), Some(Root::default()));

        let mut wal = SegmentedWal::open(dir.path(), config).unwrap();
        assert_eq!(wal.durable_index(), 1);
        assert_eq!(wal.active.id, 0);
        assert_eq!(Root::read(dir.path(), true).unwrap(), Some(Root::default()));
        wal.rotate(2).unwrap();
        assert_eq!(Root::read(dir.path(), true).unwrap().unwrap().active, 1);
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
            let generation = wal.active.generation;
            assert_eq!(wal.sync().unwrap(), prefix[0].index);
            assert_eq!(wal.active.generation, generation);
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
        let mut root = Root::read(dir.path(), true).unwrap().unwrap();
        truncate::publish(dir.path(), cut, &mut root).unwrap();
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
