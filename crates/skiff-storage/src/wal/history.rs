use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, Seek, SeekFrom};
use std::ops::Bound::{Excluded, Included};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use skiff_core::{Entry, HistoryEntry, HistoryReadStats, LogHistory, LogIndex, Term};

use super::{SEGMENT_HEADER_BYTES, format::Record, segment};
use crate::Error;

pub(super) const INDEX_STRIDE: LogIndex = 256;

#[derive(Clone, Copy, Debug)]
pub(super) struct Position {
    pub segment: u64,
    pub offset: u64,
    pub bytes_before: u64,
}

impl Position {
    pub fn segment_start(segment: u64, bytes_before: u64) -> Self {
        Self {
            segment,
            offset: SEGMENT_HEADER_BYTES,
            bytes_before,
        }
    }

    pub fn advance(&mut self, record_bytes: u64, replication_bytes: u64) {
        self.offset += record_bytes;
        self.bytes_before += replication_bytes;
    }
}

#[derive(Debug)]
pub(super) struct Index {
    pub positions: BTreeMap<LogIndex, Position>,
    pub first: LogIndex,
    pub last: LogIndex,
    pub end: Position,
    pub revision: u64,
}

impl Index {
    pub(super) fn plan(&self, range: Range<LogIndex>) -> Result<Option<ReadPlan>, Error> {
        if range.start < self.first || range.start > range.end || range.end - 1 > self.last {
            return Err(Error::InvalidRange {
                start: range.start,
                end: range.end,
                last_index: self.last,
            });
        }
        if range.is_empty() {
            return Ok(None);
        }
        let (&first, &start) = self
            .positions
            .range(..=range.start)
            .next_back()
            .expect("first WAL segment is indexed");
        Ok(Some(ReadPlan {
            first,
            start,
            end: self.end,
            range,
        }))
    }
}

pub(super) struct ReadPlan {
    first: LogIndex,
    start: Position,
    end: Position,
    range: Range<LogIndex>,
}

impl ReadPlan {
    pub(super) fn entries(self, directory: &Path) -> Result<(u64, Vec<Entry>), Error> {
        let mut entries = Vec::new();
        let mut first_byte_end = 0;
        self.visit(directory, |position, record, buffer| {
            if entries.is_empty() {
                first_byte_end =
                    position.bytes_before + Entry::replication_bytes_for(record.command_len);
            }
            entries.push(record.take_entry(buffer));
        })?;
        Ok((first_byte_end, entries))
    }

    pub(super) fn visit(
        self,
        directory: &Path,
        mut visit: impl FnMut(Position, Record, &mut Vec<u8>),
    ) -> Result<(), Error> {
        let Self {
            first,
            start,
            end,
            range,
        } = self;
        let mut index = first;
        let mut position = start;
        let mut buffer = Vec::new();
        while position.segment <= end.segment {
            let path = segment::path(directory, position.segment);
            let mut file = File::open(&path)?;
            let limit = if position.segment == end.segment {
                end.offset
            } else {
                segment::read_header(&mut file, &path)?.write_offset
            };
            file.seek(SeekFrom::Start(position.offset))?;
            let mut reader = BufReader::new(file);
            while position.offset < limit && index < range.end {
                let record =
                    segment::read_record(&mut reader, &path, position.offset, limit, &mut buffer)?;
                if record.index != index {
                    return Err(Error::corruption(
                        &path,
                        position.offset,
                        "record index is not contiguous",
                    ));
                }
                let mut next = position;
                next.advance(
                    buffer.len() as u64,
                    Entry::replication_bytes_for(record.command_len),
                );
                if index >= range.start {
                    visit(position, record, &mut buffer);
                }
                index += 1;
                position = next;
            }
            if index == range.end {
                return Ok(());
            }
            position.offset = SEGMENT_HEADER_BYTES;
            position.segment += 1;
        }
        Err(Error::corruption(directory, 0, "WAL range ended early"))
    }
}

/// Reads bounded pages of WAL history while the writer appends to the tail.
#[derive(Debug)]
pub(crate) struct Reader {
    directory: PathBuf,
    index: Arc<RwLock<Index>>,
    rewrites: Arc<RwLock<()>>,
    page: RefCell<(u64, Vec<HistoryEntry>)>,
    read_stats: Cell<HistoryReadStats>,
}

impl Reader {
    pub(super) fn new(
        directory: PathBuf,
        index: Arc<RwLock<Index>>,
        rewrites: Arc<RwLock<()>>,
    ) -> Self {
        Self {
            directory,
            index,
            rewrites,
            page: RefCell::default(),
            read_stats: Cell::default(),
        }
    }

    pub(crate) fn entries(&self, range: Range<LogIndex>) -> Result<(u64, Vec<Entry>), Error> {
        let _stable_files = self.rewrites.read().map_err(|_| Error::Poisoned)?;
        let plan = self
            .index
            .read()
            .map_err(|_| Error::Poisoned)?
            .plan(range)?;
        plan.map_or_else(|| Ok((0, Vec::new())), |plan| plan.entries(&self.directory))
    }

    fn with_entry<T>(
        &self,
        index: LogIndex,
        through: LogIndex,
        select: impl FnOnce(&HistoryEntry) -> T,
    ) -> Result<T, String> {
        // Keep segment files stable without freezing the append index.
        // Rewrites take the same locks in this order.
        let _stable_files = self
            .rewrites
            .read()
            .map_err(|_| Error::Poisoned.to_string())?;
        let indexed = self.index.read().map_err(|_| Error::Poisoned.to_string())?;
        if index < indexed.first || index > through.min(indexed.last) {
            return Err(format!("missing WAL entry {index}"));
        }
        let mut cache = self.page.borrow_mut();
        let (revision, page) = &mut *cache;
        if *revision == indexed.revision
            && let Some(entry) = page
                .first()
                .and_then(|first| index.checked_sub(first.entry.index))
                .and_then(|offset| usize::try_from(offset).ok())
                .and_then(|offset| page.get(offset))
        {
            return Ok(select(entry));
        }
        let boundary = index / INDEX_STRIDE * INDEX_STRIDE;
        let start = boundary.max(indexed.first);
        let end = boundary
            .max(1)
            .saturating_add(INDEX_STRIDE)
            .min(through.min(indexed.last).saturating_add(1));
        let scan = indexed
            .plan(start..end)
            .map_err(|error| error.to_string())?
            .expect("page contains the requested index");
        *revision = indexed.revision;
        drop(indexed);
        page.clear();
        let started = Instant::now();
        let loaded = scan.visit(&self.directory, |position, record, buffer| {
            let byte_end = position.bytes_before + Entry::replication_bytes_for(record.command_len);
            page.push(HistoryEntry {
                entry: record.take_entry(buffer),
                byte_end,
            });
        });
        let mut stats = self.read_stats.get();
        stats.pages_loaded = stats.pages_loaded.saturating_add(1);
        stats.load_nanoseconds = stats
            .load_nanoseconds
            .saturating_add(crate::fs::duration_ns(started));
        self.read_stats.set(stats);
        if let Err(error) = loaded {
            page.clear();
            return Err(error.to_string());
        }
        usize::try_from(index - start)
            .ok()
            .and_then(|offset| page.get(offset))
            .map(select)
            .ok_or_else(|| format!("missing WAL entry {index}"))
    }
}

impl LogHistory for Reader {
    fn window_bounds(
        &self,
        after: LogIndex,
        through: LogIndex,
        byte_end: u64,
    ) -> Result<(LogIndex, LogIndex), String> {
        let _stable_files = self
            .rewrites
            .read()
            .map_err(|_| Error::Poisoned.to_string())?;
        let indexed = self.index.read().map_err(|_| Error::Poisoned.to_string())?;
        if after < indexed.first - 1 {
            return Err(format!(
                "WAL window starts before retained history at {after}"
            ));
        }
        if after >= through {
            return Ok((after, through));
        }
        let mut lower = after;
        // A sparse position describes bytes *before* that entry.
        for (&next, position) in indexed
            .positions
            .range((Excluded(after + 1), Included(through)))
        {
            let boundary = next - 1;
            if position.bytes_before > byte_end {
                return Ok((lower, boundary));
            }
            lower = boundary;
        }
        Ok((lower, through))
    }

    fn read(&self, index: LogIndex, through: LogIndex) -> Result<HistoryEntry, String> {
        self.with_entry(index, through, HistoryEntry::clone)
    }

    fn metadata(&self, index: LogIndex, through: LogIndex) -> Result<(Term, u64), String> {
        self.with_entry(index, through, |entry| (entry.entry.term, entry.byte_end))
    }

    fn take_read_stats(&self) -> HistoryReadStats {
        self.read_stats.take()
    }
}
