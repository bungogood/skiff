use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, Seek, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use skiff_core::{Entry, HistoryEntry, HistoryReadStats, LogHistory, LogIndex};

use super::{SEGMENT_HEADER_BYTES, segment};
use crate::Error;

pub(super) const INDEX_STRIDE: LogIndex = 256;

#[derive(Clone, Copy, Debug)]
pub(super) struct Position {
    pub segment: u64,
    pub offset: u64,
    pub bytes_before: u64,
}

#[derive(Debug)]
pub(super) struct Index {
    pub positions: BTreeMap<LogIndex, Position>,
    pub last: LogIndex,
    pub end: Position,
    pub active_blocks: bool,
    pub revision: u64,
}

impl Index {
    pub fn visit(
        &self,
        directory: &Path,
        range: Range<LogIndex>,
        mut visit: impl FnMut(Position, segment::BlockPosition, Entry),
    ) -> Result<(), Error> {
        if range.start == 0 || range.start > range.end || range.end - 1 > self.last {
            return Err(Error::InvalidRange {
                start: range.start,
                end: range.end,
                last_index: self.last,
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
        let mut position = start;
        while position.segment <= self.end.segment {
            let path = segment::path(directory, position.segment);
            let mut file = File::open(&path)?;
            let (limit, blocks) = if position.segment == self.end.segment {
                (self.end.offset, self.active_blocks)
            } else {
                let header = segment::read_header(&mut file, &path)?;
                (header.write_offset, header.blocks)
            };
            file.seek(SeekFrom::Start(position.offset))?;
            let mut reader = BufReader::new(file);
            let mut records = segment::RecordReader::default();
            while position.offset < limit && index < range.end {
                let record = records.read(&mut reader, &path, position.offset, limit, blocks)?;
                let entry = record.entry;
                if entry.index != index {
                    return Err(Error::corruption(
                        &path,
                        position.offset,
                        "record index is not contiguous",
                    ));
                }
                let bytes = entry.replication_bytes();
                if index >= range.start {
                    visit(position, record.block, entry);
                }
                index += 1;
                position.offset = record.next;
                position.bytes_before += bytes;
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
    page: RefCell<(u64, Vec<HistoryEntry>)>,
    read_stats: Cell<HistoryReadStats>,
}

impl Reader {
    pub(super) fn new(directory: PathBuf, index: Arc<RwLock<Index>>) -> Self {
        Self {
            directory,
            index,
            page: RefCell::default(),
            read_stats: Cell::default(),
        }
    }
}

impl LogHistory for Reader {
    fn read(&self, index: LogIndex, through: LogIndex) -> Result<HistoryEntry, String> {
        let indexed = self.index.read().map_err(|_| Error::Poisoned.to_string())?;
        let mut cache = self.page.borrow_mut();
        let (revision, page) = &mut *cache;
        if *revision != indexed.revision {
            page.clear();
            *revision = indexed.revision;
        }
        if let Some(entry) = page
            .first()
            .and_then(|first| index.checked_sub(first.entry.index))
            .and_then(|offset| usize::try_from(offset).ok())
            .and_then(|offset| page.get(offset))
        {
            return Ok(entry.clone());
        }
        let start = (index / INDEX_STRIDE * INDEX_STRIDE).max(1);
        let end = start
            .saturating_add(INDEX_STRIDE)
            .min(through.min(indexed.last).saturating_add(1));
        page.clear();
        let started = Instant::now();
        let loaded = indexed.visit(&self.directory, start..end, |position, _, entry| {
            let byte_end = position.bytes_before + entry.replication_bytes();
            page.push(HistoryEntry { entry, byte_end });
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
            .cloned()
            .ok_or_else(|| format!("missing WAL entry {index}"))
    }

    fn take_read_stats(&self) -> HistoryReadStats {
        self.read_stats.take()
    }
}
