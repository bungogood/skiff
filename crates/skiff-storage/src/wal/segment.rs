use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use crc32c::crc32c_append;
use skiff_core::{Entry, LogIndex};

use crate::Error;
use crate::fs::{preallocate, sync_directory, sync_with_timing};

use super::format::{
    HEADER_SLOT_BYTES, MIN_RECORD_BYTES, SEGMENT_HEADER_BYTES, SEGMENT_HEADER_LEN, SegmentHeader,
    decode_record, decode_record_len, decode_segment_header, decode_segment_headers,
    encode_header_slot,
};
use super::{block, history::INDEX_STRIDE};

pub(super) struct ActiveSegment {
    pub(super) blocks: bool,
    pub(super) id: u64,
    pub(super) first_index: LogIndex,
    pub(super) file: File,
    pub(super) write_offset: u64,
    pub(super) generation: u64,
}

impl ActiveSegment {
    pub(super) fn write_records(&mut self, records: &[u8]) -> std::io::Result<()> {
        self.file.seek(SeekFrom::Start(self.write_offset))?;
        self.file.write_all(records)
    }
}

pub(super) struct PreparedSegment {
    id: u64,
    file: File,
    path: PathBuf,
}

impl PreparedSegment {
    pub(super) fn discard(self) -> Result<(), Error> {
        fs::remove_file(self.path)?;
        Ok(())
    }
}

pub(super) fn prepare(directory: &Path, capacity: u64, id: u64) -> Result<PreparedSegment, Error> {
    let path = directory.join(format!("segment-{id:020}.prep"));
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(&path)?;
    preallocate(&file, capacity)?;
    sync_directory(directory)?;
    Ok(PreparedSegment { id, file, path })
}

pub(super) fn activate(
    mut prepared: PreparedSegment,
    directory: &Path,
    first_index: LogIndex,
    capacity: u64,
    blocks: bool,
) -> Result<(ActiveSegment, u64), Error> {
    let header = encode_header_slot(SegmentHeader {
        blocks,
        id: prepared.id,
        first_index,
        capacity,
        durable_index: first_index - 1,
        write_offset: SEGMENT_HEADER_BYTES,
        generation: 0,
        batch_start: SEGMENT_HEADER_BYTES,
        batch_crc: 0,
    });
    prepared.file.seek(SeekFrom::Start(0))?;
    prepared.file.write_all(&header)?;
    let sync_ns = sync_with_timing(&prepared.file)?;
    let path = path(directory, prepared.id);
    fs::rename(&prepared.path, &path)?;
    sync_directory(directory)?;
    Ok((
        ActiveSegment {
            blocks,
            id: prepared.id,
            first_index,
            file: prepared.file,
            write_offset: SEGMENT_HEADER_BYTES,
            generation: 0,
        },
        sync_ns,
    ))
}

pub(super) fn recover<T: Default>(
    path: &Path,
    active: bool,
    visit: impl Fn(&mut T, u64, &Entry),
) -> Result<(SegmentHeader, T), Error> {
    let mut file = std::io::BufReader::new(File::open(path)?);
    let mut bytes = [0; SEGMENT_HEADER_LEN];
    file.read_exact(&mut bytes)?;
    let (latest, previous) = decode_segment_headers(path, &bytes)?;
    let mut scan = |header| {
        let mut state = T::default();
        read_prefix(&mut file, path, header, |offset, entry| {
            visit(&mut state, offset, entry);
        })?;
        Ok((header, state))
    };
    let error = match scan(latest) {
        Ok(recovered) => return Ok(recovered),
        Err(error) => error,
    };
    if let Error::Corruption { .. } = error
        && active
        && let Some(previous) = previous
        && previous.generation.checked_add(1) == Some(latest.generation)
        && previous.id == latest.id
        && previous.first_index == latest.first_index
        && previous.capacity == latest.capacity
        && previous.blocks == latest.blocks
        && previous.write_offset == latest.batch_start
        && previous.durable_index < latest.durable_index
    {
        // The header and its new bytes were submitted to the same sync.
        // Only a verified previous boundary can replace a torn candidate.
        return scan(previous);
    }
    Err(error)
}

fn read_prefix(
    file: &mut std::io::BufReader<File>,
    path: &Path,
    header: SegmentHeader,
    mut visit: impl FnMut(u64, &Entry),
) -> Result<(), Error> {
    if header.first_index == 0
        || header.write_offset < SEGMENT_HEADER_BYTES
        || header.write_offset > header.capacity
        || header.write_offset > file.get_ref().metadata()?.len()
    {
        return Err(Error::corruption(
            path,
            0,
            "durable write offset is out of bounds",
        ));
    }
    if !(SEGMENT_HEADER_BYTES..=header.write_offset).contains(&header.batch_start) {
        return Err(Error::corruption(
            path,
            0,
            "checkpoint batch start is out of bounds",
        ));
    }
    let mut offset = SEGMENT_HEADER_BYTES;
    let mut batch_crc = 0;
    let mut expected = header.first_index;
    file.seek(SeekFrom::Start(offset))?;
    let mut reader = RecordReader::default();

    while offset < header.write_offset {
        let record = reader.read(file, path, offset, header.write_offset, header.blocks)?;
        if offset >= header.batch_start {
            batch_crc = crc32c_append(batch_crc, &record.checksum.to_be_bytes());
        } else if record.block.end > header.batch_start {
            return Err(Error::corruption(
                path,
                offset,
                "checkpoint splits a record",
            ));
        }
        if record.entry.index != expected {
            return Err(Error::corruption(
                path,
                offset,
                "record index is not contiguous",
            ));
        }
        if expected.is_multiple_of(INDEX_STRIDE) && record.block.prefix_entries != 0 {
            return Err(Error::corruption(
                path,
                offset,
                "LZ4 block crosses a WAL index boundary",
            ));
        }
        visit(offset, &record.entry);
        expected = expected
            .checked_add(1)
            .ok_or_else(|| Error::corruption(path, offset, "record index is exhausted"))?;
        offset = record.next;
    }
    let recovered_index = expected - 1;
    if offset != header.write_offset || recovered_index != header.durable_index {
        return Err(Error::corruption(
            path,
            offset,
            "durable header does not match record prefix",
        ));
    }
    if batch_crc != header.batch_crc {
        return Err(Error::corruption(
            path,
            header.batch_start,
            "checkpoint batch checksum mismatch",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) struct BlockPosition {
    pub end: u64,
    pub prefix_entries: u32,
}

pub(super) struct Record {
    pub entry: Entry,
    checksum: u32,
    pub block: BlockPosition,
    pub next: u64,
}

#[derive(Default)]
pub(super) struct RecordReader {
    plain: Bytes,
    end: u64,
    remaining: u32,
    prefix_entries: u32,
}

impl RecordReader {
    pub fn read(
        &mut self,
        file: &mut impl Read,
        path: &Path,
        offset: u64,
        limit: u64,
        blocks: bool,
    ) -> Result<Record, Error> {
        if self.remaining == 0 {
            let mut prefix = [0; 8];
            file.read_exact(&mut prefix)?;
            if blocks && &prefix[..4] == block::MAGIC {
                let mut bytes = [0; block::HEADER_BYTES];
                bytes[..8].copy_from_slice(&prefix);
                file.read_exact(&mut bytes[8..])?;
                let header = block::Header::decode(path, offset, &bytes)?;
                self.end = header.end(offset, limit, path)?;
                self.plain = block::read(file, path, offset, &header)?;
                self.remaining = header.entries;
                self.prefix_entries = 0;
            } else {
                let total = record_length(prefix, path, offset)?;
                let end = offset
                    .checked_add(total as u64)
                    .filter(|&end| end <= limit)
                    .ok_or_else(|| {
                        Error::corruption(path, offset, "record exceeds segment prefix")
                    })?;
                let mut record = vec![0; total];
                record[..8].copy_from_slice(&prefix);
                file.read_exact(&mut record[8..])?;
                let (entry, checksum) = decode_record(path, offset, record.into())?;
                return Ok(Record {
                    entry,
                    checksum,
                    block: BlockPosition {
                        end,
                        prefix_entries: 0,
                    },
                    next: end,
                });
            }
        }

        let prefix = self
            .plain
            .get(..8)
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| {
                Error::corruption(path, offset, "LZ4 block ends before record prefix")
            })?;
        let total = record_length(prefix, path, offset)?;
        if total > self.plain.len() {
            return Err(Error::corruption(path, offset, "record exceeds LZ4 block"));
        }
        let (entry, checksum) = decode_record(path, offset, self.plain.split_to(total))?;
        let block = BlockPosition {
            end: self.end,
            prefix_entries: self.prefix_entries,
        };
        self.prefix_entries += 1;
        self.remaining -= 1;
        let next = if self.remaining == 0 {
            // A suffix cut may leave unreferenced records in the physical block.
            self.plain = Bytes::new();
            self.end
        } else {
            offset
        };
        Ok(Record {
            entry,
            checksum,
            block,
            next,
        })
    }
}

fn record_length(prefix: [u8; 8], path: &Path, offset: u64) -> Result<usize, Error> {
    let total = decode_record_len(prefix)
        .ok_or_else(|| Error::corruption(path, offset, "bad record magic"))?;
    if total < MIN_RECORD_BYTES || !total.is_multiple_of(8) {
        return Err(Error::corruption(path, offset, "invalid record length"));
    }
    Ok(total)
}

pub(super) fn stabilize(file: &mut File, recovered: SegmentHeader) -> Result<(), Error> {
    // A process restart can see dirty kernel pages. Sync the chosen prefix
    // before invalidating the other slot, which may be the only stable one.
    file.sync_data()?;
    // Do not leave a discarded checkpoint available when reusing its offsets.
    let other_slot = (1 - recovered.generation % 2) * HEADER_SLOT_BYTES as u64;
    file.seek(SeekFrom::Start(other_slot))?;
    file.write_all(&[0; HEADER_SLOT_BYTES])?;
    file.sync_data()?;
    Ok(())
}

pub(super) fn path(directory: &Path, id: u64) -> PathBuf {
    directory.join(format!("segment-{id:020}.wal"))
}

pub(super) fn read_header(file: &mut File, path: &Path) -> Result<SegmentHeader, Error> {
    let mut bytes = [0_u8; SEGMENT_HEADER_LEN];
    file.read_exact(&mut bytes)?;
    decode_segment_header(path, &bytes)
}

pub(super) fn committed(directory: &Path) -> Result<Vec<(u64, PathBuf)>, Error> {
    let mut segments = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        let Some(id) = name
            .strip_prefix("segment-")
            .and_then(|name| name.strip_suffix(".wal"))
            .and_then(|id| id.parse().ok())
        else {
            continue;
        };
        segments.push((id, path));
    }
    Ok(segments)
}

pub(super) fn reopen(path: &Path) -> Result<File, Error> {
    Ok(OpenOptions::new().read(true).write(true).open(path)?)
}
