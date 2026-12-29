use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crc32c::crc32c_append;
use skiff_core::LogIndex;

use crate::Error;
use crate::fs::{preallocate, sync_directory};

use super::format::{
    HEADER_SLOT_BYTES, MIN_RECORD_BYTES, Record, SEGMENT_HEADER_BYTES, SEGMENT_HEADER_LEN,
    SegmentHeader, decode_record, decode_record_len, decode_segment_header, decode_segment_headers,
    encode_header_slot,
};

pub(super) struct ActiveSegment {
    pub(super) id: u64,
    pub(super) first_index: LogIndex,
    pub(super) file: File,
    pub(super) write_offset: u64,
    pub(super) generation: u64,
}

impl ActiveSegment {
    pub(super) fn new(file: File, header: SegmentHeader) -> Self {
        Self {
            file,
            id: header.id,
            first_index: header.first_index,
            write_offset: header.write_offset,
            generation: header.generation,
        }
    }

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
) -> Result<ActiveSegment, Error> {
    let header = SegmentHeader {
        id: prepared.id,
        first_index,
        capacity,
        durable_index: first_index - 1,
        write_offset: SEGMENT_HEADER_BYTES,
        generation: 0,
        batch_start: SEGMENT_HEADER_BYTES,
        batch_crc: 0,
    };
    write_header(&mut prepared.file, header)?;
    prepared.file.sync_data()?;
    let path = path(directory, prepared.id);
    fs::rename(&prepared.path, &path)?;
    sync_directory(directory)?;
    Ok(ActiveSegment::new(prepared.file, header))
}

pub(super) fn write_header(file: &mut File, header: SegmentHeader) -> std::io::Result<()> {
    file.seek(SeekFrom::Start(
        header.generation % 2 * HEADER_SLOT_BYTES as u64,
    ))?;
    file.write_all(&encode_header_slot(header))
}

pub(super) fn recover<T>(
    path: &Path,
    active: bool,
    mut scan: impl FnMut(&mut BufReader<File>, SegmentHeader) -> Result<T, Error>,
) -> Result<T, Error> {
    let mut file = BufReader::new(File::open(path)?);
    let mut bytes = [0; SEGMENT_HEADER_LEN];
    file.read_exact(&mut bytes)?;
    let (latest, previous) = decode_segment_headers(path, &bytes)?;
    let error = match scan(&mut file, latest) {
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
        && previous.write_offset == latest.batch_start
        && previous.durable_index < latest.durable_index
    {
        // The header and its new bytes were submitted to the same sync.
        // Only a verified previous boundary can replace a torn candidate.
        return scan(&mut file, previous);
    }
    Err(error)
}

pub(super) fn read_prefix(
    file: &mut BufReader<File>,
    path: &Path,
    header: SegmentHeader,
    buffer: &mut Vec<u8>,
    mut visit: impl FnMut(u64, &Record) -> Result<(), Error>,
) -> Result<Option<Record>, Error> {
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
    let mut tail = None;
    file.seek(SeekFrom::Start(offset))?;

    while offset < header.write_offset {
        let record = read_record(file, path, offset, header.write_offset, buffer)?;
        let next = offset + buffer.len() as u64;
        if offset >= header.batch_start {
            batch_crc = crc32c_append(batch_crc, &record.checksum.to_be_bytes());
        } else if next > header.batch_start {
            return Err(Error::corruption(
                path,
                offset,
                "checkpoint splits a record",
            ));
        }
        if record.index != expected {
            return Err(Error::corruption(
                path,
                offset,
                "record index is not contiguous",
            ));
        }
        visit(offset, &record)?;
        tail = Some(record);
        expected = expected
            .checked_add(1)
            .ok_or_else(|| Error::corruption(path, offset, "record index is exhausted"))?;
        offset = next;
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
    Ok(tail)
}

pub(super) fn read_record(
    file: &mut impl Read,
    path: &Path,
    offset: u64,
    limit: u64,
    buffer: &mut Vec<u8>,
) -> Result<Record, Error> {
    if buffer.len() < 8 {
        buffer.resize(8, 0);
    }
    let prefix = buffer.first_chunk_mut::<8>().expect("record prefix space");
    file.read_exact(prefix)?;
    let total = decode_record_len(*prefix)
        .ok_or_else(|| Error::corruption(path, offset, "bad record magic"))?;
    if total < MIN_RECORD_BYTES || !total.is_multiple_of(8) {
        return Err(Error::corruption(path, offset, "invalid record length"));
    }
    offset
        .checked_add(total as u64)
        .filter(|&end| end <= limit)
        .ok_or_else(|| Error::corruption(path, offset, "record exceeds segment prefix"))?;
    buffer.resize(total, 0);
    file.read_exact(&mut buffer[8..])?;
    decode_record(path, offset, buffer)
}

pub(super) fn stabilize(file: &mut File, generation: u64) -> Result<(), Error> {
    // A process restart can see dirty kernel pages. Sync the chosen prefix
    // before invalidating the other slot, which may be the only stable one.
    file.sync_data()?;
    // Do not leave a discarded checkpoint available when reusing its offsets.
    let other_slot = (1 - generation % 2) * HEADER_SLOT_BYTES as u64;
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
    segments.sort_unstable_by_key(|(id, _)| *id);
    Ok(segments)
}

pub(super) fn reclaim_prefix(
    directory: &Path,
    segments: &[(u64, PathBuf)],
    first: u64,
) -> Result<(), Error> {
    let end = segments.partition_point(|(id, _)| *id < first);
    if end != 0 {
        for (_, path) in &segments[..end] {
            fs::remove_file(path)?;
        }
        sync_directory(directory)?;
    }
    Ok(())
}

pub(super) fn reopen(path: &Path) -> Result<File, Error> {
    Ok(OpenOptions::new().read(true).write(true).open(path)?)
}
