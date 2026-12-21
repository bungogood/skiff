use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use skiff_core::{Entry, LogIndex};

use crate::Error;
use crate::fs::{preallocate, sync_directory, sync_with_timing};

use super::format::{
    MIN_RECORD_BYTES, SEGMENT_HEADER_BYTES, SEGMENT_HEADER_LEN, SegmentHeader, decode_record,
    decode_record_len, decode_segment_header, encode_header_slot,
};

pub(super) struct ActiveSegment {
    pub(super) id: u64,
    pub(super) first_index: LogIndex,
    pub(super) file: File,
    pub(super) write_offset: u64,
    pub(super) generation: u64,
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
) -> Result<(ActiveSegment, u64), Error> {
    let header = encode_header_slot(SegmentHeader {
        id: prepared.id,
        first_index,
        capacity,
        durable_index: first_index - 1,
        write_offset: SEGMENT_HEADER_BYTES,
        generation: 0,
    });
    prepared.file.seek(SeekFrom::Start(0))?;
    prepared.file.write_all(&header)?;
    let sync_ns = sync_with_timing(&prepared.file)?;
    let path = path(directory, prepared.id);
    fs::rename(&prepared.path, &path)?;
    sync_directory(directory)?;
    Ok((
        ActiveSegment {
            id: prepared.id,
            first_index,
            file: prepared.file,
            write_offset: SEGMENT_HEADER_BYTES,
            generation: 0,
        },
        sync_ns,
    ))
}

pub(super) fn recover(path: &Path) -> Result<(SegmentHeader, Vec<Entry>, u64), Error> {
    let mut file = File::open(path)?;
    let header = read_header(&mut file, path)?;
    let mut entries = Vec::new();
    if header.write_offset < SEGMENT_HEADER_BYTES || header.write_offset > header.capacity {
        return Err(Error::corruption(
            path,
            0,
            "durable write offset is out of bounds",
        ));
    }
    let mut offset = SEGMENT_HEADER_BYTES;

    while offset < header.write_offset {
        file.seek(SeekFrom::Start(offset))?;
        let mut prefix = [0_u8; 8];
        file.read_exact(&mut prefix)?;
        let Some(total) = decode_record_len(prefix) else {
            return Err(Error::corruption(path, offset, "bad record magic"));
        };
        if total < MIN_RECORD_BYTES
            || !total.is_multiple_of(8)
            || offset + total as u64 > header.write_offset
        {
            return Err(Error::corruption(path, offset, "invalid record length"));
        }
        let mut record = vec![0_u8; total];
        record[..8].copy_from_slice(&prefix);
        file.read_exact(&mut record[8..])?;
        let entry = decode_record(path, offset, record)?;
        let expected = entries
            .last()
            .map_or(header.first_index, |entry: &Entry| entry.index + 1);
        if entry.index != expected {
            return Err(Error::corruption(
                path,
                offset,
                "record index is not contiguous",
            ));
        }
        entries.push(entry);
        offset += total as u64;
    }
    let recovered_index = entries
        .last()
        .map_or(header.first_index - 1, |entry| entry.index);
    if offset != header.write_offset || recovered_index != header.durable_index {
        return Err(Error::corruption(
            path,
            offset,
            "durable header does not match record prefix",
        ));
    }
    Ok((header, entries, offset))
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
