use std::path::Path;

use bytes::Bytes;
use crc32c::crc32c;
use skiff_core::{Entry, LogIndex};

use crate::Error;

pub(crate) const SEGMENT_HEADER_BYTES: u64 = 4096;
pub(crate) const SEGMENT_HEADER_LEN: usize = 4096;
const SEGMENT_HEADER_LEN_U32: u32 = 4096;
pub(crate) const HEADER_SLOT_BYTES: usize = 128;
const SEGMENT_MAGIC: &[u8; 8] = b"SKIFFWAL";
const SEGMENT_VERSION: u32 = 1;
const RECORD_MAGIC: &[u8; 4] = b"SKR1";
const COMMIT_MAGIC: &[u8; 8] = b"SKCOMMIT";
const RECORD_HEADER_BYTES: usize = 32;
const RECORD_TRAILER_BYTES: usize = 20;
pub(crate) const MIN_RECORD_BYTES: usize = RECORD_HEADER_BYTES + RECORD_TRAILER_BYTES;

#[derive(Clone, Copy)]
pub(crate) struct SegmentHeader {
    pub(crate) id: u64,
    pub(crate) first_index: LogIndex,
    pub(crate) capacity: u64,
    pub(crate) durable_index: LogIndex,
    pub(crate) write_offset: u64,
    pub(crate) generation: u64,
}

pub(crate) fn encode_header_slot(header: SegmentHeader) -> [u8; HEADER_SLOT_BYTES] {
    let mut bytes = [0_u8; HEADER_SLOT_BYTES];
    bytes[0..8].copy_from_slice(SEGMENT_MAGIC);
    bytes[8..12].copy_from_slice(&SEGMENT_VERSION.to_be_bytes());
    bytes[12..16].copy_from_slice(&SEGMENT_HEADER_LEN_U32.to_be_bytes());
    bytes[16..24].copy_from_slice(&header.id.to_be_bytes());
    bytes[24..32].copy_from_slice(&header.first_index.to_be_bytes());
    bytes[32..40].copy_from_slice(&header.capacity.to_be_bytes());
    bytes[40..48].copy_from_slice(&header.durable_index.to_be_bytes());
    bytes[48..56].copy_from_slice(&header.write_offset.to_be_bytes());
    bytes[56..64].copy_from_slice(&header.generation.to_be_bytes());
    let checksum = crc32c(&bytes[..64]);
    bytes[64..68].copy_from_slice(&checksum.to_be_bytes());
    bytes
}

pub(crate) fn decode_segment_header(
    path: &Path,
    bytes: &[u8; SEGMENT_HEADER_LEN],
) -> Result<SegmentHeader, Error> {
    let mut valid = [0, HEADER_SLOT_BYTES]
        .into_iter()
        .filter_map(|offset| decode_header_slot(&bytes[offset..offset + HEADER_SLOT_BYTES]));
    let first = valid
        .next()
        .ok_or_else(|| Error::corruption(path, 0, "no valid segment header generation"))?;
    Ok(valid.fold(first, |newest, header| {
        if header.generation > newest.generation {
            header
        } else {
            newest
        }
    }))
}

fn decode_header_slot(bytes: &[u8]) -> Option<SegmentHeader> {
    if &bytes[0..8] != SEGMENT_MAGIC
        || read_u32(&bytes[8..12]) != SEGMENT_VERSION
        || read_u32(&bytes[12..16]) != SEGMENT_HEADER_LEN_U32
        || read_u32(&bytes[64..68]) != crc32c(&bytes[..64])
    {
        return None;
    }
    Some(SegmentHeader {
        id: read_u64(&bytes[16..24]),
        first_index: read_u64(&bytes[24..32]),
        capacity: read_u64(&bytes[32..40]),
        durable_index: read_u64(&bytes[40..48]),
        write_offset: read_u64(&bytes[48..56]),
        generation: read_u64(&bytes[56..64]),
    })
}

pub(super) fn record_len(entry: &Entry) -> Result<u32, Error> {
    let unaligned = RECORD_HEADER_BYTES
        .checked_add(entry.command.len())
        .and_then(|bytes| bytes.checked_add(RECORD_TRAILER_BYTES))
        .ok_or(Error::RecordTooLarge { index: entry.index })?;
    let total = unaligned
        .checked_add(7)
        .map(|bytes| bytes & !7)
        .ok_or(Error::RecordTooLarge { index: entry.index })?;
    u32::try_from(total).map_err(|_| Error::RecordTooLarge { index: entry.index })
}

/// Appends a record whose length has already been checked by `record_len`.
pub(super) fn encode_record(entry: &Entry, length: u32, output: &mut Vec<u8>) {
    let index = entry.index.to_be_bytes();
    let command_length = u32::try_from(entry.command.len()).expect("validated WAL record length");
    let mut header = [0; RECORD_HEADER_BYTES];
    header[..4].copy_from_slice(RECORD_MAGIC);
    header[4..8].copy_from_slice(&length.to_be_bytes());
    header[8..16].copy_from_slice(&index);
    header[16..24].copy_from_slice(&entry.term.to_be_bytes());
    header[24..28].copy_from_slice(&command_length.to_be_bytes());

    let start = output.len();
    output.extend_from_slice(&header);
    output.extend_from_slice(&entry.command);
    let checksum = crc32c(&output[start..]);
    output.extend_from_slice(&checksum.to_be_bytes());
    output.extend_from_slice(COMMIT_MAGIC);
    output.extend_from_slice(&index);
    output.resize(start + length as usize, 0);
}

pub(crate) fn decode_record(path: &Path, offset: u64, record: Vec<u8>) -> Result<Entry, Error> {
    let index = read_u64(&record[8..16]);
    let term = read_u64(&record[16..24]);
    let command_len = read_u32(&record[24..28]) as usize;
    let crc_offset = RECORD_HEADER_BYTES
        .checked_add(command_len)
        .ok_or_else(|| Error::corruption(path, offset, "command length overflow"))?;
    if crc_offset + RECORD_TRAILER_BYTES > record.len() {
        return Err(Error::corruption(path, offset, "command exceeds record"));
    }
    if read_u32(&record[crc_offset..crc_offset + 4]) != crc32c(&record[..crc_offset]) {
        return Err(Error::corruption(path, offset, "bad record checksum"));
    }
    if &record[crc_offset + 4..crc_offset + 12] != COMMIT_MAGIC
        || read_u64(&record[crc_offset + 12..crc_offset + 20]) != index
    {
        return Err(Error::corruption(
            path,
            offset,
            "missing record commit marker",
        ));
    }
    Ok(Entry {
        index,
        term,
        command: Bytes::from(record).slice(RECORD_HEADER_BYTES..crc_offset),
    })
}

pub(crate) fn decode_record_len(prefix: [u8; 8]) -> Option<usize> {
    if &prefix[0..4] == RECORD_MAGIC {
        Some(read_u32(&prefix[4..8]) as usize)
    } else {
        None
    }
}

pub(crate) fn read_u32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().expect("fixed u32 slice"))
}

pub(crate) fn read_u64(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().expect("fixed u64 slice"))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use bytes::Bytes;
    use skiff_core::Entry;

    use super::{RECORD_HEADER_BYTES, decode_record, encode_record, record_len};

    #[test]
    fn decoded_command_shares_the_owned_record_allocation() {
        let entry = Entry {
            index: 1,
            term: 2,
            command: Bytes::from_static(b"command"),
        };
        let mut record = Vec::new();
        encode_record(&entry, record_len(&entry).unwrap(), &mut record);
        let expected_pointer = record[RECORD_HEADER_BYTES..].as_ptr();

        let decoded = decode_record(Path::new("segment.wal"), 4096, record).unwrap();

        assert_eq!(decoded, entry);
        assert_eq!(decoded.command.as_ptr(), expected_pointer);
    }
}
