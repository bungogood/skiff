use std::path::Path;

use bytes::Bytes;
use crc32c::crc32c;
use skiff_core::{Entry, LogIndex};

use crate::Error;

const HEADER_SIZE: u16 = 4096;
pub(crate) const SEGMENT_HEADER_LEN: usize = HEADER_SIZE as usize;
pub(crate) const SEGMENT_HEADER_BYTES: u64 = HEADER_SIZE as u64;
const SEGMENT_HEADER_LEN_U32: u32 = HEADER_SIZE as u32;
pub(crate) const HEADER_SLOT_BYTES: usize = 128;
const SEGMENT_MAGIC: &[u8; 8] = b"SKIFFWAL";
const SEGMENT_VERSION: u32 = 2;
const RECORD_MAGIC: &[u8; 4] = b"SKR1";
const RECORD_HEADER_BYTES: usize = 28;
const RECORD_TRAILER_BYTES: usize = 4;
pub(crate) const MIN_RECORD_BYTES: usize = RECORD_HEADER_BYTES + RECORD_TRAILER_BYTES;

#[derive(Clone, Copy)]
pub(crate) struct SegmentHeader {
    pub(crate) id: u64,
    pub(crate) first_index: LogIndex,
    pub(crate) capacity: u64,
    pub(crate) durable_index: LogIndex,
    pub(crate) write_offset: u64,
    pub(crate) generation: u64,
    pub(crate) batch_start: u64,
    pub(crate) batch_crc: u32,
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
    bytes[64..72].copy_from_slice(&header.batch_start.to_be_bytes());
    bytes[72..76].copy_from_slice(&header.batch_crc.to_be_bytes());
    let checksum = crc32c(&bytes[..76]);
    bytes[76..80].copy_from_slice(&checksum.to_be_bytes());
    bytes
}

pub(crate) fn decode_segment_header(
    path: &Path,
    bytes: &[u8; SEGMENT_HEADER_LEN],
) -> Result<SegmentHeader, Error> {
    Ok(decode_segment_headers(path, bytes)?.0)
}

pub(super) fn decode_segment_headers(
    path: &Path,
    bytes: &[u8; SEGMENT_HEADER_LEN],
) -> Result<(SegmentHeader, Option<SegmentHeader>), Error> {
    let left = decode_header_slot(path, 0, &bytes[..HEADER_SLOT_BYTES])?;
    let right = decode_header_slot(
        path,
        HEADER_SLOT_BYTES as u64,
        &bytes[HEADER_SLOT_BYTES..2 * HEADER_SLOT_BYTES],
    )?;
    match (left, right) {
        (Some(left), Some(right)) if left.generation >= right.generation => Ok((left, Some(right))),
        (Some(left), Some(right)) => Ok((right, Some(left))),
        (Some(header), None) | (None, Some(header)) => Ok((header, None)),
        (None, None) => Err(Error::corruption(
            path,
            0,
            "no valid segment header generation",
        )),
    }
}

fn decode_header_slot(
    path: &Path,
    offset: u64,
    bytes: &[u8],
) -> Result<Option<SegmentHeader>, Error> {
    if &bytes[0..8] != SEGMENT_MAGIC || read_u32(&bytes[76..80]) != crc32c(&bytes[..76]) {
        return Ok(None);
    }
    // A valid header of a different version cannot be treated as a torn slot:
    // recovery could otherwise overwrite it when stabilizing a plain slot.
    if read_u32(&bytes[8..12]) != SEGMENT_VERSION {
        return Err(Error::corruption(
            path,
            offset + 8,
            "unsupported WAL segment version",
        ));
    }
    if read_u32(&bytes[12..16]) != SEGMENT_HEADER_LEN_U32 {
        return Ok(None);
    }
    Ok(Some(SegmentHeader {
        id: read_u64(&bytes[16..24]),
        first_index: read_u64(&bytes[24..32]),
        capacity: read_u64(&bytes[32..40]),
        durable_index: read_u64(&bytes[40..48]),
        write_offset: read_u64(&bytes[48..56]),
        generation: read_u64(&bytes[56..64]),
        batch_start: read_u64(&bytes[64..72]),
        batch_crc: read_u32(&bytes[72..76]),
    }))
}

pub(super) fn record_len(entry: &Entry) -> Result<u32, Error> {
    wal_record_bytes(entry.command.len()).ok_or(Error::RecordTooLarge { index: entry.index })
}

/// WAL record bytes, including its checksum and alignment padding.
/// Returns `None` if the record length cannot be represented on disk.
#[must_use]
pub fn wal_record_bytes(command_bytes: usize) -> Option<u32> {
    let padded = command_bytes.checked_add(MIN_RECORD_BYTES + 7)? & !7;
    u32::try_from(padded).ok()
}

/// Appends a record whose length has already been checked by `record_len`.
pub(super) fn encode_record(entry: &Entry, length: u32, output: &mut Vec<u8>) -> u32 {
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
    output.resize(start + length as usize, 0);
    checksum
}

pub(super) struct Record {
    pub(super) index: LogIndex,
    pub(super) term: u64,
    pub(super) command_len: usize,
    pub(super) checksum: u32,
}

impl Record {
    pub(super) fn take_entry(self, buffer: &mut Vec<u8>) -> Entry {
        self.into_entry(std::mem::take(buffer))
    }

    pub(super) fn into_entry(self, bytes: Vec<u8>) -> Entry {
        Entry {
            index: self.index,
            term: self.term,
            command: Bytes::from(bytes)
                .slice(RECORD_HEADER_BYTES..RECORD_HEADER_BYTES + self.command_len),
        }
    }
}

pub(super) fn decode_record(path: &Path, offset: u64, record: &[u8]) -> Result<Record, Error> {
    let index = read_u64(&record[8..16]);
    let term = read_u64(&record[16..24]);
    let command_len = read_u32(&record[24..28]) as usize;
    let crc_offset = RECORD_HEADER_BYTES
        .checked_add(command_len)
        .filter(|&offset| offset <= record.len().saturating_sub(RECORD_TRAILER_BYTES))
        .ok_or_else(|| Error::corruption(path, offset, "command length overflow"))?;
    let checksum = read_u32(&record[crc_offset..crc_offset + 4]);
    if checksum != crc32c(&record[..crc_offset]) {
        return Err(Error::corruption(path, offset, "bad record checksum"));
    }
    if record.len() - (crc_offset + 4) >= 8 {
        return Err(Error::corruption(path, offset, "invalid record padding"));
    }
    Ok(Record {
        index,
        term,
        command_len,
        checksum,
    })
}

pub(super) fn decode_record_len(prefix: [u8; 8]) -> Option<usize> {
    if &prefix[0..4] == RECORD_MAGIC {
        Some(read_u32(&prefix[4..8]) as usize)
    } else {
        None
    }
}

fn read_u32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().expect("fixed u32 slice"))
}

fn read_u64(bytes: &[u8]) -> u64 {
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

        let decoded = decode_record(Path::new("segment.wal"), 4096, &record)
            .unwrap()
            .into_entry(record);

        assert_eq!(decoded, entry);
        assert_eq!(decoded.command.as_ptr(), expected_pointer);
    }
}
