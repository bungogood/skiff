//! Skiff's bounded, checksummed consensus wire protocol.
//!
//! Every message starts with a fixed 64-byte header. Append entries follow as
//! bounded records containing an index, term, command length, and full command.

use crc32c::{crc32c, crc32c_append};
use skiff_core::{Entry, Message};
use thiserror::Error;

/// Maximum UDP payload, leaving room for IPv6 and UDP headers in a 1500-byte MTU.
pub const MAX_DATAGRAM_BYTES: usize = 1452;
/// Size of the fixed protocol header.
pub const HEADER_BYTES: usize = 64;
/// Size of an entry record before its command bytes.
pub const ENTRY_HEADER_BYTES: usize = 20;
/// Maximum command size when one entry occupies a complete datagram.
pub const MAX_COMMAND_BYTES: usize = MAX_DATAGRAM_BYTES - HEADER_BYTES - ENTRY_HEADER_BYTES;
/// Maximum number of empty-command entries that can fit in one message.
pub const MAX_ENTRIES: usize = (MAX_DATAGRAM_BYTES - HEADER_BYTES) / ENTRY_HEADER_BYTES;

const HEADER_BYTES_U16: u16 = 64;
const MAGIC: &[u8; 4] = b"SKIF";
const VERSION: u8 = 2;

const REQUEST_VOTE_KIND: u8 = 1;
const VOTE_RESPONSE_KIND: u8 = 2;
const APPEND_ENTRIES_KIND: u8 = 3;
const APPEND_RESPONSE_KIND: u8 = 4;

const TOTAL_LENGTH_OFFSET: usize = 8;
const ENTRY_COUNT_OFFSET: usize = 10;
const FLAGS_OFFSET: usize = 12;
const TERM_OFFSET: usize = 16;
// Bytes 24..48 are kind-specific fixed fields. These aliases keep each RPC's
// wire meaning explicit instead of pretending unrelated indexes are equivalent.
const REQUEST_LAST_LOG_INDEX_OFFSET: usize = 24;
const REQUEST_LAST_LOG_TERM_OFFSET: usize = 32;
const REQUEST_RESERVED_OFFSET: usize = 40;
const APPEND_PREV_LOG_INDEX_OFFSET: usize = 24;
const APPEND_PREV_LOG_TERM_OFFSET: usize = 32;
const APPEND_LEADER_COMMIT_OFFSET: usize = 40;
const RESPONSE_MATCH_INDEX_OFFSET: usize = 24;
const RESPONSE_RETRY_INDEX_OFFSET: usize = 32;
const RESPONSE_RESERVED_OFFSET: usize = 40;
const CHECKSUM_OFFSET: usize = 56;

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
/// A protocol encoding or validation error.
pub enum Error {
    #[error("message has an invalid or unsupported length")]
    InvalidLength,
    #[error("message has invalid protocol identity or version")]
    InvalidIdentity,
    #[error("message has an unknown kind")]
    UnknownKind,
    #[error("message has nonzero reserved fields")]
    ReservedFields,
    #[error("message checksum is invalid")]
    Checksum,
    #[error("message kind has invalid fixed fields")]
    InvalidFields,
    #[error("append entry records are malformed or non-contiguous")]
    InvalidEntries,
}

/// Encodes a core consensus message into one bounded, checksummed datagram.
///
/// # Errors
///
/// Returns an error when an append batch is non-contiguous or the complete
/// message cannot fit in one MTU-sized datagram.
pub fn encode(message: &Message) -> Result<Vec<u8>, Error> {
    let encoded_len = encoded_len(message)?;
    let total_length = u16::try_from(encoded_len).map_err(|_| Error::InvalidLength)?;
    let mut bytes = vec![0_u8; encoded_len];

    bytes[0..4].copy_from_slice(MAGIC);
    bytes[4] = VERSION;
    bytes[6..8].copy_from_slice(&HEADER_BYTES_U16.to_be_bytes());
    write_u16(&mut bytes, TOTAL_LENGTH_OFFSET, total_length);

    match message {
        Message::RequestVote {
            term,
            last_log_index,
            last_log_term,
        } => {
            bytes[5] = REQUEST_VOTE_KIND;
            write_u64(&mut bytes, TERM_OFFSET, *term);
            write_u64(&mut bytes, REQUEST_LAST_LOG_INDEX_OFFSET, *last_log_index);
            write_u64(&mut bytes, REQUEST_LAST_LOG_TERM_OFFSET, *last_log_term);
        }
        Message::VoteResponse { term, granted } => {
            bytes[5] = VOTE_RESPONSE_KIND;
            bytes[FLAGS_OFFSET] = u8::from(*granted);
            write_u64(&mut bytes, TERM_OFFSET, *term);
        }
        Message::AppendEntries {
            term,
            prev_log_index,
            prev_log_term,
            leader_commit,
            entries,
        } => {
            validate_entries(*prev_log_index, entries)?;
            bytes[5] = APPEND_ENTRIES_KIND;
            write_u16(
                &mut bytes,
                ENTRY_COUNT_OFFSET,
                u16::try_from(entries.len()).map_err(|_| Error::InvalidLength)?,
            );
            write_u64(&mut bytes, TERM_OFFSET, *term);
            write_u64(&mut bytes, APPEND_PREV_LOG_INDEX_OFFSET, *prev_log_index);
            write_u64(&mut bytes, APPEND_PREV_LOG_TERM_OFFSET, *prev_log_term);
            write_u64(&mut bytes, APPEND_LEADER_COMMIT_OFFSET, *leader_commit);

            let mut offset = HEADER_BYTES;
            for entry in entries {
                write_u64(&mut bytes, offset, entry.index);
                write_u64(&mut bytes, offset + 8, entry.term);
                write_u16(
                    &mut bytes,
                    offset + 16,
                    u16::try_from(entry.command.len()).map_err(|_| Error::InvalidLength)?,
                );
                offset += ENTRY_HEADER_BYTES;
                bytes[offset..offset + entry.command.len()].copy_from_slice(&entry.command);
                offset += entry.command.len();
            }
        }
        Message::AppendResponse {
            term,
            accepted,
            match_index,
            retry_index,
        } => {
            bytes[5] = APPEND_RESPONSE_KIND;
            bytes[FLAGS_OFFSET] = u8::from(*accepted);
            write_u64(&mut bytes, TERM_OFFSET, *term);
            write_u64(&mut bytes, RESPONSE_MATCH_INDEX_OFFSET, *match_index);
            write_u64(&mut bytes, RESPONSE_RETRY_INDEX_OFFSET, *retry_index);
        }
    }

    let checksum = message_checksum(&bytes);
    write_u32(&mut bytes, CHECKSUM_OFFSET, checksum);
    Ok(bytes)
}

/// Decodes and strictly validates one complete consensus datagram.
///
/// # Errors
///
/// Returns an error for invalid identity, version, lengths, reserved fields,
/// checksum, kind-specific fields, or append entry records.
pub fn decode(bytes: &[u8]) -> Result<Message, Error> {
    if !(HEADER_BYTES..=MAX_DATAGRAM_BYTES).contains(&bytes.len()) {
        return Err(Error::InvalidLength);
    }
    if &bytes[0..4] != MAGIC || bytes[4] != VERSION || read_u16(bytes, 6) != HEADER_BYTES_U16 {
        return Err(Error::InvalidIdentity);
    }
    if usize::from(read_u16(bytes, TOTAL_LENGTH_OFFSET)) != bytes.len() {
        return Err(Error::InvalidLength);
    }
    if bytes[13..16] != [0; 3] || bytes[48..56] != [0; 8] || bytes[60..64] != [0; 4] {
        return Err(Error::ReservedFields);
    }
    if read_u32(bytes, CHECKSUM_OFFSET) != message_checksum(bytes) {
        return Err(Error::Checksum);
    }

    let flags = bytes[FLAGS_OFFSET];
    let entry_count = usize::from(read_u16(bytes, ENTRY_COUNT_OFFSET));
    let term = read_u64(bytes, TERM_OFFSET);

    match bytes[5] {
        REQUEST_VOTE_KIND
            if flags == 0
                && entry_count == 0
                && read_u64(bytes, REQUEST_RESERVED_OFFSET) == 0
                && bytes.len() == HEADER_BYTES =>
        {
            Ok(Message::RequestVote {
                term,
                last_log_index: read_u64(bytes, REQUEST_LAST_LOG_INDEX_OFFSET),
                last_log_term: read_u64(bytes, REQUEST_LAST_LOG_TERM_OFFSET),
            })
        }
        VOTE_RESPONSE_KIND
            if flags <= 1
                && entry_count == 0
                && bytes[24..48] == [0; 24]
                && bytes.len() == HEADER_BYTES =>
        {
            Ok(Message::VoteResponse {
                term,
                granted: flags == 1,
            })
        }
        APPEND_ENTRIES_KIND if flags == 0 && entry_count <= MAX_ENTRIES => {
            let prev_log_index = read_u64(bytes, APPEND_PREV_LOG_INDEX_OFFSET);
            let entries = decode_entries(bytes, entry_count, prev_log_index)?;
            Ok(Message::AppendEntries {
                term,
                prev_log_index,
                prev_log_term: read_u64(bytes, APPEND_PREV_LOG_TERM_OFFSET),
                leader_commit: read_u64(bytes, APPEND_LEADER_COMMIT_OFFSET),
                entries,
            })
        }
        APPEND_RESPONSE_KIND
            if flags <= 1
                && entry_count == 0
                && bytes[RESPONSE_RESERVED_OFFSET..48] == [0; 8]
                && bytes.len() == HEADER_BYTES =>
        {
            Ok(Message::AppendResponse {
                term,
                accepted: flags == 1,
                match_index: read_u64(bytes, RESPONSE_MATCH_INDEX_OFFSET),
                retry_index: read_u64(bytes, RESPONSE_RETRY_INDEX_OFFSET),
            })
        }
        REQUEST_VOTE_KIND | VOTE_RESPONSE_KIND | APPEND_ENTRIES_KIND | APPEND_RESPONSE_KIND => {
            Err(Error::InvalidFields)
        }
        _ => Err(Error::UnknownKind),
    }
}

fn encoded_len(message: &Message) -> Result<usize, Error> {
    let Message::AppendEntries { entries, .. } = message else {
        return Ok(HEADER_BYTES);
    };
    if entries.len() > MAX_ENTRIES {
        return Err(Error::InvalidLength);
    }

    entries.iter().try_fold(HEADER_BYTES, |length, entry| {
        if entry.command.len() > u16::MAX.into() {
            return Err(Error::InvalidLength);
        }
        length
            .checked_add(ENTRY_HEADER_BYTES)
            .and_then(|length| length.checked_add(entry.command.len()))
            .filter(|length| *length <= MAX_DATAGRAM_BYTES)
            .ok_or(Error::InvalidLength)
    })
}

fn decode_entries(
    bytes: &[u8],
    entry_count: usize,
    prev_log_index: u64,
) -> Result<Vec<Entry>, Error> {
    let mut entries = Vec::with_capacity(entry_count);
    let mut offset = HEADER_BYTES;

    for _ in 0..entry_count {
        let record_end = offset
            .checked_add(ENTRY_HEADER_BYTES)
            .filter(|end| *end <= bytes.len())
            .ok_or(Error::InvalidEntries)?;
        if bytes[offset + 18..record_end] != [0; 2] {
            return Err(Error::ReservedFields);
        }
        let index = read_u64(bytes, offset);
        let term = read_u64(bytes, offset + 8);
        let command_len = usize::from(read_u16(bytes, offset + 16));
        let command_end = record_end
            .checked_add(command_len)
            .filter(|end| *end <= bytes.len())
            .ok_or(Error::InvalidEntries)?;
        entries.push(Entry {
            index,
            term,
            command: bytes[record_end..command_end].to_vec(),
        });
        offset = command_end;
    }

    if offset != bytes.len() {
        return Err(Error::InvalidEntries);
    }
    validate_entries(prev_log_index, &entries)?;
    Ok(entries)
}

fn validate_entries(prev_log_index: u64, entries: &[Entry]) -> Result<(), Error> {
    let mut previous = prev_log_index;
    for entry in entries {
        let expected = previous.checked_add(1).ok_or(Error::InvalidEntries)?;
        if entry.index != expected {
            return Err(Error::InvalidEntries);
        }
        previous = entry.index;
    }
    Ok(())
}

fn message_checksum(bytes: &[u8]) -> u32 {
    crc32c_append(
        crc32c(&bytes[..CHECKSUM_OFFSET]),
        &bytes[CHECKSUM_OFFSET + 4..],
    )
}

fn read_u16(bytes: &[u8], offset: usize) -> u16 {
    u16::from_be_bytes(
        bytes[offset..offset + 2]
            .try_into()
            .expect("fixed u16 slice"),
    )
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes(
        bytes[offset..offset + 4]
            .try_into()
            .expect("fixed u32 slice"),
    )
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_be_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("fixed u64 slice"),
    )
}

fn write_u16(bytes: &mut [u8], offset: usize, value: u16) {
    bytes[offset..offset + 2].copy_from_slice(&value.to_be_bytes());
}

fn write_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_be_bytes());
}

fn write_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_be_bytes());
}
