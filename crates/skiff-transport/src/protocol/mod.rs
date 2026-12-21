//! Skiff's bounded, checksummed consensus wire protocol.
//!
//! Every message starts with a typed, fixed 64-byte header. An optional append
//! entry follows as a typed 20-byte record and its complete command payload.

use crc32c::{crc32c, crc32c_append};
use skiff_core::{Entry, Message};
use thiserror::Error;
use zerocopy::byteorder::big_endian::{U16, U32, U64};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

use crate::Frame;

/// Maximum UDP payload, leaving room for IPv6 and UDP headers in a 1500-byte MTU.
pub const MAX_DATAGRAM_BYTES: usize = 1452;
/// Size of the fixed protocol header.
pub const HEADER_BYTES: usize = size_of::<Header>();
/// Size of an entry record before its command bytes.
pub const ENTRY_HEADER_BYTES: usize = size_of::<EntryHeader>();
/// Maximum command size when one entry occupies a complete datagram.
pub const MAX_COMMAND_BYTES: usize = MAX_DATAGRAM_BYTES - HEADER_BYTES - ENTRY_HEADER_BYTES;
/// Maximum number of entries represented by the core append message.
pub const MAX_ENTRIES: usize = 1;

const HEADER_BYTES_U16: u16 = 64;
const MAGIC: [u8; 4] = *b"SKIF";
const VERSION: u8 = 4;

const REQUEST_VOTE_KIND: u8 = 1;
const VOTE_RESPONSE_KIND: u8 = 2;
const APPEND_ENTRIES_KIND: u8 = 3;
const APPEND_RESPONSE_KIND: u8 = 4;
const APPEND_RECEIPT_KIND: u8 = 5;
const APPEND_GAP_KIND: u8 = 6;
const CHECKSUM_OFFSET: usize = 56;

#[repr(C)]
#[derive(Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct Header {
    magic: [u8; 4],
    version: u8,
    kind: u8,
    fixed_length: U16,
    total_length: U16,
    entry_count: U16,
    flags: u8,
    reserved_0: [u8; 3],
    term: U64,
    field_0: U64,
    field_1: U64,
    field_2: U64,
    reserved_1: [u8; 8],
    checksum: U32,
    reserved_2: [u8; 4],
}

#[repr(C)]
#[derive(Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct EntryHeader {
    index: U64,
    term: U64,
    command_length: U16,
    reserved: [u8; 2],
}

const _: () = assert!(size_of::<Header>() == 64);
const _: () = assert!(size_of::<EntryHeader>() == 20);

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
    #[error("append entry record is malformed or non-contiguous")]
    InvalidEntries,
}

/// Encodes a core consensus message into one bounded, checksummed frame.
///
/// Portable UDP needs one contiguous slice, so encoding allocates one frame and
/// copies an append command into it once. Cloning the resulting frame is cheap.
///
/// # Errors
///
/// Returns an error when an append entry is non-contiguous or the complete
/// message cannot fit in one MTU-sized datagram.
pub fn encode(message: &Message) -> Result<Frame, Error> {
    let encoded_len = encoded_len(message)?;
    let mut header = Header {
        magic: MAGIC,
        version: VERSION,
        kind: 0,
        fixed_length: U16::new(HEADER_BYTES_U16),
        total_length: U16::new(u16::try_from(encoded_len).map_err(|_| Error::InvalidLength)?),
        entry_count: U16::new(0),
        flags: 0,
        reserved_0: [0; 3],
        term: U64::new(0),
        field_0: U64::new(0),
        field_1: U64::new(0),
        field_2: U64::new(0),
        reserved_1: [0; 8],
        checksum: U32::new(0),
        reserved_2: [0; 4],
    };
    let mut bytes = vec![0; encoded_len];

    match message {
        Message::RequestVote {
            term,
            last_log_index,
            last_log_term,
        } => {
            header.kind = REQUEST_VOTE_KIND;
            header.term = U64::new(*term);
            header.field_0 = U64::new(*last_log_index);
            header.field_1 = U64::new(*last_log_term);
        }
        Message::VoteResponse { term, granted } => {
            header.kind = VOTE_RESPONSE_KIND;
            header.flags = u8::from(*granted);
            header.term = U64::new(*term);
        }
        Message::AppendEntries {
            term,
            prev_log_index,
            prev_log_term,
            leader_commit,
            entry,
        } => {
            validate_entry(*prev_log_index, entry.as_ref())?;
            header.kind = APPEND_ENTRIES_KIND;
            header.entry_count = U16::new(u16::from(entry.is_some()));
            header.term = U64::new(*term);
            header.field_0 = U64::new(*prev_log_index);
            header.field_1 = U64::new(*prev_log_term);
            header.field_2 = U64::new(*leader_commit);

            if let Some(entry) = entry {
                let entry_header = EntryHeader {
                    index: U64::new(entry.index),
                    term: U64::new(entry.term),
                    command_length: U16::new(
                        u16::try_from(entry.command.len()).map_err(|_| Error::InvalidLength)?,
                    ),
                    reserved: [0; 2],
                };
                bytes[HEADER_BYTES..HEADER_BYTES + ENTRY_HEADER_BYTES]
                    .copy_from_slice(entry_header.as_bytes());
                bytes[HEADER_BYTES + ENTRY_HEADER_BYTES..].copy_from_slice(&entry.command);
            }
        }
        Message::AppendResponse {
            term,
            accepted,
            match_index,
            retry_index,
        } => {
            header.kind = APPEND_RESPONSE_KIND;
            header.flags = u8::from(*accepted);
            header.term = U64::new(*term);
            header.field_0 = U64::new(*match_index);
            header.field_1 = U64::new(*retry_index);
        }
        Message::AppendReceipt { term, through } => {
            header.kind = APPEND_RECEIPT_KIND;
            header.term = U64::new(*term);
            header.field_0 = U64::new(*through);
        }
        Message::AppendGap {
            term,
            first,
            through,
        } => {
            if *first == 0 || first > through {
                return Err(Error::InvalidFields);
            }
            header.kind = APPEND_GAP_KIND;
            header.term = U64::new(*term);
            header.field_0 = U64::new(*first);
            header.field_1 = U64::new(*through);
        }
    }

    bytes[..HEADER_BYTES].copy_from_slice(header.as_bytes());
    header.checksum = U32::new(message_checksum(&bytes));
    bytes[..HEADER_BYTES].copy_from_slice(header.as_bytes());
    Ok(bytes.into())
}

/// Consumes and strictly validates one complete consensus frame.
///
/// Consuming the frame lets an append command become a [`bytes::Bytes`] slice
/// of the same allocation; decoding does not copy command payload bytes.
///
/// # Errors
///
/// Returns an error for invalid identity, version, lengths, reserved fields,
/// checksum, kind-specific fields, or the append entry record.
pub fn decode(frame: Frame) -> Result<Message, Error> {
    let bytes = frame.as_ref();
    if !(HEADER_BYTES..=MAX_DATAGRAM_BYTES).contains(&bytes.len()) {
        return Err(Error::InvalidLength);
    }
    let header =
        Header::ref_from_bytes(&bytes[..HEADER_BYTES]).map_err(|_| Error::InvalidLength)?;
    if header.magic != MAGIC
        || header.version != VERSION
        || header.fixed_length.get() != HEADER_BYTES_U16
    {
        return Err(Error::InvalidIdentity);
    }
    if usize::from(header.total_length.get()) != bytes.len() {
        return Err(Error::InvalidLength);
    }
    if header.reserved_0 != [0; 3] || header.reserved_1 != [0; 8] || header.reserved_2 != [0; 4] {
        return Err(Error::ReservedFields);
    }
    if header.checksum.get() != message_checksum(bytes) {
        return Err(Error::Checksum);
    }

    let kind = header.kind;
    let flags = header.flags;
    let entry_count = header.entry_count.get();
    let term = header.term.get();
    let field_0 = header.field_0.get();
    let field_1 = header.field_1.get();
    let field_2 = header.field_2.get();
    let is_control = entry_count == 0 && field_2 == 0 && bytes.len() == HEADER_BYTES;

    match kind {
        REQUEST_VOTE_KIND if flags == 0 && is_control => Ok(Message::RequestVote {
            term,
            last_log_index: field_0,
            last_log_term: field_1,
        }),
        VOTE_RESPONSE_KIND if flags <= 1 && is_control && field_0 == 0 && field_1 == 0 => {
            Ok(Message::VoteResponse {
                term,
                granted: flags == 1,
            })
        }
        APPEND_ENTRIES_KIND if flags == 0 && entry_count <= 1 => {
            let entry = decode_entry(frame, entry_count, field_0)?;
            Ok(Message::AppendEntries {
                term,
                prev_log_index: field_0,
                prev_log_term: field_1,
                leader_commit: field_2,
                entry,
            })
        }
        APPEND_RESPONSE_KIND if flags <= 1 && is_control => Ok(Message::AppendResponse {
            term,
            accepted: flags == 1,
            match_index: field_0,
            retry_index: field_1,
        }),
        APPEND_RECEIPT_KIND if flags == 0 && is_control && field_1 == 0 => {
            Ok(Message::AppendReceipt {
                term,
                through: field_0,
            })
        }
        APPEND_GAP_KIND if flags == 0 && is_control && field_0 != 0 && field_0 <= field_1 => {
            Ok(Message::AppendGap {
                term,
                first: field_0,
                through: field_1,
            })
        }
        REQUEST_VOTE_KIND | VOTE_RESPONSE_KIND | APPEND_ENTRIES_KIND | APPEND_RESPONSE_KIND
        | APPEND_RECEIPT_KIND | APPEND_GAP_KIND => Err(Error::InvalidFields),
        _ => Err(Error::UnknownKind),
    }
}

fn encoded_len(message: &Message) -> Result<usize, Error> {
    let Message::AppendEntries { entry, .. } = message else {
        return Ok(HEADER_BYTES);
    };
    let Some(entry) = entry else {
        return Ok(HEADER_BYTES);
    };
    if entry.command.len() > u16::MAX.into() {
        return Err(Error::InvalidLength);
    }
    HEADER_BYTES
        .checked_add(ENTRY_HEADER_BYTES)
        .and_then(|length| length.checked_add(entry.command.len()))
        .filter(|length| *length <= MAX_DATAGRAM_BYTES)
        .ok_or(Error::InvalidLength)
}

fn decode_entry(
    frame: Frame,
    entry_count: u16,
    prev_log_index: u64,
) -> Result<Option<Entry>, Error> {
    if entry_count == 0 {
        return (frame.len() == HEADER_BYTES)
            .then_some(None)
            .ok_or(Error::InvalidEntries);
    }

    let bytes = frame.as_ref();
    let record_end = HEADER_BYTES + ENTRY_HEADER_BYTES;
    if bytes.len() < record_end {
        return Err(Error::InvalidEntries);
    }
    let entry_header = EntryHeader::ref_from_bytes(&bytes[HEADER_BYTES..record_end])
        .map_err(|_| Error::InvalidEntries)?;
    if entry_header.reserved != [0; 2] {
        return Err(Error::ReservedFields);
    }
    let index = entry_header.index.get();
    let term = entry_header.term.get();
    let command_length = usize::from(entry_header.command_length.get());
    if record_end.checked_add(command_length) != Some(bytes.len()) {
        return Err(Error::InvalidEntries);
    }
    validate_entry_index(prev_log_index, index)?;

    Ok(Some(Entry {
        index,
        term,
        command: frame.into_bytes().slice(record_end..),
    }))
}

fn validate_entry(prev_log_index: u64, entry: Option<&Entry>) -> Result<(), Error> {
    if let Some(entry) = entry {
        validate_entry_index(prev_log_index, entry.index)?;
    }
    Ok(())
}

fn validate_entry_index(prev_log_index: u64, index: u64) -> Result<(), Error> {
    if prev_log_index.checked_add(1) != Some(index) {
        return Err(Error::InvalidEntries);
    }
    Ok(())
}

fn message_checksum(bytes: &[u8]) -> u32 {
    crc32c_append(
        crc32c(&bytes[..CHECKSUM_OFFSET]),
        &bytes[CHECKSUM_OFFSET + size_of::<U32>()..],
    )
}
