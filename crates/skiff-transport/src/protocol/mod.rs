//! Skiff's bounded, checksummed wire protocol.
//!
//! The common prefix is magic, version, kind, and term. The kind determines
//! the fixed fields that follow. Only a data append can have a variable tail:
//! its command extends to the checksum at the end of the frame.

use bytes::{Buf, BufMut};
use crc32c::crc32c;
use skiff_core::{Entry, Message};
use thiserror::Error;

use crate::Frame;

/// Maximum UDP payload for IPv6 with a 1,500-byte MTU and no extension headers.
pub const MAX_DATAGRAM_BYTES: usize = 1452;
/// Framing bytes for an append containing a command, including its CRC.
pub const APPEND_OVERHEAD_BYTES: usize = COMMON_BYTES + 4 * INDEX_BYTES;
/// Maximum command size when one entry occupies a complete datagram.
pub const MAX_COMMAND_BYTES: usize = MAX_DATAGRAM_BYTES - APPEND_OVERHEAD_BYTES;
/// Maximum number of entries represented by the core append message.
pub const MAX_ENTRIES: usize = 1;

const MAGIC: &[u8; 4] = b"SKIF";
const VERSION: u8 = 5;
const TAG_BYTES: usize = 6;
const INDEX_BYTES: usize = size_of::<u64>();
const CRC_BYTES: usize = size_of::<u32>();
const COMMON_BYTES: usize = TAG_BYTES + INDEX_BYTES + CRC_BYTES;

const REQUEST_VOTE: u8 = 1;
const VOTE_GRANTED: u8 = 2;
const VOTE_DENIED: u8 = 3;
const HEARTBEAT: u8 = 4;
const DATA_APPEND: u8 = 5;
const APPEND_ACCEPTED: u8 = 6;
const APPEND_REJECTED: u8 = 7;
const APPEND_RECEIPT: u8 = 8;
const APPEND_GAP: u8 = 9;

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
/// A protocol encoding or validation error.
pub enum Error {
    #[error("message has an invalid or unsupported length")]
    InvalidLength,
    #[error("message has invalid protocol identity or version")]
    InvalidIdentity,
    #[error("message has an unknown kind")]
    UnknownKind,
    #[error("message checksum is invalid")]
    Checksum,
    #[error("message kind has invalid fields")]
    InvalidFields,
    #[error("append entry is not contiguous with its predecessor")]
    InvalidEntries,
}

fn fixed_body_bytes(kind: u8) -> Result<usize, Error> {
    let fields = match kind {
        VOTE_GRANTED | VOTE_DENIED => 0,
        APPEND_RECEIPT => 1,
        REQUEST_VOTE | APPEND_ACCEPTED | APPEND_REJECTED | APPEND_GAP => 2,
        HEARTBEAT => 3,
        DATA_APPEND => 4,
        _ => return Err(Error::UnknownKind),
    };
    Ok(fields * INDEX_BYTES)
}

/// Encodes one bounded, checksummed frame with a single command copy.
///
/// # Errors
///
/// Returns an error for an oversized command, non-contiguous append, or
/// malformed repair range.
pub fn encode(message: &Message) -> Result<Frame, Error> {
    let (kind, term, command_len) = match message {
        Message::RequestVote { term, .. } => (REQUEST_VOTE, *term, 0),
        Message::VoteResponse { term, granted } => {
            (if *granted { VOTE_GRANTED } else { VOTE_DENIED }, *term, 0)
        }
        Message::AppendEntries {
            term,
            prev_log_index,
            entry,
            ..
        } => match entry {
            Some(entry) => {
                if prev_log_index.checked_add(1) != Some(entry.index) {
                    return Err(Error::InvalidEntries);
                }
                if entry.command.len() > MAX_COMMAND_BYTES {
                    return Err(Error::InvalidLength);
                }
                (DATA_APPEND, *term, entry.command.len())
            }
            None => (HEARTBEAT, *term, 0),
        },
        Message::AppendResponse { term, accepted, .. } => (
            if *accepted {
                APPEND_ACCEPTED
            } else {
                APPEND_REJECTED
            },
            *term,
            0,
        ),
        Message::AppendReceipt { term, .. } => (APPEND_RECEIPT, *term, 0),
        Message::AppendGap {
            term,
            first,
            through,
        } => {
            if *first == 0 || first > through {
                return Err(Error::InvalidFields);
            }
            (APPEND_GAP, *term, 0)
        }
    };
    let mut bytes = Vec::with_capacity(COMMON_BYTES + fixed_body_bytes(kind)? + command_len);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&[VERSION, kind]);
    bytes.put_u64(term);
    encode_body(message, &mut bytes);
    let checksum = crc32c(&bytes);
    bytes.put_u32(checksum);
    Ok(bytes.into())
}

fn encode_body(message: &Message, bytes: &mut Vec<u8>) {
    match message {
        Message::RequestVote {
            last_log_index,
            last_log_term,
            ..
        } => {
            bytes.put_u64(*last_log_index);
            bytes.put_u64(*last_log_term);
        }
        Message::VoteResponse { .. } => {}
        Message::AppendEntries {
            prev_log_index,
            prev_log_term,
            leader_commit,
            entry,
            ..
        } => {
            bytes.put_u64(*prev_log_index);
            bytes.put_u64(*prev_log_term);
            bytes.put_u64(*leader_commit);
            if let Some(entry) = entry {
                bytes.put_u64(entry.term);
                bytes.extend_from_slice(&entry.command);
            }
        }
        Message::AppendResponse {
            match_index,
            retry_index,
            ..
        } => {
            bytes.put_u64(*match_index);
            bytes.put_u64(*retry_index);
        }
        Message::AppendReceipt { through, .. } => bytes.put_u64(*through),
        Message::AppendGap { first, through, .. } => {
            bytes.put_u64(*first);
            bytes.put_u64(*through);
        }
    }
}

/// Checks one complete frame. An append command shares the receive allocation.
///
/// # Errors
///
/// Returns an error for an invalid version, kind, size, checksum, or message body.
pub fn decode(frame: Frame) -> Result<Message, Error> {
    let bytes = frame.as_ref();
    if !(COMMON_BYTES..=MAX_DATAGRAM_BYTES).contains(&bytes.len()) {
        return Err(Error::InvalidLength);
    }
    if &bytes[..MAGIC.len()] != MAGIC || bytes[MAGIC.len()] != VERSION {
        return Err(Error::InvalidIdentity);
    }
    let payload_end = bytes.len() - CRC_BYTES;
    if crc32c(&bytes[..payload_end]) != (&bytes[payload_end..]).get_u32() {
        return Err(Error::Checksum);
    }
    let kind = bytes[TAG_BYTES - 1];
    let fixed = fixed_body_bytes(kind)?;
    let mut payload = &bytes[TAG_BYTES..payload_end];
    let term = payload.get_u64();
    if payload.len() < fixed || (kind != DATA_APPEND && payload.len() != fixed) {
        return Err(Error::InvalidLength);
    }
    match kind {
        REQUEST_VOTE => Ok(Message::RequestVote {
            term,
            last_log_index: payload.get_u64(),
            last_log_term: payload.get_u64(),
        }),
        VOTE_GRANTED | VOTE_DENIED => Ok(Message::VoteResponse {
            term,
            granted: kind == VOTE_GRANTED,
        }),
        HEARTBEAT | DATA_APPEND => {
            let prev_log_index = payload.get_u64();
            let prev_log_term = payload.get_u64();
            let leader_commit = payload.get_u64();
            let entry = if kind == DATA_APPEND {
                let index = prev_log_index.checked_add(1).ok_or(Error::InvalidEntries)?;
                let entry_term = payload.get_u64();
                let command = if payload.is_empty() {
                    bytes::Bytes::new()
                } else {
                    let mut command = frame.into_bytes();
                    command.truncate(payload_end);
                    command.advance(APPEND_OVERHEAD_BYTES - CRC_BYTES);
                    command
                };
                Some(Entry {
                    index,
                    term: entry_term,
                    command,
                })
            } else {
                None
            };
            Ok(Message::AppendEntries {
                term,
                prev_log_index,
                prev_log_term,
                leader_commit,
                entry,
            })
        }
        APPEND_ACCEPTED | APPEND_REJECTED => Ok(Message::AppendResponse {
            term,
            accepted: kind == APPEND_ACCEPTED,
            match_index: payload.get_u64(),
            retry_index: payload.get_u64(),
        }),
        APPEND_RECEIPT => Ok(Message::AppendReceipt {
            term,
            through: payload.get_u64(),
        }),
        APPEND_GAP => {
            let first = payload.get_u64();
            let through = payload.get_u64();
            if first == 0 || first > through {
                return Err(Error::InvalidFields);
            }
            Ok(Message::AppendGap {
                term,
                first,
                through,
            })
        }
        _ => Err(Error::UnknownKind),
    }
}
