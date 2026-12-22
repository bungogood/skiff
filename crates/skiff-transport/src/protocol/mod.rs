//! Skiff's bounded, checksummed wire protocol.
//!
//! The common prefix is magic, version, kind, and term. The kind determines
//! the fields that follow. A data frame carries one append or a contiguous
//! run of length-prefixed entries under one header and checksum.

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

const MAGIC: &[u8; 4] = b"SKIF";
const VERSION: u8 = 6;
const TAG_BYTES: usize = 6;
const INDEX_BYTES: usize = size_of::<u64>();
const CRC_BYTES: usize = size_of::<u32>();
const COMMON_BYTES: usize = TAG_BYTES + INDEX_BYTES + CRC_BYTES;
const LENGTH_BYTES: usize = size_of::<u16>();
const BATCH_OVERHEAD: usize = COMMON_BYTES + 3 * INDEX_BYTES + LENGTH_BYTES;
const RECORD_OVERHEAD: usize = INDEX_BYTES + LENGTH_BYTES;

const REQUEST_VOTE: u8 = 1;
const VOTE_GRANTED: u8 = 2;
const VOTE_DENIED: u8 = 3;
const HEARTBEAT: u8 = 4;
const DATA_APPEND: u8 = 5;
const APPEND_ACCEPTED: u8 = 6;
const APPEND_REJECTED: u8 = 7;
const APPEND_RECEIPT: u8 = 8;
const APPEND_GAP: u8 = 9;
const DATA_BATCH: u8 = 10;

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
    encode_header(&mut bytes, kind, term);
    encode_body(message, &mut bytes);
    Ok(finish_frame(bytes))
}

fn encode_header(bytes: &mut Vec<u8>, kind: u8, term: u64) {
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&[VERSION, kind]);
    bytes.put_u64(term);
}

fn finish_frame(mut bytes: Vec<u8>) -> Frame {
    let checksum = crc32c(&bytes);
    bytes.put_u32(checksum);
    bytes.into()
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

/// Packs a contiguous run of appends without waiting for additional entries.
pub struct AppendBatch {
    first: Message,
    last_index: u64,
    last_term: u64,
    count: u16,
    bytes: Vec<u8>,
}

impl AppendBatch {
    /// Starts a packet with one data append.
    ///
    /// # Errors
    ///
    /// Returns an error if the message is not a valid single data append.
    pub fn new(first: Message) -> Result<Self, Error> {
        let Message::AppendEntries {
            prev_log_index,
            entry: Some(entry),
            ..
        } = &first
        else {
            return Err(Error::InvalidFields);
        };
        if prev_log_index.checked_add(1) != Some(entry.index) {
            return Err(Error::InvalidEntries);
        }
        if entry.command.len() > MAX_COMMAND_BYTES {
            return Err(Error::InvalidLength);
        }
        Ok(Self {
            last_index: entry.index,
            last_term: entry.term,
            count: 1,
            bytes: Vec::new(),
            first,
        })
    }

    /// Appends a complete record if its metadata matches and it fits the MTU.
    pub fn try_push(&mut self, next: &Message) -> bool {
        let Message::AppendEntries {
            term,
            prev_log_index,
            prev_log_term,
            leader_commit,
            entry: Some(first),
        } = &self.first
        else {
            unreachable!("a batch starts with a data append");
        };
        let Message::AppendEntries {
            term: next_term,
            prev_log_index: next_prev,
            prev_log_term: next_prev_term,
            leader_commit: next_commit,
            entry: Some(entry),
        } = next
        else {
            return false;
        };
        let used = if self.count == 1 {
            BATCH_OVERHEAD + RECORD_OVERHEAD + first.command.len()
        } else {
            self.bytes.len() + CRC_BYTES
        };
        if term != next_term
            || leader_commit != next_commit
            || *next_prev != self.last_index
            || *next_prev_term != self.last_term
            || self.last_index.checked_add(1) != Some(entry.index)
            || MAX_DATAGRAM_BYTES
                .checked_sub(used + RECORD_OVERHEAD)
                .is_none_or(|remaining| entry.command.len() > remaining)
        {
            return false;
        }
        if self.count == 1 {
            self.bytes = Vec::with_capacity(MAX_DATAGRAM_BYTES);
            encode_header(&mut self.bytes, DATA_BATCH, *term);
            self.bytes.put_u64(*prev_log_index);
            self.bytes.put_u64(*prev_log_term);
            self.bytes.put_u64(*leader_commit);
            self.bytes.put_u16(0); // Filled at finish.
            Self::put_record(&mut self.bytes, first);
        }
        Self::put_record(&mut self.bytes, entry);
        self.last_index = entry.index;
        self.last_term = entry.term;
        self.count += 1;
        true
    }

    fn put_record(bytes: &mut Vec<u8>, entry: &Entry) {
        bytes.put_u64(entry.term);
        bytes.put_u16(u16::try_from(entry.command.len()).expect("command fits the MTU"));
        bytes.extend_from_slice(&entry.command);
    }

    /// Returns the packet and the number of logical appends it carries.
    ///
    /// # Panics
    ///
    /// Panics if the private builder state violates its validated packet layout.
    #[must_use]
    pub fn finish(mut self) -> (Frame, usize) {
        if self.count == 1 {
            return (encode(&self.first).expect("validated single append"), 1);
        }
        let count_offset = BATCH_OVERHEAD - CRC_BYTES - LENGTH_BYTES;
        self.bytes[count_offset..count_offset + LENGTH_BYTES]
            .copy_from_slice(&self.count.to_be_bytes());
        (finish_frame(self.bytes), usize::from(self.count))
    }
}

/// Checks a frame carrying exactly one message.
///
/// # Errors
///
/// Returns an error for a malformed frame or a frame carrying multiple entries.
pub fn decode(frame: Frame) -> Result<Message, Error> {
    let (first, rest) = decode_packet(frame)?;
    if !rest.is_empty() {
        return Err(Error::InvalidLength);
    }
    Ok(first)
}

/// Checks the complete packet before returning any of its logical messages.
/// Commands share the receive allocation.
///
/// # Errors
///
/// Returns an error for an invalid version, kind, size, checksum, or message body.
pub fn decode_packet(frame: Frame) -> Result<(Message, Vec<Message>), Error> {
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
    if kind == DATA_BATCH {
        return decode_batch(&frame, payload_end);
    }
    decode_single(frame, kind, payload_end).map(|message| (message, Vec::new()))
}

fn decode_single(frame: Frame, kind: u8, payload_end: usize) -> Result<Message, Error> {
    let fixed = fixed_body_bytes(kind)?;
    let mut payload = &frame.as_ref()[TAG_BYTES..payload_end];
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

fn decode_batch(frame: &Frame, payload_end: usize) -> Result<(Message, Vec<Message>), Error> {
    if frame.len() < BATCH_OVERHEAD + 2 * RECORD_OVERHEAD {
        return Err(Error::InvalidLength);
    }
    let mut payload = &frame.as_ref()[TAG_BYTES..payload_end];
    let term = payload.get_u64();
    let mut prev_log_index = payload.get_u64();
    let mut prev_log_term = payload.get_u64();
    let leader_commit = payload.get_u64();
    let count = usize::from(payload.get_u16());
    if count < 2 || count > payload.len() / RECORD_OVERHEAD {
        return Err(Error::InvalidLength);
    }
    let mut read_record = || {
        if payload.len() < RECORD_OVERHEAD {
            return Err(Error::InvalidLength);
        }
        let entry_term = payload.get_u64();
        let len = usize::from(payload.get_u16());
        if payload.len() < len {
            return Err(Error::InvalidLength);
        }
        let start = payload_end - payload.len();
        let command = frame.slice(start..start + len).into_bytes();
        payload.advance(len);
        let index = prev_log_index.checked_add(1).ok_or(Error::InvalidEntries)?;
        let message = Message::AppendEntries {
            term,
            prev_log_index,
            prev_log_term,
            leader_commit,
            entry: Some(Entry {
                index,
                term: entry_term,
                command,
            }),
        };
        prev_log_index = index;
        prev_log_term = entry_term;
        Ok(message)
    };
    let first = read_record()?;
    let mut rest = Vec::with_capacity(count - 1);
    for _ in 1..count {
        rest.push(read_record()?);
    }
    if !payload.is_empty() {
        return Err(Error::InvalidLength);
    }
    Ok((first, rest))
}
