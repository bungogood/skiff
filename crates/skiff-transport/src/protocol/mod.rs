//! Skiff's bounded, checksummed wire protocol.
//!
//! The common prefix is magic, version, kind, and term. The kind determines
//! the fields that follow. A data frame carries one append or a contiguous
//! run with a shared entry term and length-prefixed commands.

use std::collections::VecDeque;

use bytes::{Buf, BufMut};
use crc32c::crc32c;
use skiff_core::{Entry, LogPosition, Message};
use thiserror::Error;

use crate::Frame;

/// Maximum UDP payload for IPv6 with a 1,500-byte MTU and no extension headers.
pub const MAX_DATAGRAM_BYTES: usize = 1452;
/// Framing bytes for an append containing a command, including its CRC.
pub const APPEND_OVERHEAD_BYTES: usize = COMMON_BYTES + 4 * INDEX_BYTES;
/// Maximum command size when one entry occupies a complete datagram.
pub const MAX_COMMAND_BYTES: usize = MAX_DATAGRAM_BYTES - APPEND_OVERHEAD_BYTES;
/// Minimum configurable frame limit, allowing for the largest batch header and a command length.
pub const MIN_APPEND_FRAME_BYTES: usize = BATCH_OVERHEAD + INDEX_BYTES + LENGTH_BYTES;

const MAGIC: &[u8; 2] = b"SK";

const VERSION: u8 = 10;
const TAG_BYTES: usize = MAGIC.len() + size_of_val(&VERSION) + size_of::<u8>();
const INDEX_BYTES: usize = size_of::<u64>();
const CRC_BYTES: usize = size_of::<u32>();
const COMMON_BYTES: usize = TAG_BYTES + INDEX_BYTES + CRC_BYTES;
const LENGTH_BYTES: usize = size_of::<u16>();
const BATCH_OVERHEAD: usize = COMMON_BYTES + 3 * INDEX_BYTES + LENGTH_BYTES;
// Bound the number of logical messages processed per packet.
const MAX_BATCH_ENTRIES: u16 = 256;

fn batch_header_len(inherited: bool) -> usize {
    BATCH_OVERHEAD - CRC_BYTES + usize::from(inherited) * INDEX_BYTES
}

const REQUEST_VOTE: u8 = 1;
const VOTE_GRANTED: u8 = 2;
const VOTE_DENIED: u8 = 3;
const HEARTBEAT: u8 = 4;
const DATA_APPEND: u8 = 5;
const APPEND_ACCEPTED: u8 = 6;
const APPEND_REJECTED: u8 = 7;
const APPEND_RECEIPT: u8 = 8;
const APPEND_GAP: u8 = 9;
// Current-term batches omit the shared entry term. Inherited batches carry it once.
// Kinds 10 and 12 are retired.
const DATA_BATCH_CURRENT: u8 = 11;
const DATA_BATCH_INHERITED: u8 = 13;
const APPEND_PROBE: u8 = 14;
const SNAPSHOT_OFFER: u8 = 15;

pub(crate) fn multicast_data_kind(kind: u8) -> bool {
    kind == DATA_APPEND || kind == DATA_BATCH_CURRENT || kind == DATA_BATCH_INHERITED
}

pub(crate) fn multicast_data_frame(frame: &[u8]) -> bool {
    frame_kind(frame).is_some_and(multicast_data_kind)
}

pub(crate) fn snapshot_offer_frame(frame: &[u8]) -> bool {
    frame_kind(frame) == Some(SNAPSHOT_OFFER)
}

fn frame_kind(frame: &[u8]) -> Option<u8> {
    let [magic @ .., VERSION, kind] = frame.first_chunk::<TAG_BYTES>()? else {
        return None;
    };
    (magic == MAGIC).then_some(*kind)
}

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

fn single_body_metadata_bytes(kind: u8) -> Result<usize, Error> {
    let fields = match kind {
        VOTE_GRANTED | VOTE_DENIED => 0,
        APPEND_RECEIPT | APPEND_PROBE => 1,
        REQUEST_VOTE | APPEND_ACCEPTED | APPEND_REJECTED | APPEND_GAP | SNAPSHOT_OFFER => 2,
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
    let (kind, term, fields, command): (_, _, &[u64], &[u8]) = match message {
        Message::RequestVote {
            term,
            last_log_index,
            last_log_term,
        } => (REQUEST_VOTE, *term, &[*last_log_index, *last_log_term], &[]),
        Message::VoteResponse { term, granted } => (
            if *granted { VOTE_GRANTED } else { VOTE_DENIED },
            *term,
            &[],
            &[],
        ),
        Message::AppendEntries {
            term,
            prev_log_index,
            prev_log_term,
            leader_commit,
            entry,
        } => match entry {
            Some(entry) => {
                validate_append(*prev_log_index, entry, MAX_DATAGRAM_BYTES)?;
                (
                    DATA_APPEND,
                    *term,
                    &[*prev_log_index, *prev_log_term, *leader_commit, entry.term],
                    &entry.command,
                )
            }
            None => (
                HEARTBEAT,
                *term,
                &[*prev_log_index, *prev_log_term, *leader_commit],
                &[],
            ),
        },
        Message::AppendResponse {
            term,
            accepted,
            match_index,
            retry_index,
        } => (
            if *accepted {
                APPEND_ACCEPTED
            } else {
                APPEND_REJECTED
            },
            *term,
            &[*match_index, *retry_index],
            &[],
        ),
        Message::AppendReceipt { term, through } => (APPEND_RECEIPT, *term, &[*through], &[]),
        Message::AppendProbe { term, through } => (APPEND_PROBE, *term, &[*through], &[]),
        Message::SnapshotOffer { term, position } => {
            (SNAPSHOT_OFFER, *term, &[position.index, position.term], &[])
        }
        Message::AppendGap {
            term,
            first,
            through,
        } => {
            if *first == 0 || first > through {
                return Err(Error::InvalidFields);
            }
            (APPEND_GAP, *term, &[*first, *through], &[])
        }
    };
    Ok(encode_fields(kind, term, fields, command))
}

fn validate_append(previous: u64, entry: &Entry, frame_limit: usize) -> Result<(), Error> {
    if previous.checked_add(1) != Some(entry.index) {
        return Err(Error::InvalidEntries);
    }
    if entry.command.len() > frame_limit - APPEND_OVERHEAD_BYTES {
        return Err(Error::InvalidLength);
    }
    Ok(())
}

fn encode_fields(kind: u8, term: u64, fields: &[u64], command: &[u8]) -> Frame {
    let mut bytes = Vec::with_capacity(COMMON_BYTES + size_of_val(fields) + command.len());
    encode_header(&mut bytes, kind, term);
    for &field in fields {
        bytes.put_u64(field);
    }
    bytes.extend_from_slice(command);
    finish_frame(bytes)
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

/// Packs a contiguous run of appends without waiting for additional entries.
pub struct AppendBatch {
    term: u64,
    prev_log_index: u64,
    prev_log_term: u64,
    leader_commit: u64,
    first: Entry,
    last_index: u64,
    count: u16,
    frame_limit: usize,
    bytes: Vec<u8>,
}

impl AppendBatch {
    /// Returns the leader term and first log index covered by the batch.
    #[must_use]
    pub fn start_position(&self) -> (u64, u64) {
        (self.term, self.first.index)
    }

    /// Starts a packet with one data append.
    ///
    /// # Errors
    ///
    /// Returns an error if the message is not a valid single data append.
    pub fn new(first: Message) -> Result<Self, Error> {
        Self::with_frame_limit(first, MAX_DATAGRAM_BYTES)
    }

    /// Starts a packet with a custom limit on the encoded frame size.
    ///
    /// # Errors
    ///
    /// Returns an error if the limit is outside the supported range or the
    /// message is not a valid single data append that fits the limit.
    pub fn with_frame_limit(first: Message, frame_limit: usize) -> Result<Self, Error> {
        if !(MIN_APPEND_FRAME_BYTES..=MAX_DATAGRAM_BYTES).contains(&frame_limit) {
            return Err(Error::InvalidLength);
        }
        let Message::AppendEntries {
            term,
            prev_log_index,
            prev_log_term,
            leader_commit,
            entry: Some(first),
        } = first
        else {
            return Err(Error::InvalidFields);
        };
        validate_append(prev_log_index, &first, frame_limit)?;
        Ok(Self {
            term,
            prev_log_index,
            prev_log_term,
            leader_commit,
            last_index: first.index,
            count: 1,
            frame_limit,
            bytes: Vec::new(),
            first,
        })
    }

    /// Appends a complete record if its metadata matches and it fits the MTU.
    pub fn try_push(&mut self, next: &Message) -> bool {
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
        let first = &self.first;
        let inherited = first.term != self.term;
        let used = if self.count == 1 {
            batch_header_len(inherited) + CRC_BYTES + LENGTH_BYTES + first.command.len()
        } else {
            self.bytes.len() + CRC_BYTES
        };
        if self.term != *next_term
            || self.leader_commit != *next_commit
            || *next_prev != self.last_index
            || *next_prev_term != first.term
            || entry.term != first.term
            || entry.command.len() > self.frame_limit - APPEND_OVERHEAD_BYTES
            || self.count == MAX_BATCH_ENTRIES
            || self.last_index.checked_add(1) != Some(entry.index)
            || self
                .frame_limit
                .checked_sub(used + LENGTH_BYTES)
                .is_none_or(|remaining| entry.command.len() > remaining)
        {
            return false;
        }
        if self.count == 1 {
            let kind = if inherited {
                DATA_BATCH_INHERITED
            } else {
                DATA_BATCH_CURRENT
            };
            self.bytes = Vec::with_capacity(self.frame_limit);
            encode_header(&mut self.bytes, kind, self.term);
            self.bytes.put_u64(self.prev_log_index);
            self.bytes.put_u64(self.prev_log_term);
            self.bytes.put_u64(self.leader_commit);
            self.bytes.put_u16(0); // Filled at finish.
            if inherited {
                self.bytes.put_u64(first.term);
            }
            put_command(&mut self.bytes, &first.command);
        }
        put_command(&mut self.bytes, &entry.command);
        self.last_index = entry.index;
        self.count += 1;
        true
    }

    /// Returns the MTU-sized packet and its logical append count.
    ///
    /// # Panics
    ///
    /// Panics if the private builder state violates its validated packet layout.
    pub fn finish(mut self) -> (Frame, usize) {
        let frame = if self.count == 1 {
            encode_fields(
                DATA_APPEND,
                self.term,
                &[
                    self.prev_log_index,
                    self.prev_log_term,
                    self.leader_commit,
                    self.first.term,
                ],
                &self.first.command,
            )
        } else {
            set_batch_count(&mut self.bytes, self.count);
            finish_frame(self.bytes)
        };
        (frame, usize::from(self.count))
    }
}

fn set_batch_count(bytes: &mut [u8], count: u16) {
    let offset = BATCH_OVERHEAD - CRC_BYTES - LENGTH_BYTES;
    bytes[offset..offset + LENGTH_BYTES].copy_from_slice(&count.to_be_bytes());
}

fn put_command(bytes: &mut Vec<u8>, command: &[u8]) {
    bytes.put_u16(u16::try_from(command.len()).expect("command fits the MTU"));
    bytes.extend_from_slice(command);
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
    let mut rest = VecDeque::new();
    let first = decode_packet_into(frame, &mut rest)?;
    Ok((first, rest.into()))
}

/// Decodes a packet, reusing the caller's buffer for remaining appends.
///
/// # Errors
///
/// Returns an error for malformed frames, leaving `rest` empty.
pub fn decode_packet_into(frame: Frame, rest: &mut VecDeque<Message>) -> Result<Message, Error> {
    rest.clear();
    decode_packet_inner(frame, rest).inspect_err(|_| rest.clear())
}

fn decode_packet_inner(frame: Frame, rest: &mut VecDeque<Message>) -> Result<Message, Error> {
    let bytes = frame.as_ref();
    if !(COMMON_BYTES..=MAX_DATAGRAM_BYTES).contains(&bytes.len()) {
        return Err(Error::InvalidLength);
    }
    let kind = frame_kind(bytes).ok_or(Error::InvalidIdentity)?;
    let payload_end = bytes.len() - CRC_BYTES;
    if crc32c(&bytes[..payload_end]) != (&bytes[payload_end..]).get_u32() {
        return Err(Error::Checksum);
    }
    let inherited = match kind {
        DATA_BATCH_CURRENT => false,
        DATA_BATCH_INHERITED => true,
        _ => return decode_single(frame, kind, payload_end),
    };
    decode_batch(&frame, payload_end, inherited, rest)
}

fn decode_single(frame: Frame, kind: u8, payload_end: usize) -> Result<Message, Error> {
    let metadata_bytes = single_body_metadata_bytes(kind)?;
    let mut payload = &frame.as_ref()[TAG_BYTES..payload_end];
    let term = payload.get_u64();
    if payload.len() < metadata_bytes || (kind != DATA_APPEND && payload.len() != metadata_bytes) {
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
                    let mut command = frame;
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
        APPEND_PROBE => Ok(Message::AppendProbe {
            term,
            through: payload.get_u64(),
        }),
        SNAPSHOT_OFFER => Ok(Message::SnapshotOffer {
            term,
            position: LogPosition {
                index: payload.get_u64(),
                term: payload.get_u64(),
            },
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

fn decode_batch(
    frame: &Frame,
    payload_end: usize,
    inherited: bool,
    rest: &mut VecDeque<Message>,
) -> Result<Message, Error> {
    if payload_end < batch_header_len(inherited) {
        return Err(Error::InvalidLength);
    }
    let mut payload = &frame.as_ref()[TAG_BYTES..payload_end];
    let term = payload.get_u64();
    let mut prev_log_index = payload.get_u64();
    let mut prev_log_term = payload.get_u64();
    let leader_commit = payload.get_u64();
    let count = payload.get_u16();
    if !(2..=MAX_BATCH_ENTRIES).contains(&count) {
        return Err(Error::InvalidLength);
    }
    let entry_term = if inherited { payload.get_u64() } else { term };
    let count = usize::from(count);
    if count * LENGTH_BYTES > payload.len() {
        return Err(Error::InvalidLength);
    }
    let mut read_record = || {
        let len = usize::from(payload.try_get_u16().map_err(|_| Error::InvalidLength)?);
        if len > MAX_COMMAND_BYTES || payload.len() < len {
            return Err(Error::InvalidLength);
        }
        let start = payload_end - payload.len();
        let command = frame.slice(start..start + len);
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
    rest.reserve(count - 1);
    for _ in 1..count {
        rest.push_back(read_record()?);
    }
    if !payload.is_empty() {
        return Err(Error::InvalidLength);
    }
    Ok(first)
}
