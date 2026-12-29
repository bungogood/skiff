//! Skiff's bounded, checksummed wire protocol.
//!
//! The common prefix is magic, version, kind, and term. The kind determines
//! the fields that follow. A data frame carries a nonempty contiguous run
//! with a shared entry term and length-prefixed commands. The trailer binds
//! every message to the cluster's frame budget.

use std::collections::VecDeque;

use bytes::{Buf, BufMut};
use crc32c::crc32c;
use skiff_core::{Entry, LogPosition, Message};
use thiserror::Error;

use crate::Frame;

/// Maximum UDP payload for IPv6 with a 1,500-byte MTU and no extension headers.
pub const MAX_DATAGRAM_BYTES: usize = 1452;
/// Worst-case framing bytes for a one-entry append, including its CRC.
pub const APPEND_OVERHEAD_BYTES: usize = append_overhead(true);
/// Maximum command size that fits even when inherited by a later leader.
pub const MAX_COMMAND_BYTES: usize = MAX_DATAGRAM_BYTES - APPEND_OVERHEAD_BYTES;

const MAGIC: &[u8; 2] = b"SK";

const VERSION: u8 = 13;
const TAG_BYTES: usize = MAGIC.len() + size_of_val(&VERSION) + size_of::<u8>();
const INDEX_BYTES: usize = size_of::<u64>();
const CRC_BYTES: usize = size_of::<u32>();
const LENGTH_BYTES: usize = size_of::<u16>();
const TRAILER_BYTES: usize = LENGTH_BYTES + CRC_BYTES;
const COMMON_BYTES: usize = TAG_BYTES + INDEX_BYTES + TRAILER_BYTES;
const BATCH_OVERHEAD: usize = COMMON_BYTES + 3 * INDEX_BYTES + LENGTH_BYTES;
// Bound the number of logical messages processed per packet.
const MAX_BATCH_ENTRIES: u16 = 256;

const fn append_overhead(inherited: bool) -> usize {
    BATCH_OVERHEAD + inherited as usize * INDEX_BYTES + LENGTH_BYTES
}

const REQUEST_VOTE: u8 = 1;
const VOTE_GRANTED: u8 = 2;
const VOTE_DENIED: u8 = 3;
const HEARTBEAT: u8 = 4;
const APPEND_ACCEPTED: u8 = 6;
const APPEND_REJECTED: u8 = 7;
const APPEND_RECEIPT: u8 = 8;
const APPEND_GAP: u8 = 9;
// Current-term batches omit the shared entry term. Inherited batches carry it once.
const DATA_BATCH_CURRENT: u8 = 11;
const DATA_BATCH_INHERITED: u8 = 13;
const APPEND_PROBE: u8 = 14;
const SNAPSHOT_OFFER: u8 = 15;

pub(crate) fn multicast_data_kind(kind: u8) -> bool {
    kind == DATA_BATCH_CURRENT || kind == DATA_BATCH_INHERITED
}

/// Classifies the wire tag for scheduling. The frame still needs full decoding.
#[must_use]
pub fn append_data_frame(frame: &[u8]) -> bool {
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
    #[error("peer declares a {peer}-byte cluster frame budget; local budget is {local} bytes")]
    FrameBudgetMismatch { peer: usize, local: usize },
}

fn control_metadata_bytes(kind: u8) -> Result<usize, Error> {
    let fields = match kind {
        VOTE_GRANTED | VOTE_DENIED => 0,
        APPEND_RECEIPT | APPEND_PROBE => 1,
        REQUEST_VOTE | APPEND_ACCEPTED | APPEND_REJECTED | APPEND_GAP | SNAPSHOT_OFFER => 2,
        HEARTBEAT => 3,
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
    encode_with_frame_limit(message, MAX_DATAGRAM_BYTES)
}

/// Encodes a message with the declared cluster frame budget.
///
/// # Errors
///
/// Returns an error for an invalid frame budget or message.
pub fn encode_with_frame_limit(message: &Message, frame_limit: usize) -> Result<Frame, Error> {
    validate_frame_limit(frame_limit)?;
    let (kind, term, fields): (_, _, &[u64]) = match message {
        Message::RequestVote {
            term,
            last_log_index,
            last_log_term,
        } => (REQUEST_VOTE, *term, &[*last_log_index, *last_log_term]),
        Message::VoteResponse { term, granted } => (
            if *granted { VOTE_GRANTED } else { VOTE_DENIED },
            *term,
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
                validate_append(*prev_log_index, entry, frame_limit)?;
                return Ok(finish_frame(
                    start_append_frame(
                        *term,
                        [*prev_log_index, *prev_log_term, *leader_commit],
                        entry,
                        0,
                    ),
                    frame_limit,
                ));
            }
            None => (
                HEARTBEAT,
                *term,
                &[*prev_log_index, *prev_log_term, *leader_commit],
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
        ),
        Message::AppendReceipt { term, through } => (APPEND_RECEIPT, *term, &[*through]),
        Message::AppendProbe { term, through } => (APPEND_PROBE, *term, &[*through]),
        Message::SnapshotOffer { term, position } => {
            (SNAPSHOT_OFFER, *term, &[position.index, position.term])
        }
        Message::AppendGap {
            term,
            first,
            through,
        } => {
            if *first == 0 || first > through {
                return Err(Error::InvalidFields);
            }
            (APPEND_GAP, *term, &[*first, *through])
        }
    };
    let mut bytes = Vec::with_capacity(COMMON_BYTES + size_of_val(fields));
    encode_header(&mut bytes, kind, term);
    for &field in fields {
        bytes.put_u64(field);
    }
    Ok(finish_frame(bytes, frame_limit))
}

fn validate_frame_limit(frame_limit: usize) -> Result<(), Error> {
    if !(APPEND_OVERHEAD_BYTES..=MAX_DATAGRAM_BYTES).contains(&frame_limit) {
        return Err(Error::InvalidLength);
    }
    Ok(())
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

fn encode_header(bytes: &mut Vec<u8>, kind: u8, term: u64) {
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&[VERSION, kind]);
    bytes.put_u64(term);
}

fn finish_frame(mut bytes: Vec<u8>, frame_limit: usize) -> Frame {
    bytes.put_u16(u16::try_from(frame_limit).expect("bounded frame budget"));
    let checksum = crc32c(&bytes);
    bytes.put_u32(checksum);
    bytes.into()
}

fn start_append_frame(term: u64, previous: [u64; 3], first: &Entry, reserve: usize) -> Vec<u8> {
    let inherited = first.term != term;
    let kind = if inherited {
        DATA_BATCH_INHERITED
    } else {
        DATA_BATCH_CURRENT
    };
    let mut bytes =
        Vec::with_capacity(reserve.max(append_overhead(inherited) + first.command.len()));
    encode_header(&mut bytes, kind, term);
    for field in previous {
        bytes.put_u64(field);
    }
    bytes.put_u16(1);
    if inherited {
        bytes.put_u64(first.term);
    }
    put_command(&mut bytes, &first.command);
    bytes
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
        validate_frame_limit(frame_limit)?;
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
        let used = if self.count == 1 {
            append_overhead(first.term != self.term) + first.command.len()
        } else {
            self.bytes.len() + TRAILER_BYTES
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
            self.bytes = self.start_frame(self.frame_limit);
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
        if self.count == 1 {
            self.bytes = self.start_frame(0);
        } else {
            let count_offset = BATCH_OVERHEAD - TRAILER_BYTES - LENGTH_BYTES;
            self.bytes[count_offset..count_offset + LENGTH_BYTES]
                .copy_from_slice(&self.count.to_be_bytes());
        }
        (
            finish_frame(self.bytes, self.frame_limit),
            usize::from(self.count),
        )
    }

    fn start_frame(&self, capacity: usize) -> Vec<u8> {
        start_append_frame(
            self.term,
            [self.prev_log_index, self.prev_log_term, self.leader_commit],
            &self.first,
            capacity,
        )
    }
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
    let first = decode_packet_into(frame, None, &mut rest)?;
    Ok((first, rest.into()))
}

/// Decodes a packet, reusing the caller's buffer for remaining appends.
/// A voter supplies its local cluster budget; diagnostics may inspect any budget.
///
/// # Errors
///
/// Returns an error for malformed frames or mismatched budgets, leaving `rest` empty.
pub fn decode_packet_into(
    frame: Frame,
    expected_frame_limit: Option<usize>,
    rest: &mut VecDeque<Message>,
) -> Result<Message, Error> {
    rest.clear();
    decode_packet_inner(frame, expected_frame_limit, rest).inspect_err(|_| rest.clear())
}

fn decode_packet_inner(
    frame: Frame,
    expected_frame_limit: Option<usize>,
    rest: &mut VecDeque<Message>,
) -> Result<Message, Error> {
    let bytes = frame.as_ref();
    if !(COMMON_BYTES..=MAX_DATAGRAM_BYTES).contains(&bytes.len()) {
        return Err(Error::InvalidLength);
    }
    let kind = frame_kind(bytes).ok_or(Error::InvalidIdentity)?;
    let crc_start = bytes.len() - CRC_BYTES;
    if crc32c(&bytes[..crc_start]) != (&bytes[crc_start..]).get_u32() {
        return Err(Error::Checksum);
    }
    let payload_end = crc_start - LENGTH_BYTES;
    let frame_limit = usize::from((&bytes[payload_end..crc_start]).get_u16());
    validate_frame_limit(frame_limit)?;
    if bytes.len() > frame_limit {
        return Err(Error::InvalidLength);
    }
    if let Some(local) = expected_frame_limit
        && local != frame_limit
    {
        return Err(Error::FrameBudgetMismatch {
            peer: frame_limit,
            local,
        });
    }
    let inherited = match kind {
        DATA_BATCH_CURRENT => false,
        DATA_BATCH_INHERITED => true,
        _ => return decode_control(&bytes[TAG_BYTES..payload_end], kind),
    };
    decode_batch(
        frame,
        payload_end,
        inherited,
        frame_limit - APPEND_OVERHEAD_BYTES,
        rest,
    )
}

fn decode_control(mut payload: &[u8], kind: u8) -> Result<Message, Error> {
    let metadata_bytes = control_metadata_bytes(kind)?;
    let term = payload.get_u64();
    if payload.len() != metadata_bytes {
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
        HEARTBEAT => Ok(Message::AppendEntries {
            term,
            prev_log_index: payload.get_u64(),
            prev_log_term: payload.get_u64(),
            leader_commit: payload.get_u64(),
            entry: None,
        }),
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
    mut payload: Frame,
    payload_end: usize,
    inherited: bool,
    command_limit: usize,
    rest: &mut VecDeque<Message>,
) -> Result<Message, Error> {
    if payload_end + TRAILER_BYTES < append_overhead(inherited) {
        return Err(Error::InvalidLength);
    }
    payload.truncate(payload_end);
    payload.advance(TAG_BYTES);
    let term = payload.get_u64();
    let mut prev_log_index = payload.get_u64();
    let mut prev_log_term = payload.get_u64();
    let leader_commit = payload.get_u64();
    let count = payload.get_u16();
    if !(1..=MAX_BATCH_ENTRIES).contains(&count) {
        return Err(Error::InvalidLength);
    }
    let entry_term = if inherited { payload.get_u64() } else { term };
    let count = usize::from(count);
    if count * LENGTH_BYTES > payload.len() {
        return Err(Error::InvalidLength);
    }
    let mut read_record = || {
        let len = usize::from(payload.try_get_u16().map_err(|_| Error::InvalidLength)?);
        if len > command_limit || payload.len() < len {
            return Err(Error::InvalidLength);
        }
        let command = payload.split_to(len);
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
