//! Skiff's bounded, checksummed wire protocol.
//!
//! The common prefix is magic, version, kind, and term. The kind determines
//! the fields that follow. A data frame carries a nonempty contiguous run
//! with a shared entry term and length-prefixed commands. The trailer binds
//! every message to the cluster's frame budget.

use bytes::{Buf, BufMut};
use crc32c::crc32c;
use skiff_core::{Entry, LogIndex, LogPosition, Message, Term};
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

/// Peeks at an append batch's term for scheduling only. The caller must
/// decode and validate the full frame before acting on the term.
#[must_use]
pub fn append_data_term(frame: &[u8]) -> Option<Term> {
    if !multicast_data_kind(frame_kind(frame)?) {
        return None;
    }
    let term = frame.get(TAG_BYTES..TAG_BYTES + INDEX_BYTES)?;
    Some(Term::from_be_bytes(term.try_into().ok()?))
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
                return encode_append_prefix(
                    *term,
                    LogPosition {
                        index: *prev_log_index,
                        term: *prev_log_term,
                    },
                    *leader_commit,
                    core::slice::from_ref(entry),
                    frame_limit,
                )
                .map(|(frame, _)| frame);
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

/// Encode as many consecutive entries as fit in one `AppendEntries` frame.
/// Returns the encoded frame and the number of entries it covers.
///
/// # Errors
///
/// Returns an error if the range is empty or its first entry cannot be encoded.
pub fn encode_append_prefix(
    term: Term,
    previous: LogPosition,
    leader_commit: LogIndex,
    entries: &[Entry],
    frame_limit: usize,
) -> Result<(Frame, usize), Error> {
    validate_frame_limit(frame_limit)?;
    let (first, rest) = entries.split_first().ok_or(Error::InvalidFields)?;
    if previous.index.checked_add(1) != Some(first.index) {
        return Err(Error::InvalidEntries);
    }
    let max_command_bytes = frame_limit - APPEND_OVERHEAD_BYTES;
    if first.command.len() > max_command_bytes {
        return Err(Error::InvalidLength);
    }
    let inherited = first.term != term;
    let mut used = append_overhead(inherited) + first.command.len();
    let mut count = 1_u16;
    for entry in rest.iter().take(usize::from(MAX_BATCH_ENTRIES - 1)) {
        if entry.term != first.term
            || first.index.checked_add(u64::from(count)) != Some(entry.index)
            || entry.command.len() > max_command_bytes
            || used + LENGTH_BYTES + entry.command.len() > frame_limit
        {
            break;
        }
        used += LENGTH_BYTES + entry.command.len();
        count += 1;
    }
    let kind = if inherited {
        DATA_BATCH_INHERITED
    } else {
        DATA_BATCH_CURRENT
    };
    let mut bytes = Vec::with_capacity(used);
    encode_header(&mut bytes, kind, term);
    bytes.put_u64(previous.index);
    bytes.put_u64(previous.term);
    bytes.put_u64(leader_commit);
    bytes.put_u16(count);
    if inherited {
        bytes.put_u64(first.term);
    }
    for entry in &entries[..usize::from(count)] {
        bytes.put_u16(u16::try_from(entry.command.len()).map_err(|_| Error::InvalidLength)?);
        bytes.extend_from_slice(&entry.command);
    }
    Ok((finish_frame(bytes, frame_limit), usize::from(count)))
}

/// Checks a frame carrying exactly one message.
///
/// # Errors
///
/// Returns an error for a malformed frame or a frame carrying multiple entries.
pub fn decode(frame: Frame) -> Result<Message, Error> {
    let (first, rest) = decode_frame(frame, None)?;
    if rest.is_some() {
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
    let (first, rest) = decode_frame(frame, None)?;
    Ok((first, rest.into_iter().flatten().collect()))
}

/// Validates the entire frame and returns its first message and any remaining appends.
/// A voter supplies its local cluster budget; diagnostics may inspect any budget.
///
/// # Errors
///
/// Returns an error for malformed frames or mismatched budgets.
pub fn decode_frame(
    frame: Frame,
    expected_frame_limit: Option<usize>,
) -> Result<(Message, Option<AppendMessages>), Error> {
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
        _ => {
            return decode_control(&bytes[TAG_BYTES..payload_end], kind)
                .map(|message| (message, None));
        }
    };
    decode_batch(
        frame,
        payload_end,
        inherited,
        frame_limit - APPEND_OVERHEAD_BYTES,
    )
}

fn decode_control(mut payload: &[u8], kind: u8) -> Result<Message, Error> {
    let term = payload.get_u64();
    let mut field = || payload.try_get_u64().map_err(|_| Error::InvalidLength);
    let message = match kind {
        REQUEST_VOTE => Message::RequestVote {
            term,
            last_log_index: field()?,
            last_log_term: field()?,
        },
        VOTE_GRANTED | VOTE_DENIED => Message::VoteResponse {
            term,
            granted: kind == VOTE_GRANTED,
        },
        HEARTBEAT => Message::AppendEntries {
            term,
            prev_log_index: field()?,
            prev_log_term: field()?,
            leader_commit: field()?,
            entry: None,
        },
        APPEND_ACCEPTED | APPEND_REJECTED => Message::AppendResponse {
            term,
            accepted: kind == APPEND_ACCEPTED,
            match_index: field()?,
            retry_index: field()?,
        },
        APPEND_RECEIPT => Message::AppendReceipt {
            term,
            through: field()?,
        },
        APPEND_PROBE => Message::AppendProbe {
            term,
            through: field()?,
        },
        SNAPSHOT_OFFER => Message::SnapshotOffer {
            term,
            position: LogPosition {
                index: field()?,
                term: field()?,
            },
        },
        APPEND_GAP => Message::AppendGap {
            term,
            first: field()?,
            through: field()?,
        },
        _ => return Err(Error::UnknownKind),
    };
    if !payload.is_empty() {
        return Err(Error::InvalidLength);
    }
    if matches!(message, Message::AppendGap { first, through, .. } if first == 0 || first > through)
    {
        return Err(Error::InvalidFields);
    }
    Ok(message)
}

fn decode_batch(
    mut payload: Frame,
    payload_end: usize,
    inherited: bool,
    command_limit: usize,
) -> Result<(Message, Option<AppendMessages>), Error> {
    if payload_end + TRAILER_BYTES < append_overhead(inherited) {
        return Err(Error::InvalidLength);
    }
    payload.truncate(payload_end);
    payload.advance(TAG_BYTES);
    let term = payload.get_u64();
    let previous = LogPosition {
        index: payload.get_u64(),
        term: payload.get_u64(),
    };
    let leader_commit = payload.get_u64();
    let count = payload.get_u16();
    if !(1..=MAX_BATCH_ENTRIES).contains(&count) {
        return Err(Error::InvalidLength);
    }
    let entry_term = if inherited { payload.get_u64() } else { term };
    let mut records = payload.as_ref();
    if usize::from(count) * LENGTH_BYTES > records.len() {
        return Err(Error::InvalidLength);
    }
    // Check every boundary before exposing any part of this frame to Raft.
    for offset in 1..=count {
        let len = usize::from(records.try_get_u16().map_err(|_| Error::InvalidLength)?);
        if len > command_limit || records.len() < len {
            return Err(Error::InvalidLength);
        }
        records.advance(len);
        previous
            .index
            .checked_add(u64::from(offset))
            .ok_or(Error::InvalidEntries)?;
    }
    if !records.is_empty() {
        return Err(Error::InvalidLength);
    }
    let mut messages = AppendMessages {
        payload,
        term,
        previous,
        leader_commit,
        entry_term,
    };
    let first = messages.next().expect("validated nonempty batch");
    Ok((first, (!messages.is_empty()).then_some(messages)))
}

/// Remaining append messages in a validated frame. Commands share the frame's
/// allocation, including when the iterator is paused for WAL credit.
#[derive(Debug)]
pub struct AppendMessages {
    payload: Frame,
    term: Term,
    previous: LogPosition,
    leader_commit: LogIndex,
    entry_term: Term,
}

impl AppendMessages {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.payload.is_empty()
    }

    /// Read the next entry directly when its predecessor has already matched.
    pub fn next_entry(&mut self) -> Option<Entry> {
        if self.is_empty() {
            return None;
        }
        let len = usize::from(self.payload.get_u16());
        let index = self.previous.index + 1;
        self.previous = LogPosition {
            index,
            term: self.entry_term,
        };
        Some(Entry {
            index,
            term: self.entry_term,
            command: self.payload.split_to(len),
        })
    }
}

impl Iterator for AppendMessages {
    type Item = Message;

    fn next(&mut self) -> Option<Self::Item> {
        let previous = self.previous;
        let entry = self.next_entry()?;
        Some(Message::AppendEntries {
            term: self.term,
            prev_log_index: previous.index,
            prev_log_term: previous.term,
            leader_commit: self.leader_commit,
            entry: Some(entry),
        })
    }
}
