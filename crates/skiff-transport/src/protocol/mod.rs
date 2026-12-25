//! Skiff's bounded, checksummed wire protocol.
//!
//! The common prefix is magic, version, kind, and term. The kind determines
//! the fields that follow. A data frame carries one append or a contiguous
//! run with a shared entry term and, when possible, an implicit command length.

use std::collections::VecDeque;

use bytes::{Buf, BufMut};
use crc32c::crc32c;
use skiff_core::{Entry, Message};
use thiserror::Error;

use crate::Frame;

mod compressed;

/// Maximum UDP payload for IPv6 with a 1,500-byte MTU and no extension headers.
pub const MAX_DATAGRAM_BYTES: usize = 1452;
/// Framing bytes for an append containing a command, including its CRC.
pub const APPEND_OVERHEAD_BYTES: usize = COMMON_BYTES + 4 * INDEX_BYTES;
/// Maximum command size when one entry occupies a complete datagram.
pub const MAX_COMMAND_BYTES: usize = MAX_DATAGRAM_BYTES - APPEND_OVERHEAD_BYTES;
/// Minimum configurable frame limit, including the largest compressed batch header.
pub const MIN_APPEND_FRAME_BYTES: usize = BATCH_OVERHEAD + INDEX_BYTES + LENGTH_BYTES;

const MAGIC: &[u8; 4] = b"SKIF";

/// Separates disk voters from volatile lab voters on every packet, including
/// votes and acknowledgements. This is a protocol discriminator, not authentication.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WireDomain {
    Disk,
    Memory,
    NoStorage,
}

impl WireDomain {
    const fn magic(self) -> &'static [u8; 4] {
        match self {
            Self::Disk => MAGIC,
            Self::Memory => b"SKIM",
            Self::NoStorage => b"SKIN",
        }
    }
}

const VERSION: u8 = 8;
const TAG_BYTES: usize = 6;
const INDEX_BYTES: usize = size_of::<u64>();
const CRC_BYTES: usize = size_of::<u32>();
const COMMON_BYTES: usize = TAG_BYTES + INDEX_BYTES + CRC_BYTES;
const LENGTH_BYTES: usize = size_of::<u16>();
const BATCH_OVERHEAD: usize = COMMON_BYTES + 3 * INDEX_BYTES + LENGTH_BYTES;
// Equal-size empty commands take no payload bytes; bound decode work separately.
const MAX_BATCH_ENTRIES: u16 = 256;

const REQUEST_VOTE: u8 = 1;
const VOTE_GRANTED: u8 = 2;
const VOTE_DENIED: u8 = 3;
const HEARTBEAT: u8 = 4;
const DATA_APPEND: u8 = 5;
const APPEND_ACCEPTED: u8 = 6;
const APPEND_REJECTED: u8 = 7;
const APPEND_RECEIPT: u8 = 8;
const APPEND_GAP: u8 = 9;
const DATA_BATCH_CURRENT_FIXED: u8 = 10;
const DATA_BATCH_CURRENT_VARIABLE: u8 = 11;
const DATA_BATCH_INHERITED_FIXED: u8 = 12;
const DATA_BATCH_INHERITED_VARIABLE: u8 = 13;
const APPEND_PROBE: u8 = 14;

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
        APPEND_RECEIPT | APPEND_PROBE => 1,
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
    encode_in(message, WireDomain::Disk)
}

/// Encodes a message for a single storage domain.
///
/// # Errors
///
/// Returns the same errors as [`encode`].
pub fn encode_in(message: &Message, domain: WireDomain) -> Result<Frame, Error> {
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
        Message::AppendProbe { term, .. } => (APPEND_PROBE, *term, 0),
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
    encode_header(&mut bytes, kind, term, domain);
    encode_body(message, &mut bytes);
    Ok(finish_frame(bytes))
}

fn encode_header(bytes: &mut Vec<u8>, kind: u8, term: u64, domain: WireDomain) {
    bytes.extend_from_slice(domain.magic());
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
        Message::AppendReceipt { through, .. } | Message::AppendProbe { through, .. } => {
            bytes.put_u64(*through);
        }
        Message::AppendGap { first, through, .. } => {
            bytes.put_u64(*first);
            bytes.put_u64(*through);
        }
    }
}

/// Packs a contiguous run of appends without waiting for additional entries.
pub struct AppendBatch {
    first: Message,
    domain: WireDomain,
    last_index: u64,
    count: u16,
    variable_lengths: bool,
    compress: bool,
    frame_limit: usize,
    bytes: Vec<u8>,
}

/// Reusable working memory for finishing compressed append batches.
#[derive(Default)]
pub struct AppendScratch {
    output: Vec<u8>,
    offsets: Vec<usize>,
    table: Option<lz4_flex::block::CompressTable>,
}

impl AppendBatch {
    /// Returns the leader term and first log index covered by the batch.
    #[must_use]
    pub fn start_position(&self) -> (u64, u64) {
        let Message::AppendEntries {
            term,
            prev_log_index,
            ..
        } = &self.first
        else {
            unreachable!("a batch starts with a data append");
        };
        (*term, *prev_log_index + 1)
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
        Self::with_frame_limit_in(first, frame_limit, WireDomain::Disk)
    }

    /// Starts a batch for a single storage domain.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Self::with_frame_limit`].
    pub fn with_frame_limit_in(
        first: Message,
        frame_limit: usize,
        domain: WireDomain,
    ) -> Result<Self, Error> {
        if !(MIN_APPEND_FRAME_BYTES..=MAX_DATAGRAM_BYTES).contains(&frame_limit) {
            return Err(Error::InvalidLength);
        }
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
        if entry.command.len() > frame_limit - APPEND_OVERHEAD_BYTES {
            return Err(Error::InvalidLength);
        }
        Ok(Self {
            last_index: entry.index,
            count: 1,
            variable_lengths: false,
            compress: false,
            frame_limit,
            bytes: Vec::new(),
            first,
            domain,
        })
    }

    /// Allows this batch to collect more records and try LZ4 before packetizing.
    #[must_use]
    pub fn with_compression(mut self) -> Self {
        self.compress = true;
        self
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
        let inherited = first.term != *term;
        let overhead = BATCH_OVERHEAD + usize::from(inherited) * INDEX_BYTES;
        let variable = self.variable_lengths || entry.command.len() != first.command.len();
        let used = if self.count == 1 {
            overhead + first.command.len()
        } else {
            self.bytes.len() + CRC_BYTES
        };
        let promote = variable && !self.variable_lengths;
        let previous_lengths = usize::from(promote) * usize::from(self.count) * LENGTH_BYTES;
        let record_prefix = usize::from(variable) * LENGTH_BYTES;
        let mut limit = self.frame_limit;
        if self.compress {
            limit *= compressed::EXPANSION;
            if !variable && !first.command.is_empty() {
                // For incompressible fixed-size entries, end on an ordinary
                // packet boundary so the fallback does not create a tiny tail.
                let max_entries = usize::from(MAX_BATCH_ENTRIES);
                let fit =
                    ((self.frame_limit - overhead) / first.command.len()).clamp(1, max_entries);
                let packets = compressed::EXPANSION.min(max_entries / fit);
                if packets > 1 && usize::from(self.count) >= packets * fit {
                    return false;
                }
            }
        }
        if term != next_term
            || leader_commit != next_commit
            || *next_prev != self.last_index
            || *next_prev_term != first.term
            || entry.term != first.term
            || entry.command.len() > self.frame_limit - APPEND_OVERHEAD_BYTES
            || self.count == MAX_BATCH_ENTRIES
            || self.last_index.checked_add(1) != Some(entry.index)
            || limit
                .checked_sub(used + previous_lengths + record_prefix)
                .is_none_or(|remaining| entry.command.len() > remaining)
        {
            return false;
        }
        let kind = match (inherited, variable) {
            (false, false) => DATA_BATCH_CURRENT_FIXED,
            (false, true) => DATA_BATCH_CURRENT_VARIABLE,
            (true, false) => DATA_BATCH_INHERITED_FIXED,
            (true, true) => DATA_BATCH_INHERITED_VARIABLE,
        };
        if self.count == 1 {
            self.bytes = Vec::with_capacity(limit);
            encode_header(&mut self.bytes, kind, *term, self.domain);
            self.bytes.put_u64(*prev_log_index);
            self.bytes.put_u64(*prev_log_term);
            self.bytes.put_u64(*leader_commit);
            self.bytes.put_u16(0); // Filled at finish.
            if inherited {
                self.bytes.put_u64(first.term);
            }
            put_command(&mut self.bytes, &first.command, variable);
        } else if promote {
            add_command_lengths(
                &mut self.bytes,
                overhead - CRC_BYTES,
                first.command.len(),
                self.count,
            );
            self.bytes[TAG_BYTES - 1] = kind;
        }
        put_command(&mut self.bytes, &entry.command, variable);
        self.variable_lengths = variable;
        self.last_index = entry.index;
        self.count += 1;
        true
    }

    /// Returns the MTU-sized packets and their logical append counts.
    ///
    /// # Panics
    ///
    /// Panics if the private builder state violates its validated packet layout.
    pub fn finish(self) -> impl Iterator<Item = (Frame, usize)> {
        self.finish_with_scratch(&mut AppendScratch::default())
    }

    /// Finishes a batch using reusable compression memory. Returned packets
    /// own their bytes and can outlive or overlap subsequent uses of `scratch`.
    ///
    /// # Panics
    ///
    /// Panics if the private builder state violates its validated packet layout.
    pub fn finish_with_scratch(
        mut self,
        scratch: &mut AppendScratch,
    ) -> impl Iterator<Item = (Frame, usize)> + use<> {
        let (first, rest) = if self.count == 1 {
            (
                Some((
                    encode_in(&self.first, self.domain).expect("validated single append"),
                    1,
                )),
                Vec::new(),
            )
        } else if self.compress {
            (None, compressed::pack(&self, scratch))
        } else {
            set_batch_count(&mut self.bytes, self.count);
            (
                Some((finish_frame(self.bytes), usize::from(self.count))),
                Vec::new(),
            )
        };
        first.into_iter().chain(rest)
    }
}

fn set_batch_count(bytes: &mut [u8], count: u16) {
    let offset = BATCH_OVERHEAD - CRC_BYTES - LENGTH_BYTES;
    bytes[offset..offset + LENGTH_BYTES].copy_from_slice(&count.to_be_bytes());
}

fn put_command(bytes: &mut Vec<u8>, command: &[u8], variable: bool) {
    if variable {
        bytes.put_u16(u16::try_from(command.len()).expect("command fits the MTU"));
    }
    bytes.extend_from_slice(command);
}

fn add_command_lengths(bytes: &mut Vec<u8>, start: usize, len: usize, count: u16) {
    let count = usize::from(count);
    let length = u16::try_from(len)
        .expect("command fits the MTU")
        .to_be_bytes();
    bytes.resize(bytes.len() + count * LENGTH_BYTES, 0);
    // Move backwards so inserting a length never overwrites an unread command.
    for offset in (0..count).rev() {
        let command = start + offset * len;
        let target = command + offset * LENGTH_BYTES;
        bytes.copy_within(command..command + len, target + LENGTH_BYTES);
        bytes[target..target + LENGTH_BYTES].copy_from_slice(&length);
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
    let mut rest = VecDeque::new();
    let first = decode_packet_into(frame, &mut rest)?;
    Ok((first, rest.into()))
}

/// Decodes a packet, reusing the caller's buffer for the remaining appends.
///
/// # Errors
///
/// Returns an error for malformed frames, leaving `rest` empty.
pub fn decode_packet_into(frame: Frame, rest: &mut VecDeque<Message>) -> Result<Message, Error> {
    decode_packet_with(frame, rest, true, WireDomain::Disk)
}

/// Decodes a packet carrying opaque append bytes without wire decompression.
///
/// # Errors
///
/// Returns an error for malformed or wire-compressed frames, leaving `rest` empty.
pub fn decode_plain_packet_into(
    frame: Frame,
    rest: &mut VecDeque<Message>,
) -> Result<Message, Error> {
    decode_plain_packet_in(frame, rest, WireDomain::Disk)
}

/// Decodes an opaque packet only if it belongs to the expected storage domain.
///
/// # Errors
///
/// Returns the same errors as [`decode_plain_packet_into`], including an
/// identity error for another storage domain.
pub fn decode_plain_packet_in(
    frame: Frame,
    rest: &mut VecDeque<Message>,
    domain: WireDomain,
) -> Result<Message, Error> {
    decode_packet_with(frame, rest, false, domain)
}

fn decode_packet_with(
    frame: Frame,
    rest: &mut VecDeque<Message>,
    allow_compression: bool,
    domain: WireDomain,
) -> Result<Message, Error> {
    rest.clear();
    let result = decode_packet_inner(frame, rest, allow_compression, domain);
    if result.is_err() {
        rest.clear();
    }
    result
}

fn decode_packet_inner(
    frame: Frame,
    rest: &mut VecDeque<Message>,
    allow_compression: bool,
    domain: WireDomain,
) -> Result<Message, Error> {
    let bytes = frame.as_ref();
    if !(COMMON_BYTES..=MAX_DATAGRAM_BYTES).contains(&bytes.len()) {
        return Err(Error::InvalidLength);
    }
    if &bytes[..MAGIC.len()] != domain.magic() || bytes[MAGIC.len()] != VERSION {
        return Err(Error::InvalidIdentity);
    }
    let payload_end = bytes.len() - CRC_BYTES;
    if crc32c(&bytes[..payload_end]) != (&bytes[payload_end..]).get_u32() {
        return Err(Error::Checksum);
    }
    let kind = bytes[TAG_BYTES - 1];
    let (inherited, variable) = match kind & !compressed::FLAG {
        DATA_BATCH_CURRENT_FIXED => (false, false),
        DATA_BATCH_CURRENT_VARIABLE => (false, true),
        DATA_BATCH_INHERITED_FIXED => (true, false),
        DATA_BATCH_INHERITED_VARIABLE => (true, true),
        _ => return decode_single(frame, kind, payload_end),
    };
    if kind & compressed::FLAG == 0 {
        decode_batch(&frame, payload_end, inherited, variable, rest)
    } else if allow_compression {
        let expanded = compressed::unpack(&bytes[..payload_end], inherited)?;
        decode_batch(&expanded, expanded.len(), inherited, variable, rest)
    } else {
        Err(Error::InvalidFields)
    }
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
        APPEND_PROBE => Ok(Message::AppendProbe {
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

fn decode_batch(
    frame: &Frame,
    payload_end: usize,
    inherited: bool,
    variable: bool,
    rest: &mut VecDeque<Message>,
) -> Result<Message, Error> {
    if payload_end < BATCH_OVERHEAD - CRC_BYTES + usize::from(inherited) * INDEX_BYTES {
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
    let fixed_len = if variable {
        if count * LENGTH_BYTES > payload.len() {
            return Err(Error::InvalidLength);
        }
        None
    } else {
        if !payload.len().is_multiple_of(count) {
            return Err(Error::InvalidLength);
        }
        Some(payload.len() / count)
    };
    let mut read_record = || {
        let len = if let Some(len) = fixed_len {
            len
        } else {
            if payload.len() < LENGTH_BYTES {
                return Err(Error::InvalidLength);
            }
            usize::from(payload.get_u16())
        };
        if len > MAX_COMMAND_BYTES || payload.len() < len {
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
    rest.reserve(count - 1);
    for _ in 1..count {
        rest.push_back(read_record()?);
    }
    if !payload.is_empty() {
        return Err(Error::InvalidLength);
    }
    Ok(first)
}
