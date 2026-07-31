//! Skiff's bounded, checksummed UDP wire protocol.
//!
//! Every packet has a fixed 48-byte header. Append packets may carry a command;
//! all other packet kinds encode their data entirely in the shared header fields.

use crc32c::{crc32c, crc32c_append};
use thiserror::Error;

/// Maximum encoded datagram size, chosen to fit an Ethernet MTU without fragmentation.
pub const MAX_DATAGRAM_BYTES: usize = 1472;
/// Size of the fixed protocol header.
pub const HEADER_BYTES: usize = 48;
/// Maximum command payload that can fit in one append datagram.
pub const MAX_COMMAND_BYTES: usize = MAX_DATAGRAM_BYTES - HEADER_BYTES;
const HEADER_BYTES_U16: u16 = 48;

const MAGIC: &[u8; 4] = b"SKIF";
const VERSION: u8 = 1;
const APPEND_KIND: u8 = 1;
const ACK_KIND: u8 = 2;
const REPAIR_REQUEST_KIND: u8 = 3;
const REQUEST_VOTE_KIND: u8 = 4;
const VOTE_RESPONSE_KIND: u8 = 5;
const HEARTBEAT_KIND: u8 = 6;

#[derive(Clone, Debug, Eq, PartialEq)]
/// A packet exchanged between Skiff nodes.
pub enum Packet {
    /// Replicates one command and its log metadata.
    Append {
        sender: u32,
        term: u64,
        log_index: u64,
        commit_index: u64,
        command: Vec<u8>,
    },
    /// Reports the receiver's durable log position.
    Acknowledge {
        sender: u32,
        term: u64,
        durable_index: u64,
    },
    /// Requests retransmission beginning at a missing log position.
    RepairRequest {
        sender: u32,
        term: u64,
        missing_index: u64,
        durable_index: u64,
    },
    /// Requests a vote using the candidate's latest log metadata.
    RequestVote {
        sender: u32,
        term: u64,
        last_log_index: u64,
        last_log_term: u64,
    },
    /// Grants or denies a vote request.
    VoteResponse {
        sender: u32,
        term: u64,
        granted: bool,
    },
    /// Maintains leadership without carrying a command.
    Heartbeat { sender: u32, term: u64 },
}

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
/// A protocol encoding or validation error.
pub enum Error {
    #[error("datagram has an invalid length")]
    InvalidLength,
    #[error("datagram has invalid protocol identity")]
    InvalidIdentity,
    #[error("datagram has an unknown packet kind")]
    UnknownKind,
    #[error("datagram has unsupported flags")]
    UnsupportedFlags,
    #[error("datagram payload length does not match its header")]
    PayloadLength,
    #[error("datagram checksum is invalid")]
    Checksum,
    #[error("acknowledgement datagram carries append-only fields")]
    InvalidAcknowledgement,
    #[error("repair request datagram carries invalid fields")]
    InvalidRepairRequest,
    #[error("election datagram carries invalid fields")]
    InvalidElection,
}

impl Packet {
    /// Encodes a bounded, checksummed UDP datagram.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidLength`] when an append command exceeds the
    /// maximum payload that fits in one MTU-1500 UDP datagram.
    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        let fields = self.wire_fields();
        if fields.payload.len() > MAX_COMMAND_BYTES {
            return Err(Error::InvalidLength);
        }
        let payload_len = u16::try_from(fields.payload.len()).map_err(|_| Error::InvalidLength)?;
        let mut bytes = vec![0_u8; HEADER_BYTES + fields.payload.len()];
        bytes[0..4].copy_from_slice(MAGIC);
        bytes[4] = VERSION;
        bytes[5] = fields.kind;
        bytes[6..8].copy_from_slice(&HEADER_BYTES_U16.to_be_bytes());
        bytes[8..12].copy_from_slice(&fields.sender.to_be_bytes());
        bytes[16..24].copy_from_slice(&fields.term.to_be_bytes());
        bytes[24..32].copy_from_slice(&fields.index.to_be_bytes());
        bytes[32..40].copy_from_slice(&fields.auxiliary.to_be_bytes());
        bytes[40..42].copy_from_slice(&payload_len.to_be_bytes());
        bytes[HEADER_BYTES..].copy_from_slice(fields.payload);
        let checksum = packet_checksum(&bytes);
        bytes[44..48].copy_from_slice(&checksum.to_be_bytes());
        Ok(bytes)
    }

    /// Decodes and validates a complete UDP datagram.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed identity, lengths, flags, packet fields,
    /// or checksum.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if !(HEADER_BYTES..=MAX_DATAGRAM_BYTES).contains(&bytes.len()) {
            return Err(Error::InvalidLength);
        }
        if &bytes[0..4] != MAGIC
            || bytes[4] != VERSION
            || usize::from(read_u16(&bytes[6..8])) != HEADER_BYTES
        {
            return Err(Error::InvalidIdentity);
        }
        if bytes[12..16] != [0; 4] || bytes[42..44] != [0; 2] {
            return Err(Error::UnsupportedFlags);
        }
        let payload_len = usize::from(read_u16(&bytes[40..42]));
        if bytes.len() != HEADER_BYTES + payload_len {
            return Err(Error::PayloadLength);
        }
        if read_u32(&bytes[44..48]) != packet_checksum(bytes) {
            return Err(Error::Checksum);
        }

        let sender = read_u32(&bytes[8..12]);
        let term = read_u64(&bytes[16..24]);
        let index = read_u64(&bytes[24..32]);
        let commit_index = read_u64(&bytes[32..40]);
        match bytes[5] {
            APPEND_KIND => Ok(Self::Append {
                sender,
                term,
                log_index: index,
                commit_index,
                command: bytes[HEADER_BYTES..].to_vec(),
            }),
            ACK_KIND if payload_len == 0 && commit_index == 0 => Ok(Self::Acknowledge {
                sender,
                term,
                durable_index: index,
            }),
            ACK_KIND => Err(Error::InvalidAcknowledgement),
            REPAIR_REQUEST_KIND if payload_len == 0 && index > 0 => Ok(Self::RepairRequest {
                sender,
                term,
                missing_index: index,
                durable_index: commit_index,
            }),
            REPAIR_REQUEST_KIND => Err(Error::InvalidRepairRequest),
            REQUEST_VOTE_KIND if payload_len == 0 => Ok(Self::RequestVote {
                sender,
                term,
                last_log_index: index,
                last_log_term: commit_index,
            }),
            VOTE_RESPONSE_KIND if payload_len == 0 && index <= 1 && commit_index == 0 => {
                Ok(Self::VoteResponse {
                    sender,
                    term,
                    granted: index == 1,
                })
            }
            HEARTBEAT_KIND if payload_len == 0 && index == 0 && commit_index == 0 => {
                Ok(Self::Heartbeat { sender, term })
            }
            REQUEST_VOTE_KIND | VOTE_RESPONSE_KIND | HEARTBEAT_KIND => Err(Error::InvalidElection),
            _ => Err(Error::UnknownKind),
        }
    }

    fn wire_fields(&self) -> WireFields<'_> {
        match self {
            Self::Append {
                sender,
                term,
                log_index,
                commit_index,
                command,
            } => WireFields::new(
                APPEND_KIND,
                *sender,
                *term,
                *log_index,
                *commit_index,
                command,
            ),
            Self::Acknowledge {
                sender,
                term,
                durable_index,
            } => WireFields::new(ACK_KIND, *sender, *term, *durable_index, 0, &[]),
            Self::RepairRequest {
                sender,
                term,
                missing_index,
                durable_index,
            } => WireFields::new(
                REPAIR_REQUEST_KIND,
                *sender,
                *term,
                *missing_index,
                *durable_index,
                &[],
            ),
            Self::RequestVote {
                sender,
                term,
                last_log_index,
                last_log_term,
            } => WireFields::new(
                REQUEST_VOTE_KIND,
                *sender,
                *term,
                *last_log_index,
                *last_log_term,
                &[],
            ),
            Self::VoteResponse {
                sender,
                term,
                granted,
            } => WireFields::new(
                VOTE_RESPONSE_KIND,
                *sender,
                *term,
                u64::from(*granted),
                0,
                &[],
            ),
            Self::Heartbeat { sender, term } => {
                WireFields::new(HEARTBEAT_KIND, *sender, *term, 0, 0, &[])
            }
        }
    }
}

struct WireFields<'a> {
    kind: u8,
    sender: u32,
    term: u64,
    index: u64,
    auxiliary: u64,
    payload: &'a [u8],
}

impl<'a> WireFields<'a> {
    fn new(
        kind: u8,
        sender: u32,
        term: u64,
        index: u64,
        auxiliary: u64,
        payload: &'a [u8],
    ) -> Self {
        Self {
            kind,
            sender,
            term,
            index,
            auxiliary,
            payload,
        }
    }
}

fn packet_checksum(bytes: &[u8]) -> u32 {
    crc32c_append(crc32c(&bytes[..44]), &bytes[48..])
}

fn read_u16(bytes: &[u8]) -> u16 {
    u16::from_be_bytes(bytes.try_into().expect("fixed u16 slice"))
}

fn read_u32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().expect("fixed u32 slice"))
}

fn read_u64(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().expect("fixed u64 slice"))
}
