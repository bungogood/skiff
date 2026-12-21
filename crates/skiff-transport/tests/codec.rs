use bytes::Bytes;
use crc32c::{crc32c, crc32c_append};
use skiff_core::{Entry, Message};
use skiff_transport::Frame;
use skiff_transport::protocol::{
    Error, HEADER_BYTES, MAX_COMMAND_BYTES, MAX_DATAGRAM_BYTES, MAX_ENTRIES, decode, encode,
};

const ENTRY_HEADER_BYTES: usize = 20;
const CHECKSUM_OFFSET: usize = 56;

fn round_trip(message: &Message) {
    assert_eq!(decode(encode(message).unwrap()).unwrap(), *message);
}

fn entry(index: u64, term: u64, command: &[u8]) -> Entry {
    Entry {
        index,
        term,
        command: Bytes::copy_from_slice(command),
    }
}

fn rewrite_checksum(bytes: &mut [u8]) {
    let checksum = crc32c_append(
        crc32c(&bytes[..CHECKSUM_OFFSET]),
        &bytes[CHECKSUM_OFFSET + 4..],
    );
    bytes[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4].copy_from_slice(&checksum.to_be_bytes());
}

fn edit(frame: Frame, update: impl FnOnce(&mut Vec<u8>)) -> Frame {
    let mut bytes = frame.into_bytes().to_vec();
    update(&mut bytes);
    bytes.into()
}

#[test]
fn request_vote_round_trips_all_log_metadata() {
    round_trip(&Message::RequestVote {
        term: 12,
        last_log_index: 91,
        last_log_term: 7,
    });
}

#[test]
fn vote_responses_round_trip() {
    for granted in [false, true] {
        round_trip(&Message::VoteResponse { term: 12, granted });
    }
}

#[test]
fn heartbeat_is_an_empty_append_entries_message() {
    round_trip(&Message::AppendEntries {
        term: 12,
        prev_log_index: 91,
        prev_log_term: 7,
        leader_commit: 88,
        entry: None,
    });
}

#[test]
fn append_round_trips_the_full_entry() {
    let message = Message::AppendEntries {
        term: 12,
        prev_log_index: 40,
        prev_log_term: 5,
        leader_commit: 41,
        entry: Some(entry(41, 9, b"command with a different term")),
    };

    let encoded = encode(&message).unwrap();
    assert!(encoded.len() <= MAX_DATAGRAM_BYTES);
    assert_eq!(decode(encoded).unwrap(), message);
}

#[test]
fn decoded_command_shares_the_frame_allocation() {
    let encoded = encode(&Message::AppendEntries {
        term: 12,
        prev_log_index: 40,
        prev_log_term: 5,
        leader_commit: 41,
        entry: Some(entry(41, 12, b"shared command")),
    })
    .unwrap();
    let command_start = HEADER_BYTES + ENTRY_HEADER_BYTES;
    let expected_pointer = encoded.as_ref()[command_start..].as_ptr();

    let Message::AppendEntries {
        entry: Some(entry), ..
    } = decode(encoded).unwrap()
    else {
        panic!("decoded the wrong message kind");
    };

    assert_eq!(entry.command.as_ptr(), expected_pointer);
    assert_eq!(entry.command, b"shared command"[..]);
}

#[test]
fn append_responses_round_trip_all_progress_fields() {
    for accepted in [false, true] {
        round_trip(&Message::AppendResponse {
            term: 12,
            accepted,
            match_index: 87,
            retry_index: 88,
        });
    }
}

#[test]
fn append_receipt_is_a_distinct_header_only_frame() {
    let message = Message::AppendReceipt {
        term: 12,
        through: 87,
    };
    let encoded = encode(&message).unwrap();
    assert_eq!(encoded.len(), HEADER_BYTES);
    assert_eq!(decode(encoded.clone()), Ok(message));
    let malformed = edit(encoded, |bytes| {
        bytes[12] = 1;
        rewrite_checksum(bytes);
    });
    assert_eq!(decode(malformed), Err(Error::InvalidFields));
}

#[test]
fn append_gap_round_trips_only_valid_nonempty_ranges() {
    round_trip(&Message::AppendGap {
        term: 2,
        first: 17,
        through: 21,
    });
    assert_eq!(
        encode(&Message::AppendGap {
            term: 2,
            first: 0,
            through: 21
        }),
        Err(Error::InvalidFields)
    );

    let valid = encode(&Message::AppendGap {
        term: 2,
        first: 17,
        through: 21,
    })
    .unwrap();
    let inverted = edit(valid, |bytes| {
        bytes[32..40].copy_from_slice(&16u64.to_be_bytes());
        rewrite_checksum(bytes);
    });
    assert_eq!(decode(inverted), Err(Error::InvalidFields));
}

#[test]
fn largest_single_entry_command_fills_the_datagram() {
    let message = Message::AppendEntries {
        term: 9,
        prev_log_index: 10,
        prev_log_term: 8,
        leader_commit: 10,
        entry: Some(entry(11, 9, &vec![0x5a; MAX_COMMAND_BYTES])),
    };

    let encoded = encode(&message).unwrap();
    assert_eq!(encoded.len(), MAX_DATAGRAM_BYTES);
    assert_eq!(decode(encoded).unwrap(), message);
}

#[test]
fn datagram_and_single_command_limits_fit_ipv6_mtu() {
    assert_eq!(MAX_DATAGRAM_BYTES, 1_500 - 40 - 8);
    assert_eq!(MAX_COMMAND_BYTES, 1_368);
    assert_eq!(MAX_ENTRIES, 1);
}

#[test]
fn corruption_is_rejected() {
    let encoded = encode(&Message::AppendEntries {
        term: 1,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entry: Some(entry(1, 1, b"command")),
    })
    .unwrap();
    let encoded = edit(encoded, |bytes| *bytes.last_mut().unwrap() ^= 1);

    assert_eq!(decode(encoded), Err(Error::Checksum));
}

#[test]
fn fixed_and_entry_reserved_fields_are_rejected() {
    let message = Message::AppendEntries {
        term: 2,
        prev_log_index: 4,
        prev_log_term: 1,
        leader_commit: 3,
        entry: Some(entry(5, 2, b"x")),
    };

    let fixed_reserved = edit(encode(&message).unwrap(), |bytes| {
        bytes[48] = 1;
        rewrite_checksum(bytes);
    });
    assert_eq!(decode(fixed_reserved), Err(Error::ReservedFields));

    let entry_reserved = edit(encode(&message).unwrap(), |bytes| {
        bytes[HEADER_BYTES + 18] = 1;
        rewrite_checksum(bytes);
    });
    assert_eq!(decode(entry_reserved), Err(Error::ReservedFields));
}

#[test]
fn every_truncation_is_rejected() {
    let encoded = encode(&Message::AppendEntries {
        term: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entry: Some(entry(1, 2, b"payload")),
    })
    .unwrap();

    for length in 0..encoded.len() {
        assert!(
            decode(encoded.slice(0..length)).is_err(),
            "accepted length {length}"
        );
    }
}

#[test]
fn exact_declared_length_is_required() {
    let encoded = edit(
        encode(&Message::VoteResponse {
            term: 2,
            granted: true,
        })
        .unwrap(),
        |bytes| {
            bytes[8..10].copy_from_slice(&(u16::try_from(HEADER_BYTES + 1).unwrap()).to_be_bytes());
            rewrite_checksum(bytes);
        },
    );

    assert_eq!(decode(encoded), Err(Error::InvalidLength));
}

#[test]
fn append_entry_count_must_consume_the_exact_payload() {
    let encoded = edit(
        encode(&Message::AppendEntries {
            term: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            entry: Some(entry(1, 2, b"payload")),
        })
        .unwrap(),
        |bytes| {
            bytes.push(0);
            let length = u16::try_from(bytes.len()).unwrap();
            bytes[8..10].copy_from_slice(&length.to_be_bytes());
            rewrite_checksum(bytes);
        },
    );

    assert_eq!(decode(encoded), Err(Error::InvalidEntries));
}

#[test]
fn unsupported_version_is_rejected() {
    let encoded = edit(
        encode(&Message::VoteResponse {
            term: 2,
            granted: false,
        })
        .unwrap(),
        |bytes| bytes[4] ^= 1,
    );

    assert_eq!(decode(encoded), Err(Error::InvalidIdentity));
}

#[test]
fn invalid_boolean_representation_is_rejected() {
    let encoded = edit(
        encode(&Message::VoteResponse {
            term: 2,
            granted: false,
        })
        .unwrap(),
        |bytes| {
            bytes[12] = 2;
            rewrite_checksum(bytes);
        },
    );

    assert_eq!(decode(encoded), Err(Error::InvalidFields));
}

#[test]
fn oversized_append_is_rejected_before_allocation() {
    let message = Message::AppendEntries {
        term: 1,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entry: Some(entry(1, 1, &vec![0; MAX_DATAGRAM_BYTES])),
    };

    assert_eq!(encode(&message), Err(Error::InvalidLength));
}

#[test]
fn non_contiguous_entry_is_rejected() {
    let gap = Message::AppendEntries {
        term: 1,
        prev_log_index: 8,
        prev_log_term: 1,
        leader_commit: 0,
        entry: Some(entry(10, 1, b"gap")),
    };
    assert_eq!(encode(&gap), Err(Error::InvalidEntries));
}
