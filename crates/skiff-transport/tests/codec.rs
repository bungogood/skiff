use bytes::Bytes;
use crc32c::crc32c;
use skiff_core::{Entry, Message};
use skiff_transport::Frame;
use skiff_transport::protocol::{
    APPEND_OVERHEAD_BYTES, AppendBatch, Error, MAX_COMMAND_BYTES, MAX_DATAGRAM_BYTES, decode,
    decode_packet, encode,
};

const CHECKSUM_BYTES: usize = 4;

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
    let (payload, checksum) = bytes.split_at_mut(bytes.len() - CHECKSUM_BYTES);
    checksum.copy_from_slice(&crc32c(payload).to_be_bytes());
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
fn heartbeat_and_zero_byte_command_are_distinct() {
    let heartbeat = Message::AppendEntries {
        term: 12,
        prev_log_index: 91,
        prev_log_term: 7,
        leader_commit: 88,
        entry: None,
    };
    let append = Message::AppendEntries {
        term: 12,
        prev_log_index: 91,
        prev_log_term: 7,
        leader_commit: 88,
        entry: Some(entry(92, 12, b"")),
    };
    assert_eq!(encode(&heartbeat).unwrap().len(), 42);
    assert_eq!(encode(&append).unwrap().len(), 50);
    round_trip(&heartbeat);
    round_trip(&append);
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
    let command_start = APPEND_OVERHEAD_BYTES - CHECKSUM_BYTES;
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
fn append_receipt_is_a_distinct_compact_frame() {
    let message = Message::AppendReceipt {
        term: 12,
        through: 87,
    };
    let encoded = encode(&message).unwrap();
    assert_eq!(encoded.len(), 26);
    assert_eq!(decode(encoded.clone()), Ok(message));
    let malformed = edit(encoded, |bytes| {
        bytes.insert(bytes.len() - CHECKSUM_BYTES, 1);
        rewrite_checksum(bytes);
    });
    assert_eq!(decode(malformed), Err(Error::InvalidLength));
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
        bytes[22..30].copy_from_slice(&16u64.to_be_bytes());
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
    let mut batch = AppendBatch::new(message.clone()).unwrap();
    assert!(!batch.try_push(&Message::AppendEntries {
        term: 9,
        prev_log_index: 11,
        prev_log_term: 9,
        leader_commit: 10,
        entry: Some(entry(12, 9, b"")),
    }));
    assert_eq!(batch.finish(), (encoded.clone(), 1));
    assert_eq!(decode(encoded).unwrap(), message);
}

#[test]
fn datagram_and_single_command_limits_fit_ipv6_mtu() {
    assert_eq!(MAX_DATAGRAM_BYTES, 1_500 - 40 - 8);
    assert_eq!(MAX_COMMAND_BYTES, 1_402);
}

#[test]
fn packs_33_small_commands_and_preserves_per_entry_terms() {
    let messages: Vec<_> = (1..=34)
        .map(|index| Message::AppendEntries {
            term: 9,
            prev_log_index: index - 1,
            prev_log_term: (index - 1) / 10,
            leader_commit: 7,
            entry: Some(entry(index, index / 10, &[0xab; 32])),
        })
        .collect();
    let mut batch = AppendBatch::new(messages[0].clone()).unwrap();
    for message in &messages[1..33] {
        assert!(batch.try_push(message));
    }
    assert!(!batch.try_push(&messages[33]));
    let (encoded, count) = batch.finish();
    assert_eq!(count, 33);
    assert_eq!(encoded.len(), 1_430);
    let (first, rest) = decode_packet(encoded).unwrap();
    assert!(
        std::iter::once(first)
            .chain(rest)
            .eq(messages[..33].iter().cloned())
    );
}

#[test]
fn malformed_tail_rejects_the_whole_batch() {
    let append = |index| Message::AppendEntries {
        term: 9,
        prev_log_index: index - 1,
        prev_log_term: 9,
        leader_commit: 0,
        entry: Some(entry(index, 9, b"x")),
    };
    let mut batch = AppendBatch::new(append(1)).unwrap();
    assert!(!batch.try_push(&append(3)));
    assert!(batch.try_push(&append(2)));
    let (packet, _) = batch.finish();
    let truncated_record = edit(packet.clone(), |bytes| {
        bytes.remove(bytes.len() - CHECKSUM_BYTES - 1);
        rewrite_checksum(bytes);
    });
    assert_eq!(decode_packet(truncated_record), Err(Error::InvalidLength));
    let overflow_index = edit(packet, |bytes| {
        bytes[14..22].copy_from_slice(&(u64::MAX - 1).to_be_bytes());
        rewrite_checksum(bytes);
    });
    assert_eq!(decode_packet(overflow_index), Err(Error::InvalidEntries));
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
fn control_frames_require_the_exact_size_for_their_kind() {
    let encoded = edit(
        encode(&Message::VoteResponse {
            term: 2,
            granted: true,
        })
        .unwrap(),
        |bytes| {
            bytes.insert(bytes.len() - CHECKSUM_BYTES, 1);
            rewrite_checksum(bytes);
        },
    );

    assert_eq!(decode(encoded), Err(Error::InvalidLength));
}

#[test]
fn append_requires_the_full_entry_term() {
    let encoded = edit(
        encode(&Message::AppendEntries {
            term: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            entry: Some(entry(1, 2, b"")),
        })
        .unwrap(),
        |bytes| {
            bytes.remove(bytes.len() - CHECKSUM_BYTES - 1);
            rewrite_checksum(bytes);
        },
    );

    assert_eq!(decode(encoded), Err(Error::InvalidLength));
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
fn unknown_kind_is_rejected() {
    let encoded = edit(
        encode(&Message::VoteResponse {
            term: 2,
            granted: false,
        })
        .unwrap(),
        |bytes| {
            bytes[5] = u8::MAX;
            rewrite_checksum(bytes);
        },
    );

    assert_eq!(decode(encoded), Err(Error::UnknownKind));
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
