use bytes::Bytes;
use crc32c::crc32c;
use skiff_core::{Entry, LogPosition, Message};
use skiff_transport::Frame;
use skiff_transport::protocol::{
    APPEND_OVERHEAD_BYTES, Error, MAX_COMMAND_BYTES, MAX_DATAGRAM_BYTES, decode, decode_packet,
    decode_packet_into, encode, encode_append_prefix,
};

const CHECKSUM_BYTES: usize = 4;
const TRAILER_BYTES: usize = 6;

fn encode_run(messages: &[Message], limit: usize) -> (Frame, usize) {
    let Message::AppendEntries {
        term,
        prev_log_index,
        prev_log_term,
        leader_commit,
        ..
    } = messages[0]
    else {
        panic!("expected an append")
    };
    let entries: Vec<_> = messages
        .iter()
        .map(|message| {
            let Message::AppendEntries {
                entry: Some(entry), ..
            } = message
            else {
                panic!("expected an append entry")
            };
            entry.clone()
        })
        .collect();
    encode_append_prefix(
        term,
        LogPosition {
            index: prev_log_index,
            term: prev_log_term,
        },
        leader_commit,
        &entries,
        limit,
    )
    .unwrap()
}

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
    let mut bytes = frame.into();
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
fn snapshot_offer_is_fixed_size_and_carries_both_terms() {
    let message = Message::SnapshotOffer {
        term: 12,
        position: LogPosition { index: 91, term: 7 },
    };
    round_trip(&message);
    let frame = encode(&message).unwrap();
    assert_eq!(frame.len(), 34);
    for insertion in [false, true] {
        let malformed = edit(frame.clone(), |bytes| {
            if insertion {
                bytes.insert(8, 0);
            } else {
                bytes.remove(8);
            }
            rewrite_checksum(bytes);
        });
        assert_eq!(decode(malformed), Err(Error::InvalidLength));
    }
}

#[test]
fn wire_magic_must_match() {
    let ack = Message::AppendResponse {
        term: 1,
        accepted: true,
        match_index: 2,
        retry_index: 3,
    };
    let frame = encode(&ack).unwrap();
    assert_eq!(&frame[..3], b"SK\x0d");
    for magic in [b"XK", b"SX"] {
        let packet = edit(frame.clone(), |bytes| {
            bytes[..2].copy_from_slice(magic);
            rewrite_checksum(bytes);
        });
        assert_eq!(decode(packet), Err(Error::InvalidIdentity));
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
    let frame = encode(&append).unwrap();
    assert_eq!(frame.len(), 46);
    assert_eq!(
        encode_run(std::slice::from_ref(&append), MAX_DATAGRAM_BYTES),
        (frame, 1)
    );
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
        entry: Some(entry(41, 11, b"shared command")),
    })
    .unwrap();
    let command_start = APPEND_OVERHEAD_BYTES - TRAILER_BYTES;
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
        bytes.insert(bytes.len() - TRAILER_BYTES, 1);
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
        bytes[20..28].copy_from_slice(&16u64.to_be_bytes());
        rewrite_checksum(bytes);
    });
    assert_eq!(decode(inverted), Err(Error::InvalidFields));
}

#[test]
fn largest_single_entry_command_fills_the_ipv6_mtu_datagram() {
    assert_eq!(MAX_DATAGRAM_BYTES, 1_500 - 40 - 8);
    assert_eq!(MAX_COMMAND_BYTES, 1_398);

    let message = Message::AppendEntries {
        term: 9,
        prev_log_index: 10,
        prev_log_term: 8,
        leader_commit: 10,
        entry: Some(entry(11, 8, &vec![0x5a; MAX_COMMAND_BYTES])),
    };

    let encoded = encode(&message).unwrap();
    assert_eq!(encoded.len(), MAX_DATAGRAM_BYTES);
    let next = Message::AppendEntries {
        term: 9,
        prev_log_index: 11,
        prev_log_term: 8,
        leader_commit: 10,
        entry: Some(entry(12, 8, b"wide")),
    };
    assert_eq!(
        encode_run(&[message.clone(), next], MAX_DATAGRAM_BYTES),
        (encoded.clone(), 1)
    );
    assert_eq!(decode(encoded).unwrap(), message);
}

#[test]
fn append_batches_include_command_lengths() {
    let messages: Vec<_> = (1..=42)
        .map(|index| Message::AppendEntries {
            term: 9,
            prev_log_index: index - 1,
            prev_log_term: if index == 1 { 0 } else { 9 },
            leader_commit: 7,
            entry: Some(entry(index, 9, &[u8::try_from(index).unwrap(); 32])),
        })
        .collect();
    let (encoded, count) = encode_run(&messages, MAX_DATAGRAM_BYTES);
    assert_eq!(count, 41);
    assert_eq!(encoded[3], 11);
    assert_eq!(encoded.len(), 44 + 41 * 34);
    let (first, rest) = decode_packet(encoded).unwrap();
    assert!(
        std::iter::once(first)
            .chain(rest)
            .eq(messages[..41].iter().cloned())
    );
}

#[test]
fn append_batch_keeps_every_command_and_rejects_invalid_lengths() {
    let messages = [b"red".as_slice(), b"dry", b"", b"potato"]
        .into_iter()
        .enumerate()
        .map(|(offset, command)| Message::AppendEntries {
            term: 9,
            prev_log_index: offset as u64,
            prev_log_term: if offset == 0 { 0 } else { 9 },
            leader_commit: 0,
            entry: Some(entry(offset as u64 + 1, 9, command)),
        })
        .collect::<Vec<_>>();
    let (frame, count) = encode_run(&messages, MAX_DATAGRAM_BYTES);
    assert_eq!(count, 4);
    assert_eq!(frame.len(), 44 + 4 * 2 + 12);
    let malformed = edit(frame.clone(), |bytes| {
        bytes[38..40].copy_from_slice(&u16::MAX.to_be_bytes());
        rewrite_checksum(bytes);
    });
    assert_eq!(decode_packet(malformed), Err(Error::InvalidLength));
    let mut reuse = std::collections::VecDeque::with_capacity(8);
    let capacity = reuse.capacity();
    let late_error = edit(frame.clone(), |bytes| {
        bytes[50..52].copy_from_slice(&u16::MAX.to_be_bytes());
        rewrite_checksum(bytes);
    });
    assert_eq!(
        decode_packet_into(late_error, Some(MAX_DATAGRAM_BYTES), &mut reuse),
        Err(Error::InvalidLength)
    );
    assert!(reuse.is_empty());
    let first = decode_packet_into(frame, Some(MAX_DATAGRAM_BYTES), &mut reuse).unwrap();
    assert_eq!(reuse.capacity(), capacity);
    let rest = reuse.into_iter();
    assert!(std::iter::once(first).chain(rest).eq(messages));
}

#[test]
fn inherited_batches_preserve_the_full_term_and_split_at_term_changes() {
    let old_term = 1 << 40;
    let leader_term = old_term + 1;
    let append = |index, prev_log_term, entry_term, command: &[u8]| Message::AppendEntries {
        term: leader_term,
        prev_log_index: index - 1,
        prev_log_term,
        leader_commit: 1,
        entry: Some(entry(index, entry_term, command)),
    };
    for command in [b"a".as_slice(), b"bc"] {
        let first = append(2, old_term - 1, old_term, b"a");
        let second = append(3, old_term, old_term, command);
        let (encoded, count) = encode_run(
            &[
                first.clone(),
                second.clone(),
                append(4, old_term, leader_term, b"d"),
            ],
            MAX_DATAGRAM_BYTES,
        );
        assert_eq!(count, 2);
        assert_eq!(encoded[3], 13);
        assert_eq!(encoded.len(), 44 + 8 + 4 + 1 + command.len());
        assert_eq!(decode_packet(encoded).unwrap(), (first, vec![second]));
    }
}

#[test]
fn empty_commands_still_respect_the_batch_entry_limit() {
    let append = |index| Message::AppendEntries {
        term: 9,
        prev_log_index: index - 1,
        prev_log_term: 9,
        leader_commit: 0,
        entry: Some(entry(index, 9, b"")),
    };
    let messages: Vec<_> = (1..=257).map(append).collect();
    let (frame, count) = encode_run(&messages, MAX_DATAGRAM_BYTES);
    assert_eq!(count, 256);
    assert_eq!(frame.len(), 44 + 256 * 2);
    assert_eq!(decode_packet(frame.clone()).unwrap().1.len(), 255);
    for count in [0u16, 1, 257, u16::MAX] {
        let malformed = edit(frame.clone(), |bytes| {
            bytes[36..38].copy_from_slice(&count.to_be_bytes());
            rewrite_checksum(bytes);
        });
        assert_eq!(decode_packet(malformed), Err(Error::InvalidLength));
    }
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
    assert_eq!(encode_run(&[append(1), append(3)], MAX_DATAGRAM_BYTES).1, 1);
    let (packet, count) = encode_run(&[append(1), append(2)], MAX_DATAGRAM_BYTES);
    assert_eq!(count, 2);
    let truncated_record = edit(packet.clone(), |bytes| {
        bytes.remove(bytes.len() - TRAILER_BYTES - 1);
        rewrite_checksum(bytes);
    });
    assert_eq!(decode_packet(truncated_record), Err(Error::InvalidLength));
    let overflow_index = edit(packet, |bytes| {
        bytes[12..20].copy_from_slice(&(u64::MAX - 1).to_be_bytes());
        rewrite_checksum(bytes);
    });
    assert_eq!(decode_packet(overflow_index), Err(Error::InvalidEntries));
}

#[test]
fn smaller_frame_limit_bounds_plain_batches() {
    const LIMIT: usize = 1422;
    let append = |index| Message::AppendEntries {
        term: 9,
        prev_log_index: index - 1,
        prev_log_term: 9,
        leader_commit: 0,
        entry: Some(entry(index, 9, &[0x5a; 32])),
    };
    let messages: Vec<_> = (1..=41).map(append).collect();
    let (frame, count) = encode_run(&messages, LIMIT);
    assert_eq!(count, 40);
    assert_eq!(frame.len(), 44 + 40 * 34);
    let (first, rest) = decode_packet(frame).unwrap();
    assert!(std::iter::once(first).chain(rest).eq((1..=40).map(append)));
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
            bytes.insert(bytes.len() - TRAILER_BYTES, 1);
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
            entry: Some(entry(1, 1, b"")),
        })
        .unwrap(),
        |bytes| {
            bytes.drain(38..46);
            rewrite_checksum(bytes);
        },
    );

    assert_eq!(decode(encoded), Err(Error::InvalidLength));
}

#[test]
fn unsupported_version_is_rejected() {
    let encoded = encode(&Message::VoteResponse {
        term: 2,
        granted: false,
    })
    .unwrap();
    let old_version = edit(encoded.clone(), |bytes| {
        bytes[2] = 12;
        rewrite_checksum(bytes);
    });
    let old_header = edit(old_version.clone(), |bytes| {
        bytes.splice(2..2, *b"IF");
        rewrite_checksum(bytes);
    });
    for packet in [old_version, old_header] {
        assert_eq!(decode(packet), Err(Error::InvalidIdentity));
    }
}

#[test]
fn unknown_kind_is_rejected() {
    let encoded = encode(&Message::VoteResponse {
        term: 2,
        granted: false,
    })
    .unwrap();
    // Retired append kinds must stay rejected.
    for kind in [5, 10, 12, 0x8a, 0x8b, 0x8c, 0x8d, u8::MAX] {
        let malformed = edit(encoded.clone(), |bytes| {
            bytes[3] = kind;
            rewrite_checksum(bytes);
        });
        assert_eq!(decode(malformed), Err(Error::UnknownKind));
    }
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
