use bytes::Bytes;
use crc32c::crc32c;
use skiff_core::{Entry, Message};
use skiff_transport::Frame;
use skiff_transport::protocol::{
    APPEND_OVERHEAD_BYTES, AppendBatch, Error, MAX_COMMAND_BYTES, MAX_DATAGRAM_BYTES, WireDomain,
    decode, decode_packet, decode_packet_into, decode_plain_packet_in, encode, encode_in,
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
fn storage_domains_isolate_control_and_data_frames() {
    let vote = Message::VoteResponse {
        term: 1,
        granted: true,
    };
    let ack = Message::AppendResponse {
        term: 1,
        accepted: true,
        match_index: 2,
        retry_index: 3,
    };
    let append = |previous| Message::AppendEntries {
        term: 1,
        prev_log_index: previous,
        prev_log_term: u64::from(previous > 0),
        leader_commit: 0,
        entry: Some(entry(previous + 1, 1, b"data")),
    };
    let domains = [WireDomain::Disk, WireDomain::Memory, WireDomain::NoStorage];
    for sender in domains {
        let mut batch =
            AppendBatch::with_frame_limit_in(append(0), MAX_DATAGRAM_BYTES, sender).unwrap();
        assert!(batch.try_push(&append(1)));
        let (packet, count) = batch.finish().next().unwrap();
        assert_eq!(count, 2);
        for receiver in domains {
            for (packet, expected, tail) in [
                (encode_in(&vote, sender).unwrap(), vote.clone(), None),
                (encode_in(&ack, sender).unwrap(), ack.clone(), None),
                (encode_in(&append(0), sender).unwrap(), append(0), None),
                (packet.clone(), append(0), Some(append(1))),
            ] {
                let mut rest = std::collections::VecDeque::from([vote.clone()]);
                let decoded = decode_plain_packet_in(packet, &mut rest, receiver);
                if sender == receiver {
                    assert_eq!(decoded.unwrap(), expected);
                    assert_eq!(rest.pop_front(), tail);
                } else {
                    assert_eq!(decoded, Err(Error::InvalidIdentity));
                }
                assert!(rest.is_empty());
            }
        }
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
        entry: Some(entry(12, 9, b"wide")),
    }));
    assert!(batch.finish().eq([(encoded.clone(), 1)]));
    assert_eq!(decode(encoded).unwrap(), message);
}

#[test]
fn datagram_and_single_command_limits_fit_ipv6_mtu() {
    assert_eq!(MAX_DATAGRAM_BYTES, 1_500 - 40 - 8);
    assert_eq!(MAX_COMMAND_BYTES, 1_402);
}

#[test]
fn packs_44_small_commands_with_one_term_and_implicit_lengths() {
    let messages: Vec<_> = (1..=45)
        .map(|index| Message::AppendEntries {
            term: 9,
            prev_log_index: index - 1,
            prev_log_term: if index == 1 { 0 } else { 9 },
            leader_commit: 7,
            entry: Some(entry(index, 9, &[u8::try_from(index).unwrap(); 32])),
        })
        .collect();
    let mut batch = AppendBatch::new(messages[0].clone()).unwrap();
    for message in &messages[1..44] {
        assert!(batch.try_push(message));
    }
    assert!(!batch.try_push(&messages[44]));
    let (encoded, count) = batch.finish().next().unwrap();
    assert_eq!(count, 44);
    assert_eq!(encoded.len(), MAX_DATAGRAM_BYTES);
    let (first, rest) = decode_packet(encoded).unwrap();
    assert!(
        std::iter::once(first)
            .chain(rest)
            .eq(messages[..44].iter().cloned())
    );
}

#[test]
fn switching_to_variable_lengths_keeps_every_command() {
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
    let mut batch = AppendBatch::new(messages[0].clone()).unwrap();
    for message in &messages[1..] {
        assert!(batch.try_push(message));
    }
    let (frame, count) = batch.finish().next().unwrap();
    assert_eq!(count, 4);
    assert_eq!(frame.len(), 44 + 4 * 2 + 12);
    let malformed = edit(frame.clone(), |bytes| {
        bytes[40..42].copy_from_slice(&u16::MAX.to_be_bytes());
        rewrite_checksum(bytes);
    });
    assert_eq!(decode_packet(malformed), Err(Error::InvalidLength));
    let mut reuse = std::collections::VecDeque::with_capacity(8);
    let capacity = reuse.capacity();
    let late_error = edit(frame.clone(), |bytes| {
        bytes[52..54].copy_from_slice(&u16::MAX.to_be_bytes());
        rewrite_checksum(bytes);
    });
    assert_eq!(
        decode_packet_into(late_error, &mut reuse),
        Err(Error::InvalidLength)
    );
    assert!(reuse.is_empty());
    let first = decode_packet_into(frame, &mut reuse).unwrap();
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
        let mut batch = AppendBatch::new(first.clone()).unwrap();
        assert!(batch.try_push(&second));
        assert!(!batch.try_push(&append(4, old_term, leader_term, b"d")));
        let (encoded, count) = batch.finish().next().unwrap();
        assert_eq!(count, 2);
        let length_prefixes = if command.len() == 1 { 0 } else { 4 };
        assert_eq!(encoded.len(), 44 + 8 + length_prefixes + 1 + command.len());
        assert_eq!(decode_packet(encoded).unwrap(), (first, vec![second]));
    }
}

#[test]
fn compact_empty_commands_cannot_expand_an_unbounded_number_of_records() {
    let append = |index| Message::AppendEntries {
        term: 9,
        prev_log_index: index - 1,
        prev_log_term: 9,
        leader_commit: 0,
        entry: Some(entry(index, 9, b"")),
    };
    let mut batch = AppendBatch::new(append(1)).unwrap();
    for index in 2..=256 {
        assert!(batch.try_push(&append(index)));
    }
    assert!(!batch.try_push(&append(257)));
    let (frame, count) = batch.finish().next().unwrap();
    assert_eq!(count, 256);
    assert_eq!(frame.len(), 44);
    assert_eq!(decode_packet(frame.clone()).unwrap().1.len(), 255);
    let malformed = edit(frame, |bytes| {
        bytes[38..40].copy_from_slice(&u16::MAX.to_be_bytes());
        rewrite_checksum(bytes);
    });
    assert_eq!(decode_packet(malformed), Err(Error::InvalidLength));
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
    let (packet, _) = batch.finish().next().unwrap();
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
fn smaller_frame_limit_bounds_plain_batches() {
    const LIMIT: usize = 1422;
    let append = |index| Message::AppendEntries {
        term: 9,
        prev_log_index: index - 1,
        prev_log_term: 9,
        leader_commit: 0,
        entry: Some(entry(index, 9, &[0x5a; 32])),
    };
    let mut batch = AppendBatch::with_frame_limit(append(1), LIMIT).unwrap();
    for index in 2..=43 {
        assert!(batch.try_push(&append(index)));
    }
    assert!(!batch.try_push(&append(44)));
    let (frame, count) = batch.finish().next().unwrap();
    assert_eq!(count, 43);
    assert_eq!(frame.len(), 44 + 43 * 32);
    let (first, rest) = decode_packet(frame).unwrap();
    assert!(std::iter::once(first).chain(rest).eq((1..=43).map(append)));
}

// A fixed v8 header followed by a test-supplied raw command block. This also
// allows constructing compressed frames beyond the historical encoder's limits.
fn legacy_batch(kind: u8, count: u16, commands: &[u8]) -> Frame {
    let mut bytes = b"SKIF\x08".to_vec();
    bytes.push(kind);
    for field in [9u64, 3, 7, 2] {
        bytes.extend_from_slice(&field.to_be_bytes());
    }
    bytes.extend_from_slice(&count.to_be_bytes());
    if matches!(kind, 0x8c | 0x8d) {
        bytes.extend_from_slice(&(1u64 << 40).to_be_bytes());
    }
    bytes.extend_from_slice(&u16::try_from(commands.len()).unwrap().to_be_bytes());
    bytes.extend(lz4_flex::block::compress(commands));
    bytes.extend([0; CHECKSUM_BYTES]);
    rewrite_checksum(&mut bytes);
    bytes.into()
}

#[test]
fn legacy_compressed_batches_decode_only_through_the_legacy_path() {
    for (kind, term, payload, second) in [
        (0x8a, 9, b"firstnext!".as_slice(), b"next!".as_slice()),
        (0x8b, 9, b"\0\x05first\0\x04next", b"next"),
        (0x8c, 1 << 40, b"firstnext!", b"next!"),
        (0x8d, 1 << 40, b"\0\x05first\0\x04next", b"next"),
    ] {
        let frame = legacy_batch(kind, 2, payload);
        let (first, rest) = decode_packet(frame.clone()).unwrap();
        let append = |index, prev_log_term, command| Message::AppendEntries {
            term: 9,
            prev_log_index: index - 1,
            prev_log_term,
            leader_commit: 2,
            entry: Some(entry(index, term, command)),
        };
        assert_eq!(first, append(4, 7, b"first"));
        assert_eq!(rest, [append(5, term, second)]);
        let mut rest = std::collections::VecDeque::from([first]);
        assert_eq!(
            decode_plain_packet_in(frame, &mut rest, WireDomain::Disk),
            Err(Error::InvalidFields)
        );
        assert!(rest.is_empty());
    }
}

#[test]
fn legacy_compressed_batches_reject_bad_lengths_and_truncated_blocks() {
    let frame = legacy_batch(0x8a, 2, &[0x5a; 64]);
    for length in [0u16, 65, u16::MAX] {
        let invalid = edit(frame.clone(), |bytes| {
            bytes[40..42].copy_from_slice(&length.to_be_bytes());
            rewrite_checksum(bytes);
        });
        assert_eq!(decode_packet(invalid), Err(Error::InvalidLength));
    }
    let truncated = edit(frame, |bytes| {
        bytes.remove(bytes.len() - CHECKSUM_BYTES - 1);
        rewrite_checksum(bytes);
    });
    assert!(decode_packet(truncated).is_err());
}

#[test]
fn legacy_compressed_batches_bound_expansion_command_size_and_count() {
    // 44-byte batch overhead plus nine length prefixes and commands uses 6 MTUs.
    for last_len in [650u16, 651] {
        let mut commands = Vec::new();
        for len in [1000u16; 8].into_iter().chain([last_len]) {
            commands.extend_from_slice(&len.to_be_bytes());
            commands.resize(commands.len() + usize::from(len), 0x5a);
        }
        let decoded = decode_packet(legacy_batch(0x8b, 9, &commands));
        if last_len == 650 {
            assert_eq!(decoded.unwrap().1.len(), 8);
        } else {
            assert_eq!(decoded, Err(Error::InvalidLength));
        }
    }
    assert_eq!(
        decode_packet(legacy_batch(0x8a, 2, &vec![0; 2 * (MAX_COMMAND_BYTES + 1)])),
        Err(Error::InvalidLength)
    );
    assert_eq!(
        decode_packet(legacy_batch(0x8a, 256, &[0; 256]))
            .unwrap()
            .1
            .len(),
        255
    );
    for count in [1, 257] {
        let frame = legacy_batch(0x8a, count, &vec![0; usize::from(count)]);
        assert_eq!(decode_packet(frame), Err(Error::InvalidLength));
    }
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
