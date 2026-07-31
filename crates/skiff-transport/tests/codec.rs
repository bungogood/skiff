use crc32c::{crc32c, crc32c_append};
use skiff_core::{Entry, Message};
use skiff_transport::protocol::{
    Error, HEADER_BYTES, MAX_COMMAND_BYTES, MAX_DATAGRAM_BYTES, MAX_ENTRIES, decode, encode,
};

const CHECKSUM_OFFSET: usize = 56;

fn round_trip(message: &Message) {
    assert_eq!(decode(&encode(message).unwrap()).unwrap(), *message);
}

fn entry(index: u64, term: u64, command: &[u8]) -> Entry {
    Entry {
        index,
        term,
        command: command.to_vec(),
    }
}

fn rewrite_checksum(bytes: &mut [u8]) {
    let checksum = crc32c_append(
        crc32c(&bytes[..CHECKSUM_OFFSET]),
        &bytes[CHECKSUM_OFFSET + 4..],
    );
    bytes[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4].copy_from_slice(&checksum.to_be_bytes());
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
        entries: Vec::new(),
    });
}

#[test]
fn multi_entry_append_round_trips_full_entries_and_mixed_terms() {
    let message = Message::AppendEntries {
        term: 12,
        prev_log_index: 40,
        prev_log_term: 5,
        leader_commit: 41,
        entries: vec![
            entry(41, 5, b"first command"),
            entry(42, 9, b"second command with a different term"),
            entry(43, 12, &[]),
        ],
    };

    let encoded = encode(&message).unwrap();
    assert!(encoded.len() <= MAX_DATAGRAM_BYTES);
    assert_eq!(decode(&encoded).unwrap(), message);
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
fn maximum_empty_entry_batch_round_trips() {
    let entries = (1..=u64::try_from(MAX_ENTRIES).unwrap())
        .map(|index| entry(index, index % 3, &[]))
        .collect();
    let message = Message::AppendEntries {
        term: 9,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entries,
    };

    let encoded = encode(&message).unwrap();
    assert!(encoded.len() <= MAX_DATAGRAM_BYTES);
    assert_eq!(decode(&encoded).unwrap(), message);
}

#[test]
fn largest_single_entry_command_fills_the_datagram() {
    let message = Message::AppendEntries {
        term: 9,
        prev_log_index: 10,
        prev_log_term: 8,
        leader_commit: 10,
        entries: vec![entry(11, 9, &vec![0x5a; MAX_COMMAND_BYTES])],
    };

    let encoded = encode(&message).unwrap();
    assert_eq!(encoded.len(), MAX_DATAGRAM_BYTES);
    assert_eq!(decode(&encoded).unwrap(), message);
}

#[test]
fn datagram_and_single_command_limits_fit_ipv6_mtu() {
    assert_eq!(MAX_DATAGRAM_BYTES, 1_500 - 40 - 8);
    assert_eq!(MAX_COMMAND_BYTES, 1_368);
}

#[test]
fn corruption_is_rejected() {
    let mut encoded = encode(&Message::AppendEntries {
        term: 1,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entries: vec![entry(1, 1, b"command")],
    })
    .unwrap();
    *encoded.last_mut().unwrap() ^= 1;

    assert_eq!(decode(&encoded), Err(Error::Checksum));
}

#[test]
fn fixed_and_entry_reserved_fields_are_rejected() {
    let message = Message::AppendEntries {
        term: 2,
        prev_log_index: 4,
        prev_log_term: 1,
        leader_commit: 3,
        entries: vec![entry(5, 2, b"x")],
    };

    let mut fixed_reserved = encode(&message).unwrap();
    fixed_reserved[48] = 1;
    rewrite_checksum(&mut fixed_reserved);
    assert_eq!(decode(&fixed_reserved), Err(Error::ReservedFields));

    let mut entry_reserved = encode(&message).unwrap();
    entry_reserved[HEADER_BYTES + 18] = 1;
    rewrite_checksum(&mut entry_reserved);
    assert_eq!(decode(&entry_reserved), Err(Error::ReservedFields));
}

#[test]
fn every_truncation_is_rejected() {
    let encoded = encode(&Message::AppendEntries {
        term: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entries: vec![entry(1, 2, b"payload")],
    })
    .unwrap();

    for length in 0..encoded.len() {
        assert!(
            decode(&encoded[..length]).is_err(),
            "accepted length {length}"
        );
    }
}

#[test]
fn exact_declared_length_is_required() {
    let mut encoded = encode(&Message::VoteResponse {
        term: 2,
        granted: true,
    })
    .unwrap();
    encoded[8..10].copy_from_slice(&(u16::try_from(HEADER_BYTES + 1).unwrap()).to_be_bytes());
    rewrite_checksum(&mut encoded);

    assert_eq!(decode(&encoded), Err(Error::InvalidLength));
}

#[test]
fn append_entry_count_must_consume_the_exact_payload() {
    let mut encoded = encode(&Message::AppendEntries {
        term: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entries: vec![entry(1, 2, b"payload")],
    })
    .unwrap();
    encoded.push(0);
    let length = u16::try_from(encoded.len()).unwrap();
    encoded[8..10].copy_from_slice(&length.to_be_bytes());
    rewrite_checksum(&mut encoded);

    assert_eq!(decode(&encoded), Err(Error::InvalidEntries));
}

#[test]
fn unsupported_version_is_rejected() {
    let mut encoded = encode(&Message::VoteResponse {
        term: 2,
        granted: false,
    })
    .unwrap();
    encoded[4] ^= 1;

    assert_eq!(decode(&encoded), Err(Error::InvalidIdentity));
}

#[test]
fn invalid_boolean_representation_is_rejected() {
    let mut encoded = encode(&Message::VoteResponse {
        term: 2,
        granted: false,
    })
    .unwrap();
    encoded[12] = 2;
    rewrite_checksum(&mut encoded);

    assert_eq!(decode(&encoded), Err(Error::InvalidFields));
}

#[test]
fn oversized_append_is_rejected_before_allocation() {
    let message = Message::AppendEntries {
        term: 1,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entries: vec![entry(1, 1, &vec![0; MAX_DATAGRAM_BYTES])],
    };

    assert_eq!(encode(&message), Err(Error::InvalidLength));
}

#[test]
fn oversized_entry_count_and_non_contiguous_batches_are_rejected() {
    let too_many = Message::AppendEntries {
        term: 1,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entries: (1..=u64::try_from(MAX_ENTRIES + 1).unwrap())
            .map(|index| entry(index, 1, &[]))
            .collect(),
    };
    assert_eq!(encode(&too_many), Err(Error::InvalidLength));

    let gap = Message::AppendEntries {
        term: 1,
        prev_log_index: 8,
        prev_log_term: 1,
        leader_commit: 0,
        entries: vec![entry(10, 1, b"gap")],
    };
    assert_eq!(encode(&gap), Err(Error::InvalidEntries));
}
