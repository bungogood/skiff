use skiff_transport::protocol::{Error, MAX_COMMAND_BYTES, Packet};

#[test]
fn append_round_trips_at_maximum_size() {
    let packet = Packet::Append {
        sender: 1,
        term: 7,
        log_index: 42,
        commit_index: 40,
        command: vec![0x5a; MAX_COMMAND_BYTES],
    };

    let encoded = packet.encode().unwrap();
    assert_eq!(encoded.len(), 1472);
    assert_eq!(Packet::decode(&encoded).unwrap(), packet);
}

#[test]
fn acknowledgement_round_trips() {
    let packet = Packet::Acknowledge {
        sender: 2,
        term: 7,
        durable_index: 42,
    };

    assert_eq!(Packet::decode(&packet.encode().unwrap()).unwrap(), packet);
}

#[test]
fn repair_request_round_trips() {
    let packet = Packet::RepairRequest {
        sender: 2,
        term: 7,
        missing_index: 41,
        durable_index: 32,
    };

    assert_eq!(Packet::decode(&packet.encode().unwrap()).unwrap(), packet);
}

#[test]
fn repair_request_rejects_zero_index() {
    let packet = Packet::RepairRequest {
        sender: 2,
        term: 7,
        missing_index: 0,
        durable_index: 0,
    };

    assert_eq!(
        Packet::decode(&packet.encode().unwrap()),
        Err(Error::InvalidRepairRequest)
    );
}

#[test]
fn request_vote_round_trips() {
    let packet = Packet::RequestVote {
        sender: 2,
        term: 9,
        last_log_index: 42,
        last_log_term: 8,
    };
    assert_eq!(Packet::decode(&packet.encode().unwrap()).unwrap(), packet);
}

#[test]
fn vote_responses_round_trip() {
    for granted in [false, true] {
        let packet = Packet::VoteResponse {
            sender: 3,
            term: 9,
            granted,
        };
        assert_eq!(Packet::decode(&packet.encode().unwrap()).unwrap(), packet);
    }
}

#[test]
fn heartbeat_round_trips() {
    let packet = Packet::Heartbeat { sender: 1, term: 9 };
    assert_eq!(Packet::decode(&packet.encode().unwrap()).unwrap(), packet);
}

#[test]
fn corruption_is_rejected() {
    let mut encoded = Packet::Append {
        sender: 1,
        term: 1,
        log_index: 1,
        commit_index: 0,
        command: b"command".to_vec(),
    }
    .encode()
    .unwrap();
    *encoded.last_mut().unwrap() ^= 1;

    assert_eq!(Packet::decode(&encoded), Err(Error::Checksum));
}

#[test]
fn oversized_command_is_rejected() {
    let packet = Packet::Append {
        sender: 1,
        term: 1,
        log_index: 1,
        commit_index: 0,
        command: vec![0; MAX_COMMAND_BYTES + 1],
    };

    assert_eq!(packet.encode(), Err(Error::InvalidLength));
}
