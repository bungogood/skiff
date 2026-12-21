use bytes::Bytes;
use skiff_core::{Entry, HardState, Node, RecoveredState, RecoveryError, Role};

fn entry(index: u64, term: u64) -> Entry {
    Entry {
        index,
        term,
        command: Bytes::from(vec![u8::try_from(index).unwrap()]),
    }
}

#[test]
fn recovers_a_durable_follower_conservatively() {
    let recovered = RecoveredState {
        hard_state: HardState {
            current_term: 4,
            voted_for: Some(2),
        },
        log: vec![entry(1, 2), entry(2, 4)],
    };

    let node = Node::recover(1, [2, 3], recovered.clone()).unwrap();

    assert_eq!(node.voters().iter().copied().collect::<Vec<_>>(), [1, 2, 3]);
    assert_eq!(node.hard_state(), recovered.hard_state);
    assert_eq!(node.log(), recovered.log);
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.durable_index(), 2);
    assert_eq!(node.commit_index(), 0);
    assert_eq!(node.apply_requested_index(), 0);
    assert_eq!(node.applied_index(), 0);
}

#[test]
fn rejects_invalid_voters_hard_state_and_log() {
    assert_eq!(
        Node::recover(1, [1, 2], RecoveredState::default()).unwrap_err(),
        RecoveryError::DuplicateVoter(1)
    );
    assert_eq!(
        Node::recover(
            1,
            [2, 3],
            RecoveredState {
                hard_state: HardState {
                    current_term: 2,
                    voted_for: Some(4),
                },
                log: Vec::new(),
            },
        )
        .unwrap_err(),
        RecoveryError::VoteOutsideVoters(4)
    );
    assert_eq!(
        Node::recover(
            1,
            [2, 3],
            RecoveredState {
                hard_state: HardState {
                    current_term: 0,
                    voted_for: Some(2),
                },
                log: Vec::new(),
            },
        )
        .unwrap_err(),
        RecoveryError::VoteInTermZero
    );
    assert_eq!(
        Node::recover(
            1,
            [2, 3],
            RecoveredState {
                hard_state: HardState {
                    current_term: 2,
                    voted_for: None,
                },
                log: vec![entry(1, 1), entry(3, 2)],
            },
        )
        .unwrap_err(),
        RecoveryError::NonContiguousLog {
            expected: 2,
            actual: 3,
        }
    );
    assert_eq!(
        Node::recover(
            1,
            [2, 3],
            RecoveredState {
                hard_state: HardState {
                    current_term: 2,
                    voted_for: None,
                },
                log: vec![entry(1, 3)],
            },
        )
        .unwrap_err(),
        RecoveryError::EntryTermAfterHardState {
            index: 1,
            entry_term: 3,
            current_term: 2
        }
    );
}
