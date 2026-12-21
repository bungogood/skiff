use bytes::Bytes;
use skiff_core::{
    Effect, Entry, Event, HardState, LogRevision, Message, Node, NodeId, ProposalError, Role,
};

fn appends(effects: &[Effect]) -> impl Iterator<Item = (NodeId, u64, Option<&Entry>)> {
    effects.iter().filter_map(|effect| {
        let Effect::Send {
            recipient,
            message:
                Message::AppendEntries {
                    leader_commit,
                    entry,
                    ..
                },
        } = effect
        else {
            return None;
        };
        Some((*recipient, *leader_commit, entry.as_ref()))
    })
}

fn leader() -> Node {
    let mut node = Node::new(1, [2, 3]).unwrap();
    let state = HardState {
        current_term: 1,
        voted_for: Some(1),
    };
    node.step(Event::Campaign);
    node.step(Event::HardStatePersisted(state));
    node.step(Event::Received {
        from: 2,
        message: Message::VoteResponse {
            term: 1,
            granted: true,
        },
    });
    assert_eq!(node.role(), Role::Leader);
    node
}

fn propose_durable(node: &mut Node) {
    let Effect::PersistLog {
        revision: LogRevision::INITIAL,
        entry,
    } = node.propose(Bytes::from_static(b"command")).unwrap()
    else {
        panic!("expected the proposal to append to the initial log");
    };
    assert_eq!(entry.index, 1);
    let effects = node.step(Event::LogDurable {
        revision: LogRevision::INITIAL,
        through: 1,
    });
    assert_eq!(node.commit_index(), 0);
    assert_eq!(
        appends(&effects)
            .filter(|(_, _, entry)| entry.is_some())
            .count(),
        2
    );
}

#[test]
fn leader_commits_after_one_follower_acknowledges_durability() {
    let mut node = leader();
    propose_durable(&mut node);

    let effects = node.step(Event::Received {
        from: 2,
        message: Message::AppendResponse {
            term: 1,
            accepted: true,
            match_index: 1,
            retry_index: 2,
        },
    });
    assert_eq!(node.peer_match_index(2), Some(1));
    assert_eq!(node.commit_index(), 1);
    assert_eq!(node.applied_index(), 0);
    assert!(effects.contains(&Effect::Apply(node.log().to_vec())));
    assert!(appends(&effects).any(|(_, commit, entry)| commit == 1 && entry.is_none()));
}

#[test]
fn leader_does_not_commit_without_its_own_durability() {
    let mut node = leader();
    node.propose(Bytes::from_static(b"command")).unwrap();
    assert!(
        node.step(Event::Received {
            from: 2,
            message: Message::AppendResponse {
                term: 1,
                accepted: true,
                match_index: 1,
                retry_index: 2,
            },
        })
        .is_empty()
    );
    assert_eq!(node.commit_index(), 0);
    assert_eq!(node.peer_match_index(2), Some(0));
}

#[test]
fn higher_term_steps_down_even_when_the_append_is_invalid() {
    let mut node = leader();
    let state = HardState {
        current_term: 2,
        voted_for: None,
    };
    assert_eq!(
        node.step(Event::Received {
            from: 2,
            message: Message::AppendEntries {
                term: 2,
                prev_log_index: 0,
                prev_log_term: 0,
                leader_commit: 0,
                entry: Some(skiff_core::Entry {
                    index: 1,
                    term: 3,
                    command: Bytes::from_static(b"invalid term"),
                }),
            },
        }),
        [Effect::PersistHardState(state)]
    );
    let command = Bytes::from_static(b"retry after barrier");
    assert_eq!(
        node.propose(command.clone()),
        Err(ProposalError::Retry(command.clone()))
    );
    assert!(node.log().is_empty());
    node.step(Event::HardStatePersisted(state));
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.leader_id(), None);
    assert_eq!(node.peer_match_index(2), None);
    assert_eq!(
        node.propose(command.clone()),
        Err(ProposalError::NotLeader {
            leader: None,
            command
        })
    );
}

#[test]
fn rejected_append_retries_from_the_follower_supplied_index() {
    let mut node = leader();
    propose_durable(&mut node);

    let effects = node.step(Event::Received {
        from: 2,
        message: Message::AppendResponse {
            term: 1,
            accepted: false,
            match_index: 0,
            retry_index: 1,
        },
    });
    let [
        Effect::Send {
            recipient: 2,
            message:
                Message::AppendEntries {
                    prev_log_index: 0,
                    entry: Some(_),
                    ..
                },
        },
    ] = effects.as_slice()
    else {
        panic!("expected one retry from the start of the log");
    };
}

#[test]
fn stale_and_unknown_responses_cannot_advance_progress() {
    let mut node = leader();
    propose_durable(&mut node);
    for (from, term) in [(2, 0), (4, 1)] {
        assert!(
            node.step(Event::Received {
                from,
                message: Message::AppendResponse {
                    term,
                    accepted: true,
                    match_index: 1,
                    retry_index: 2,
                },
            })
            .is_empty()
        );
    }
    assert_eq!(node.commit_index(), 0);
    assert_eq!(node.peer_match_index(2), Some(0));
}

#[test]
fn heartbeat_timeout_retransmits_a_lost_append() {
    let mut node = leader();
    propose_durable(&mut node);

    let effects = node.step(Event::HeartbeatTimeout);
    assert_eq!(
        appends(&effects)
            .filter(|(_, _, entry)| entry.is_some())
            .count(),
        2
    );
}

#[test]
fn catch_up_streams_one_entry_per_accepted_response() {
    let mut node = leader();
    for command in [&b"one"[..], &b"two"[..], &b"three"[..]] {
        node.propose(Bytes::copy_from_slice(command)).unwrap();
    }
    let initial = node.step(Event::LogDurable {
        revision: LogRevision::INITIAL,
        through: 3,
    });
    assert!(appends(&initial).all(|(_, _, entry)| entry.is_some()));

    for (matched, next) in [(1, 2), (2, 3)] {
        let effects = node.step(Event::Received {
            from: 2,
            message: Message::AppendResponse {
                term: 1,
                accepted: true,
                match_index: matched,
                retry_index: matched + 1,
            },
        });
        assert!(appends(&effects).any(|(peer, _, entry)| {
            peer == 2 && entry.is_some_and(|entry| entry.index == next)
        }));
        assert!(appends(&effects).all(|(_, _, entry)| entry.is_some()));
    }
}
