use bytes::Bytes;
use skiff_core::{Effect, Event, HardState, Message, Node, Role};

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
    assert!(matches!(
        node.step(Event::Propose(Bytes::from_static(b"command"))).as_slice(),
        [Effect::PersistLog(entry)] if entry.index == 1
    ));
    let effects = node.step(Event::LogDurable(1));
    assert_eq!(node.commit_index(), 0);
    assert_eq!(
        effects
            .iter()
            .filter(|effect| matches!(effect, Effect::Send {
                message: Message::AppendEntries { entry, .. }, ..
            } if entry.is_some()))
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
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::Apply(_)))
    );
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::Send {
            message: Message::AppendEntries {
                leader_commit: 1,
                entry,
                ..
            },
            ..
        } if entry.is_none()
    )));
}

#[test]
fn leader_does_not_commit_without_its_own_durability() {
    let mut node = leader();
    node.step(Event::Propose(Bytes::from_static(b"command")));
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
    assert!(matches!(
        effects.as_slice(),
        [Effect::Send {
            recipient: 2,
            message: Message::AppendEntries {
                prev_log_index: 0,
                entry,
                ..
            },
        }] if entry.is_some()
    ));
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
        effects
            .iter()
            .filter(|effect| matches!(
                effect,
                Effect::Send {
                    message: Message::AppendEntries { entry, .. },
                    ..
                } if entry.is_some()
            ))
            .count(),
        2
    );
}

#[test]
fn catch_up_streams_one_entry_per_accepted_response() {
    let mut node = leader();
    for command in [&b"one"[..], &b"two"[..], &b"three"[..]] {
        node.step(Event::Propose(Bytes::copy_from_slice(command)));
    }
    let initial = node.step(Event::LogDurable(3));
    assert!(initial.iter().all(|effect| !matches!(
        effect,
        Effect::Send {
            message: Message::AppendEntries { entry, .. },
            ..
        } if entry.is_none()
    )));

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
        assert!(effects.iter().any(|effect| matches!(
            effect,
            Effect::Send {
                recipient: 2,
                message: Message::AppendEntries { entry: Some(entry), .. },
            } if entry.index == next
        )));
        assert!(effects.iter().all(|effect| !matches!(
            effect,
            Effect::Send {
                message: Message::AppendEntries { entry, .. },
                ..
            } if entry.is_none()
        )));
    }
}
