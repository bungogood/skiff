use bytes::Bytes;
use skiff_core::{Effect, Entry, Event, HardState, Message, Node, RecoveredState, Timer};

fn entry(index: u64) -> Entry {
    Entry {
        index,
        term: 1,
        command: Bytes::from(vec![u8::try_from(index).unwrap(); 32]),
    }
}

fn append(entry: Option<Entry>, leader_commit: u64) -> Message {
    let prev_log_index = entry.as_ref().map_or(0, |entry| entry.index - 1);
    Message::AppendEntries {
        term: 1,
        prev_log_index,
        prev_log_term: u64::from(prev_log_index != 0),
        leader_commit,
        entry,
    }
}

fn follower() -> Node {
    Node::new(2, [1, 3]).unwrap()
}

fn receive(node: &mut Node, message: Message) -> Vec<Effect> {
    let effects = node.step(Event::Received { from: 1, message });
    if effects
        == vec![Effect::PersistHardState(HardState {
            current_term: 1,
            voted_for: None,
        })]
    {
        node.step(Event::HardStatePersisted(HardState {
            current_term: 1,
            voted_for: None,
        }))
    } else {
        effects
    }
}

#[test]
fn follower_never_acknowledges_before_durability() {
    let mut node = follower();
    let effects = receive(&mut node, append(Some(entry(1)), 0));
    assert!(effects.contains(&Effect::PersistLog(entry(1))));
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::Send { .. }))
    );

    let effects = node.step(Event::LogDurable(1));
    assert!(matches!(
        effects.as_slice(),
        [Effect::Send {
            message: Message::AppendResponse {
                match_index: 1,
                accepted: true,
                ..
            },
            ..
        }]
    ));
}

#[test]
fn durable_commit_requests_apply_without_advancing_applied_index() {
    let mut node = follower();
    receive(&mut node, append(Some(entry(1)), 3));
    receive(&mut node, append(Some(entry(2)), 3));
    receive(&mut node, append(Some(entry(3)), 3));

    let effects = node.step(Event::LogDurable(3));
    assert!(matches!(
        effects.last(),
        Some(Effect::Apply(entries)) if entries == &vec![entry(1), entry(2), entry(3)]
    ));
    assert_eq!(node.commit_index(), 3);
    assert_eq!(node.apply_requested_index(), 3);
    assert_eq!(node.applied_index(), 0);
    assert!(node.step(Event::LogDurable(3)).is_empty());

    assert!(node.step(Event::ApplicationCompleted(2)).is_empty());
    assert_eq!(node.applied_index(), 2);
    assert!(node.step(Event::ApplicationCompleted(3)).is_empty());
    assert_eq!(node.applied_index(), 3);
    assert!(node.step(Event::ApplicationCompleted(3)).is_empty());
}

#[test]
fn predecessor_gap_is_rejected_with_explicit_retry_index() {
    let mut node = follower();
    let message = Message::AppendEntries {
        term: 1,
        prev_log_index: 4,
        prev_log_term: 1,
        leader_commit: 0,
        entry: Some(entry(5)),
    };
    let effects = receive(&mut node, message);
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::Send {
            message: Message::AppendResponse {
                accepted: false,
                retry_index: 1,
                ..
            },
            ..
        }
    )));
}

#[test]
fn predecessor_mismatch_supplies_a_backward_retry_index() {
    let mut node = Node::recover(
        2,
        [1, 3],
        RecoveredState {
            hard_state: HardState {
                current_term: 2,
                voted_for: None,
            },
            log: vec![entry(1), entry(2)],
        },
    )
    .unwrap();

    let effects = node.step(Event::Received {
        from: 1,
        message: Message::AppendEntries {
            term: 2,
            prev_log_index: 2,
            prev_log_term: 2,
            leader_commit: 0,
            entry: None,
        },
    });
    assert!(effects.contains(&Effect::Send {
        recipient: 1,
        message: Message::AppendResponse {
            term: 2,
            accepted: false,
            match_index: 0,
            retry_index: 2,
        },
    }));
    assert!(effects.contains(&Effect::ResetTimer(Timer::Election)));
}

#[test]
fn invalid_entry_terms_do_not_mutate_or_persist_the_log() {
    for invalid_term in [0, 2] {
        let mut node = Node::recover(
            2,
            [1, 3],
            RecoveredState {
                hard_state: HardState {
                    current_term: 1,
                    voted_for: None,
                },
                log: Vec::new(),
            },
        )
        .unwrap();
        let mut invalid = entry(1);
        invalid.term = invalid_term;

        let effects = node.step(Event::Received {
            from: 1,
            message: append(Some(invalid), 0),
        });

        assert!(node.log().is_empty());
        assert_eq!(node.durable_index(), 0);
        assert!(
            !effects
                .iter()
                .any(|effect| matches!(effect, Effect::PersistLog(_)))
        );
        assert!(effects.iter().any(|effect| matches!(
            effect,
            Effect::Send {
                message: Message::AppendResponse {
                    accepted: false,
                    ..
                },
                ..
            }
        )));
    }
}

#[test]
fn retransmission_of_durable_entry_is_idempotent() {
    let mut node = follower();
    receive(&mut node, append(Some(entry(1)), 0));
    node.step(Event::LogDurable(1));

    let effects = receive(&mut node, append(Some(entry(1)), 1));
    assert_eq!(
        effects
            .iter()
            .filter(|effect| matches!(effect, Effect::Send { .. }))
            .count(),
        1
    );
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::Apply(entries) if entries == &vec![entry(1)]
    )));
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::PersistLog(_)))
    );
}

#[test]
fn duplicate_before_durability_does_not_duplicate_pending_ack() {
    let mut node = follower();
    let request = append(Some(entry(1)), 0);
    assert!(
        receive(&mut node, request.clone())
            .iter()
            .any(|effect| matches!(effect, Effect::PersistLog(_)))
    );
    assert!(
        !receive(&mut node, request)
            .iter()
            .any(|effect| matches!(effect, Effect::PersistLog(_)))
    );

    let effects = node.step(Event::LogDurable(1));
    assert_eq!(
        effects
            .iter()
            .filter(|effect| matches!(effect, Effect::Send { .. }))
            .count(),
        1
    );
}

#[test]
#[should_panic(expected = "application completed beyond the requested index")]
fn application_cannot_complete_beyond_the_requested_index() {
    follower().step(Event::ApplicationCompleted(1));
}

#[test]
#[should_panic(expected = "applied index cannot move backwards")]
fn application_completion_cannot_move_backwards() {
    let mut node = follower();
    receive(&mut node, append(Some(entry(1)), 1));
    node.step(Event::LogDurable(1));
    node.step(Event::ApplicationCompleted(1));
    node.step(Event::ApplicationCompleted(0));
}
