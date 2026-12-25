use bytes::Bytes;
use skiff_core::{
    Effect, Entry, Event, HardState, LogRevision, Message, Node, RecoveredState, Timer, Write,
};

fn initial_durable(through: u64) -> Event {
    Event::LogDurable {
        revision: LogRevision::INITIAL,
        through,
    }
}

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
        == vec![Effect::Persist(Write::HardState(HardState {
            current_term: 1,
            voted_for: None,
        }))]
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
fn buffered_appends_do_not_cross_a_term_change() {
    let mut node = follower();
    receive(&mut node, append(Some(entry(2)), 0));
    assert_eq!(node.log(), []);
    assert!(node.resume_append().is_none());

    let state = HardState {
        current_term: 2,
        voted_for: None,
    };
    let replacement = Entry {
        term: 2,
        ..entry(1)
    };
    assert_eq!(
        node.step(Event::Received {
            from: 3,
            message: Message::AppendEntries {
                term: 2,
                prev_log_index: 0,
                prev_log_term: 0,
                leader_commit: 0,
                entry: Some(replacement.clone()),
            },
        }),
        [Effect::Persist(Write::HardState(state))]
    );
    node.step(Event::HardStatePersisted(state));
    assert!(node.resume_append().is_none());
    assert_eq!(node.log(), &[replacement]);
}

#[test]
fn a_discarded_out_of_order_append_still_reveals_a_gap() {
    let mut node = follower();
    let ahead = Entry {
        index: 300,
        term: 1,
        command: Bytes::from_static(b"ahead"),
    };
    receive(&mut node, append(Some(ahead), 0));
    assert_eq!(node.log(), []);
    assert!(node.resume_append().is_none());
    assert_eq!(node.durable_index(), 0);
    assert_eq!(node.take_beyond_reorder_horizon(), 1);
    assert_eq!(node.take_beyond_reorder_horizon(), 0);
    assert_eq!(
        node.step(Event::ReportAppendProgress),
        [Effect::Send {
            recipient: 1,
            message: Message::AppendGap {
                term: 1,
                first: 1,
                through: 300,
            },
        }]
    );
    assert_eq!(node.step(Event::ReportAppendProgress), [] as [Effect; 0]);
    receive(&mut node, append(None, 0));
    let refreshed = node.step(Event::ReportAppendProgress);
    assert!(refreshed.contains(&Effect::Send {
        recipient: 1,
        message: Message::AppendGap {
            term: 1,
            first: 1,
            through: 300,
        },
    }));
}

#[test]
fn follower_never_acknowledges_before_durability() {
    let mut node = follower();
    let effects = receive(&mut node, append(Some(entry(1)), 0));
    assert_eq!(
        effects,
        [
            Effect::ResetTimer(Timer::Election),
            Effect::Persist(Write::Append(LogRevision::INITIAL, entry(1))),
        ]
    );

    let effects = node.step(initial_durable(1));
    assert_eq!(
        effects,
        [Effect::Send {
            recipient: 1,
            message: Message::AppendResponse {
                term: 1,
                match_index: 1,
                accepted: true,
                retry_index: 2,
            },
        }]
    );
}

#[test]
fn in_order_append_fast_path_preserves_durable_ack_and_commit() {
    let mut fast = follower();
    let mut ordinary = follower();
    let first = append(Some(entry(1)), 0);
    assert_eq!(
        fast.accept_next_append(1, first.clone()),
        Err(first.clone())
    );
    receive(&mut fast, first.clone());
    receive(&mut ordinary, first);

    for index in 2..=4 {
        let message = append(Some(entry(index)), 4);
        assert_eq!(
            fast.accept_next_append(3, message.clone()),
            Err(message.clone())
        );
        assert_eq!(
            fast.accept_next_append(1, message.clone()),
            Ok((LogRevision::INITIAL, entry(index)))
        );
        receive(&mut ordinary, message);
    }
    assert_eq!(fast.log(), ordinary.log());
    assert_eq!(fast.commit_index(), 0);
    assert_eq!(
        fast.step(Event::ReportAppendProgress),
        ordinary.step(Event::ReportAppendProgress)
    );
    for through in [2, 4] {
        assert_eq!(
            fast.step(initial_durable(through)),
            ordinary.step(initial_durable(through))
        );
        assert_eq!(fast.commit_index(), through);
    }
}

#[test]
fn conflicting_durable_suffix_requires_its_own_completion() {
    let mut node = follower();
    receive(&mut node, append(Some(entry(1)), 1));
    receive(&mut node, append(Some(entry(2)), 1));
    receive(&mut node, append(Some(entry(3)), 1));
    node.step(initial_durable(3));

    let new_term = HardState {
        current_term: 2,
        voted_for: None,
    };
    let append_from_new_leader = |node: &mut Node, entry: Entry, prev_log_term| {
        node.step(Event::Received {
            from: 3,
            message: Message::AppendEntries {
                term: new_term.current_term,
                prev_log_index: entry.index - 1,
                prev_log_term,
                leader_commit: 2,
                entry: Some(entry),
            },
        })
    };
    let replacement = Entry {
        term: 2,
        ..entry(2)
    };
    append_from_new_leader(&mut node, replacement.clone(), 1);
    let effects = node.step(Event::HardStatePersisted(new_term));
    let [
        Effect::ResetTimer(Timer::Election),
        Effect::Persist(Write::ReplaceSuffix(revision, persisted)),
    ] = effects.as_slice()
    else {
        panic!("expected a replacement write");
    };
    let revision = *revision;
    assert_eq!(persisted, &replacement);
    assert_ne!(revision, LogRevision::INITIAL);
    assert_eq!(node.step(initial_durable(3)), [] as [Effect; 0]);
    assert_eq!(
        node.step(Event::LogSuffixReplaced(LogRevision::INITIAL)),
        [] as [Effect; 0]
    );
    assert_eq!(node.log(), &[entry(1), entry(2), entry(3)]);
    assert_eq!(node.commit_index(), 1);

    let effects = node.step(Event::LogSuffixReplaced(revision));
    assert!(effects.contains(&Effect::Send {
        recipient: 3,
        message: Message::AppendResponse {
            term: 2,
            accepted: true,
            match_index: 2,
            retry_index: 3,
        },
    }));
    assert_eq!(node.log(), &[entry(1), replacement]);
    assert_eq!(node.durable_index(), 2);
    assert_eq!(node.commit_index(), 2);

    let effects = append_from_new_leader(&mut node, entry(2), 1);
    assert!(effects.contains(&Effect::Send {
        recipient: 3,
        message: Message::AppendResponse {
            term: 2,
            accepted: false,
            match_index: 0,
            retry_index: 2
        },
    }));
    assert_eq!(node.log()[1].term, 2);

    let new_tail = Entry {
        term: 2,
        ..entry(3)
    };
    let effects = append_from_new_leader(&mut node, new_tail.clone(), 2);
    assert!(effects.contains(&Effect::Persist(Write::Append(revision, new_tail))));
    assert_eq!(node.step(initial_durable(3)), [] as [Effect; 0]);
    assert_eq!(node.durable_index(), 2);
    assert_eq!(
        node.step(Event::LogDurable {
            revision,
            through: 3,
        }),
        [Effect::Send {
            recipient: 3,
            message: Message::AppendResponse {
                term: 2,
                accepted: true,
                match_index: 3,
                retry_index: 4,
            },
        }]
    );
    assert_eq!(node.durable_index(), 3);
}

#[test]
fn durability_after_a_term_change_only_acknowledges_new_matches() {
    for leader in [1, 3] {
        let mut node = follower();
        receive(&mut node, append(Some(entry(1)), 0));

        let new_term = HardState {
            current_term: 2,
            voted_for: None,
        };
        assert_eq!(
            node.step(Event::Received {
                from: leader,
                message: Message::AppendEntries {
                    term: 2,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    leader_commit: 0,
                    entry: None,
                },
            }),
            [Effect::Persist(Write::HardState(new_term))]
        );
        node.step(Event::HardStatePersisted(new_term));
        assert_eq!(node.leader_id(), Some(leader));
        assert_eq!(node.step(initial_durable(1)), [] as [Effect; 0]);

        let effects = node.step(Event::Received {
            from: leader,
            message: Message::AppendEntries {
                term: 2,
                prev_log_index: 0,
                prev_log_term: 0,
                leader_commit: 0,
                entry: Some(entry(1)),
            },
        });
        assert_eq!(
            effects,
            [
                Effect::ResetTimer(Timer::Election),
                Effect::Send {
                    recipient: leader,
                    message: Message::AppendResponse {
                        term: 2,
                        accepted: true,
                        match_index: 1,
                        retry_index: 2,
                    },
                },
            ]
        );
    }
}

#[test]
fn a_receive_batch_reports_one_receipt_separately_from_its_durable_ack() {
    let mut node = follower();
    for through in 1..=3 {
        receive(&mut node, append(Some(entry(through)), 0));
    }
    assert_eq!(
        node.step(Event::ReportAppendProgress),
        [Effect::Send {
            recipient: 1,
            message: Message::AppendReceipt {
                term: 1,
                through: 3
            },
        }]
    );
    assert_eq!(node.step(Event::ReportAppendProgress), [] as [Effect; 0]);
    assert_eq!(node.durable_index(), 0);
    assert_eq!(
        node.step(initial_durable(2)),
        [Effect::Send {
            recipient: 1,
            message: Message::AppendResponse {
                term: 1,
                accepted: true,
                match_index: 2,
                retry_index: 3,
            },
        }]
    );
    assert_eq!(node.step(Event::ReportAppendProgress), [] as [Effect; 0]);
    assert_eq!(
        node.step(initial_durable(3)),
        [Effect::Send {
            recipient: 1,
            message: Message::AppendResponse {
                term: 1,
                accepted: true,
                match_index: 3,
                retry_index: 4,
            },
        }]
    );
}

#[test]
fn durable_commit_requests_apply_without_advancing_applied_index() {
    let mut node = follower();
    receive(&mut node, append(Some(entry(1)), 3));
    receive(&mut node, append(Some(entry(2)), 3));
    receive(&mut node, append(Some(entry(3)), 3));

    let effects = node.step(initial_durable(3));
    assert_eq!(
        effects,
        [
            Effect::Send {
                recipient: 1,
                message: Message::AppendResponse {
                    term: 1,
                    accepted: true,
                    match_index: 3,
                    retry_index: 4,
                },
            },
            Effect::Apply(vec![entry(1), entry(2), entry(3)]),
        ]
    );
    assert_eq!(node.commit_index(), 3);
    assert_eq!(node.apply_requested_index(), 3);
    assert_eq!(node.applied_index(), 0);
    assert_eq!(node.step(initial_durable(3)), [] as [Effect; 0]);

    assert_eq!(node.step(Event::ApplicationCompleted(2)), [] as [Effect; 0]);
    assert_eq!(node.applied_index(), 2);
    assert_eq!(node.step(Event::ApplicationCompleted(3)), [] as [Effect; 0]);
    assert_eq!(node.applied_index(), 3);
    assert_eq!(node.step(Event::ApplicationCompleted(3)), [] as [Effect; 0]);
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
    assert!(effects.contains(&Effect::Send {
        recipient: 1,
        message: Message::AppendResponse {
            term: 1,
            accepted: false,
            match_index: 0,
            retry_index: 1
        },
    }));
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
    let previous = Entry {
        term: 2,
        ..entry(1)
    };
    for invalid_term in [0, 1, 3] {
        let mut node = Node::recover(
            2,
            [1, 3],
            RecoveredState {
                hard_state: HardState {
                    current_term: 2,
                    voted_for: None,
                },
                log: vec![previous.clone()],
            },
        )
        .unwrap();
        let effects = node.step(Event::Received {
            from: 1,
            message: Message::AppendEntries {
                term: 2,
                prev_log_index: 1,
                prev_log_term: 2,
                leader_commit: 0,
                entry: Some(Entry {
                    term: invalid_term,
                    ..entry(2)
                }),
            },
        });

        assert_eq!(node.log(), std::slice::from_ref(&previous));
        assert_eq!(node.durable_index(), 1);
        assert_eq!(
            effects,
            [Effect::Send {
                recipient: 1,
                message: Message::AppendResponse {
                    term: 2,
                    accepted: false,
                    match_index: 0,
                    retry_index: 2
                },
            }]
        );
    }
}

#[test]
fn retransmission_of_durable_entry_is_idempotent() {
    let mut node = follower();
    receive(&mut node, append(Some(entry(1)), 0));
    node.step(initial_durable(1));

    let effects = receive(&mut node, append(Some(entry(1)), 1));
    assert_eq!(
        effects,
        [
            Effect::ResetTimer(Timer::Election),
            Effect::Send {
                recipient: 1,
                message: Message::AppendResponse {
                    term: 1,
                    accepted: true,
                    match_index: 1,
                    retry_index: 2
                },
            },
            Effect::Apply(vec![entry(1)]),
        ]
    );
}

#[test]
fn duplicate_before_durability_does_not_duplicate_pending_ack() {
    let mut node = follower();
    let request = append(Some(entry(1)), 0);
    assert!(
        receive(&mut node, request.clone()).contains(&Effect::Persist(Write::Append(
            LogRevision::INITIAL,
            entry(1)
        )))
    );
    assert_eq!(
        receive(&mut node, request),
        [Effect::ResetTimer(Timer::Election)]
    );

    let effects = node.step(initial_durable(1));
    assert_eq!(
        effects,
        [Effect::Send {
            recipient: 1,
            message: Message::AppendResponse {
                term: 1,
                accepted: true,
                match_index: 1,
                retry_index: 2
            },
        }]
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
    node.step(initial_durable(1));
    node.step(Event::ApplicationCompleted(1));
    node.step(Event::ApplicationCompleted(0));
}
