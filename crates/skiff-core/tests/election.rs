use bytes::Bytes;
use skiff_core::{
    Effect, Entry, Event, HardState, LogRevision, Message, Node, RecoveredState, Role, Timer, Write,
};

fn node(id: u32) -> Node {
    Node::new(id, [1, 2, 3].into_iter().filter(|peer| *peer != id)).unwrap()
}

fn persist_campaign(node: &mut Node, state: HardState) -> Vec<Effect> {
    node.step(Event::HardStatePersisted(state))
}

#[test]
fn campaign_persists_term_and_self_vote_before_requesting_votes() {
    let mut node = node(1);
    let state = HardState {
        current_term: 1,
        voted_for: Some(1),
    };

    assert_eq!(
        node.step(Event::Campaign),
        vec![Effect::Persist(Write::HardState(state))]
    );
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.hard_state(), HardState::default());
    assert_eq!(
        node.step(Event::Received {
            from: 2,
            message: Message::AppendEntries {
                term: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                leader_commit: 0,
                entry: None,
            },
        }),
        [] as [Effect; 0]
    );

    let effects = persist_campaign(&mut node, state);
    assert_eq!(node.role(), Role::Candidate);
    assert_eq!(node.hard_state(), state);
    for recipient in [2, 3] {
        assert!(effects.contains(&Effect::Send {
            recipient,
            message: Message::RequestVote {
                term: 1,
                last_log_index: 0,
                last_log_term: 0
            },
        }));
    }
    assert!(effects.contains(&Effect::ResetTimer(Timer::Election)));
}

#[test]
fn candidate_becomes_leader_after_a_majority_and_heartbeats_are_empty_appends() {
    let mut node = node(1);
    let state = HardState {
        current_term: 1,
        voted_for: Some(1),
    };
    node.step(Event::ElectionTimeout);
    persist_campaign(&mut node, state);

    let effects = node.step(Event::Received {
        from: 2,
        message: Message::VoteResponse {
            term: 1,
            granted: true,
        },
    });
    assert_eq!(node.role(), Role::Leader);
    assert_eq!(node.leader_id(), Some(1));
    for recipient in [2, 3] {
        assert!(effects.contains(&Effect::SendAppend {
            route: skiff_core::AppendRoute::Peer(recipient),
            message: Message::AppendEntries {
                term: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                leader_commit: 0,
                entry: None
            },
        }));
    }
    assert!(effects.contains(&Effect::ResetTimer(Timer::Heartbeat)));
}

#[test]
fn granted_vote_is_not_sent_before_hard_state_is_persisted() {
    let mut node = node(1);
    let state = HardState {
        current_term: 4,
        voted_for: Some(2),
    };
    assert_eq!(
        node.step(Event::Received {
            from: 2,
            message: Message::RequestVote {
                term: 4,
                last_log_index: 0,
                last_log_term: 0,
            },
        }),
        vec![Effect::Persist(Write::HardState(state))]
    );
    assert_eq!(node.hard_state(), HardState::default());
    assert_eq!(
        node.step(Event::HardStatePersisted(state)),
        vec![
            Effect::Send {
                recipient: 2,
                message: Message::VoteResponse {
                    term: 4,
                    granted: true,
                },
            },
            Effect::ResetTimer(Timer::Election),
        ]
    );
}

#[test]
fn higher_term_vote_checks_appends_queued_ahead_of_the_vote() {
    let mut node = node(1);
    let entry = Entry {
        index: 1,
        term: 1,
        command: Bytes::from_static(b"one"),
    };
    let term_one = HardState {
        current_term: 1,
        voted_for: None,
    };
    node.step(Event::Received {
        from: 2,
        message: Message::AppendEntries {
            term: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            entry: Some(entry),
        },
    });
    node.step(Event::HardStatePersisted(term_one));
    assert_eq!(node.durable_index(), 0);

    let term_two = HardState {
        current_term: 2,
        voted_for: None,
    };
    assert_eq!(
        node.step(Event::Received {
            from: 2,
            message: Message::RequestVote {
                term: 2,
                last_log_index: 0,
                last_log_term: 0,
            },
        }),
        vec![Effect::Persist(Write::HardState(term_two))]
    );
    assert_eq!(
        node.step(Event::LogDurable {
            revision: LogRevision::INITIAL,
            through: 1,
        }),
        [] as [Effect; 0]
    );
    assert_eq!(node.durable_index(), 1);
    assert_eq!(
        node.step(Event::HardStatePersisted(term_two)),
        vec![
            Effect::Send {
                recipient: 2,
                message: Message::VoteResponse {
                    term: 2,
                    granted: false,
                },
            },
            Effect::ResetTimer(Timer::Election),
        ]
    );
}

#[test]
fn recovered_voter_compares_log_term_before_length() {
    for (last_log_term, last_log_index, granted) in
        [(1, 3, false), (3, 1, true), (2, 1, false), (2, 2, true)]
    {
        let mut node = Node::recover(
            1,
            [2, 3],
            RecoveredState {
                hard_state: HardState {
                    current_term: 3,
                    voted_for: None,
                },
                log: (1..=2)
                    .map(|index| Entry {
                        term: 2,
                        index,
                        command: Bytes::new(),
                    })
                    .collect(),
            },
        )
        .unwrap();
        let next_state = HardState {
            current_term: 4,
            voted_for: granted.then_some(2),
        };
        assert_eq!(
            node.step(Event::Received {
                from: 2,
                message: Message::RequestVote {
                    term: 4,
                    last_log_term,
                    last_log_index,
                },
            }),
            vec![Effect::Persist(Write::HardState(next_state))]
        );
        assert!(
            node.step(Event::HardStatePersisted(next_state))
                .contains(&Effect::Send {
                    recipient: 2,
                    message: Message::VoteResponse { term: 4, granted },
                })
        );
    }
}

#[test]
fn higher_term_append_is_persisted_before_leader_is_accepted() {
    let mut node = node(1);
    let campaign = HardState {
        current_term: 1,
        voted_for: Some(1),
    };
    node.step(Event::Campaign);
    node.step(Event::HardStatePersisted(campaign));
    node.step(Event::Received {
        from: 2,
        message: Message::VoteResponse {
            term: 1,
            granted: true,
        },
    });

    let append = Message::AppendEntries {
        term: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entry: None,
    };
    let higher = HardState {
        current_term: 2,
        voted_for: None,
    };
    assert_eq!(
        node.step(Event::Received {
            from: 3,
            message: append,
        }),
        vec![Effect::Persist(Write::HardState(higher))]
    );
    assert_eq!(node.role(), Role::Leader);

    let effects = node.step(Event::HardStatePersisted(higher));
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.leader_id(), Some(3));
    assert!(effects.contains(&Effect::ResetTimer(Timer::Election)));
    assert!(effects.contains(&Effect::Send {
        recipient: 3,
        message: Message::AppendResponse {
            term: 2,
            accepted: true,
            match_index: 0,
            retry_index: 1
        },
    }));
}

#[test]
fn log_durability_completion_is_recorded_while_a_hard_state_write_is_pending() {
    let mut node = node(1);
    let term_one = HardState {
        current_term: 1,
        voted_for: None,
    };
    let entry = Entry {
        index: 1,
        term: 1,
        command: Bytes::from_static(b"one"),
    };
    node.step(Event::Received {
        from: 2,
        message: Message::AppendEntries {
            term: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            entry: Some(entry),
        },
    });
    node.step(Event::HardStatePersisted(term_one));

    let campaign = HardState {
        current_term: 2,
        voted_for: Some(1),
    };
    assert_eq!(
        node.step(Event::Campaign),
        vec![Effect::Persist(Write::HardState(campaign))]
    );
    assert_eq!(
        node.step(Event::LogDurable {
            revision: LogRevision::INITIAL,
            through: 1,
        }),
        [] as [Effect; 0]
    );
    assert_eq!(node.durable_index(), 1);

    let effects = node.step(Event::HardStatePersisted(campaign));
    assert!(effects.contains(&Effect::Send {
        recipient: 2,
        message: Message::RequestVote {
            term: 2,
            last_log_index: 1,
            last_log_term: 1
        },
    }));
}
