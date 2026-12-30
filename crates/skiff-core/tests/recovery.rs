use bytes::Bytes;
use skiff_core::{
    Effect, Entry, Event, HardState, HistoryEntry, LogHistory, LogPosition, Message, Node,
    RecoveredState, RecoveryError, RecoveryScan, Role, Write,
};

fn entry(index: u64, term: u64) -> Entry {
    Entry {
        index,
        term,
        command: Bytes::from(vec![u8::try_from(index).unwrap()]),
    }
}

#[derive(Debug)]
struct Retained(u64, Vec<HistoryEntry>);

impl LogHistory for Retained {
    fn read(&self, index: u64, through: u64) -> Result<HistoryEntry, String> {
        assert!((self.0 + 1..=through).contains(&index));
        Ok(self.1[usize::try_from(index - self.0 - 1).unwrap()].clone())
    }
}

fn recover_retained(suffix: &[Entry]) -> Node {
    let hard_state = HardState {
        current_term: 4,
        voted_for: None,
    };
    let anchor = LogPosition { index: 40, term: 4 };
    let mut byte_end = 900;
    let mut scan = RecoveryScan::from_snapshot(hard_state, anchor, byte_end);
    let entries = suffix
        .iter()
        .map(|entry| {
            byte_end += entry.replication_bytes();
            scan.record(entry.index, entry.term, entry.command.len(), byte_end);
            HistoryEntry {
                entry: entry.clone(),
                byte_end,
            }
        })
        .collect();
    Node::recover_from_scan(
        1,
        [2, 3],
        scan,
        suffix.last().map_or(anchor.index, |entry| entry.index),
        suffix.last().cloned(),
        Box::new(Retained(anchor.index, entries)),
    )
    .unwrap()
}

#[test]
fn compacted_recovery_validates_anchor_and_replays_only_retained_entries() {
    let mut node = recover_retained(&[entry(41, 4), entry(42, 4)]);
    assert_eq!(node.applied_index(), 40);
    assert_eq!(node.commit_index(), 40);
    assert_eq!(node.durable_index(), 42);
    let append = |previous, commit| Event::Received {
        from: 2,
        message: Message::AppendEntries {
            term: 4,
            prev_log_index: previous,
            prev_log_term: 4,
            leader_commit: commit,
            entry: None,
        },
    };
    assert!(node.step(append(39, 42)).contains(&Effect::Send {
        recipient: 2,
        message: Message::AppendResponse {
            term: 4,
            accepted: false,
            match_index: 0,
            retry_index: 41
        },
    }));
    assert_eq!(node.commit_index(), 40);
    assert!(node.step(append(40, 42)).contains(&Effect::Send {
        recipient: 2,
        message: Message::AppendResponse {
            term: 4,
            accepted: true,
            match_index: 40,
            retry_index: 41
        },
    }));
    assert!(node.step(append(42, 42)).contains(&Effect::Apply {
        after: 40,
        through: 42
    }));
    assert_eq!(
        node.application_entries(40, 42, &mut Vec::new()).unwrap(),
        [entry(41, 4), entry(42, 4)]
    );
}

#[test]
fn applying_hot_or_archived_entries_yields_between_batches() {
    for after in [0, 40] {
        let boundary = after + 1024;
        let end = boundary + 1;
        let suffix: Vec<_> = (after + 1..=end)
            .map(|index| Entry {
                index,
                term: 4,
                command: Bytes::new(),
            })
            .collect();
        let mut node = if after == 0 {
            Node::recover(
                1,
                [2, 3],
                RecoveredState {
                    hard_state: HardState {
                        current_term: 4,
                        voted_for: None,
                    },
                    log: suffix.clone(),
                },
            )
            .unwrap()
        } else {
            recover_retained(&suffix)
        };
        let effects = node.step(Event::Received {
            from: 2,
            message: Message::AppendEntries {
                term: 4,
                prev_log_index: end,
                prev_log_term: 4,
                leader_commit: end,
                entry: None,
            },
        });
        let mut scratch = Vec::new();
        assert!(effects.contains(&Effect::Apply {
            after,
            through: boundary
        }));
        assert_eq!(
            node.application_entries(after, boundary, &mut scratch)
                .unwrap(),
            &suffix[..1024]
        );
        assert_eq!(node.step(Event::ApplicationCompleted(boundary)), []);
        assert_eq!(
            node.step(Event::ResumeApplication),
            [Effect::Apply {
                after: boundary,
                through: end
            }]
        );
        assert_eq!(
            node.application_entries(boundary, end, &mut scratch)
                .unwrap(),
            &suffix[1024..]
        );
    }
}

#[test]
fn snapshot_install_keeps_only_a_matching_suffix() {
    for matching in [true, false] {
        let mut node = Node::recover(
            1,
            [2, 3],
            RecoveredState {
                hard_state: HardState {
                    current_term: 4,
                    voted_for: None,
                },
                log: vec![entry(1, 1), entry(2, 2), entry(3, 3)],
            },
        )
        .unwrap();
        let append = |previous, previous_term, commit| Event::Received {
            from: 2,
            message: Message::AppendEntries {
                term: 4,
                prev_log_index: previous,
                prev_log_term: previous_term,
                leader_commit: commit,
                entry: None,
            },
        };
        node.step(append(0, 0, 0));
        let position = LogPosition {
            index: 2,
            term: if matching { 2 } else { 4 },
        };
        assert!(node.plan_snapshot_install(3, 4, position).is_none());
        assert_eq!(
            node.step(Event::Received {
                from: 2,
                message: Message::SnapshotOffer { term: 4, position },
            }),
            [Effect::ReceiveSnapshot {
                leader: 2,
                term: 4,
                position
            }]
        );
        let plan = node.plan_snapshot_install(2, 4, position).unwrap();
        assert_eq!(plan.keep_suffix(), matching);
        node.activate_snapshot(plan);
        assert_eq!(node.retained_floor(), position);
        assert_eq!(node.commit_index(), 2);
        assert_eq!(node.applied_index(), 2);
        assert_eq!(node.durable_index(), if matching { 3 } else { 2 });
        assert!(node.plan_snapshot_install(2, 4, position).is_none());
        let effects = node.step(Event::Received {
            from: 2,
            message: Message::AppendProbe {
                term: 4,
                through: 2,
            },
        });
        assert!(!effects.iter().any(|effect| matches!(
            effect,
            Effect::Send {
                message: Message::AppendResponse { accepted: true, .. },
                ..
            }
        )));
        let effects = node.step(append(2, position.term, 3));
        assert!(effects.contains(&Effect::Send {
            recipient: 2,
            message: Message::AppendResponse {
                term: 4,
                accepted: true,
                match_index: 2,
                retry_index: 3
            },
        }));
        assert_eq!(node.commit_index(), 2);
        if matching {
            assert!(node.step(append(3, 3, 3)).contains(&Effect::Apply {
                after: 2,
                through: 3
            }));
            assert_eq!(
                node.application_entries(2, 3, &mut Vec::new()).unwrap(),
                [entry(3, 3)]
            );
        } else {
            assert_eq!(node.log(), []);
        }
    }
}

#[test]
fn local_compaction_leaves_the_exact_unapplied_suffix() {
    let entries = vec![entry(1, 1), entry(2, 2), entry(3, 3)];
    let mut node = Node::recover(
        1,
        [2, 3],
        RecoveredState {
            hard_state: HardState {
                current_term: 4,
                voted_for: None,
            },
            log: entries.clone(),
        },
    )
    .unwrap();
    let position = entries[1].position();
    assert!(node.plan_local_snapshot(position).is_none());
    node.step(Event::Received {
        from: 2,
        message: Message::AppendEntries {
            term: 4,
            prev_log_index: 2,
            prev_log_term: 2,
            leader_commit: 2,
            entry: None,
        },
    });
    node.step(Event::ApplicationCompleted(2));
    let plan = node.plan_local_snapshot(position).unwrap();
    assert!(plan.keep_suffix());
    node.activate_snapshot(plan);
    assert_eq!(node.retained_floor(), position);
    assert_eq!(node.applied_index(), 2);
    assert_eq!(node.durable_index(), 3);
    assert_eq!(node.log(), &entries[2..]);
}

#[test]
fn a_staged_offer_cannot_survive_a_term_change() {
    let mut node = recover_retained(&[]);
    let position = LogPosition { index: 42, term: 4 };
    node.step(Event::Received {
        from: 2,
        message: Message::AppendEntries {
            term: 4,
            prev_log_index: 40,
            prev_log_term: 4,
            leader_commit: 40,
            entry: None,
        },
    });
    assert_eq!(
        node.step(Event::Received {
            from: 2,
            message: Message::SnapshotOffer { term: 4, position },
        }),
        [Effect::ReceiveSnapshot {
            leader: 2,
            term: 4,
            position
        }]
    );
    let state = HardState {
        current_term: 5,
        voted_for: None,
    };
    assert_eq!(
        node.step(Event::Received {
            from: 3,
            message: Message::AppendEntries {
                term: 5,
                prev_log_index: 40,
                prev_log_term: 4,
                leader_commit: 40,
                entry: None,
            },
        }),
        [Effect::Persist(Write::HardState(state))]
    );
    node.step(Event::HardStatePersisted(state));
    assert!(node.plan_snapshot_install(2, 4, position).is_none());
    assert_eq!(node.applied_index(), 40);
}

#[test]
fn snapshot_only_election_and_below_floor_probe() {
    for multicast in [false, true] {
        let mut node = recover_retained(&[]);
        if multicast {
            node = node.with_multicast_stream();
        }
        assert_eq!(node.last_log_index(), 40);
        assert_eq!(node.log(), []);
        assert!(
            node.step(Event::Received {
                from: 2,
                message: Message::RequestVote {
                    term: 4,
                    last_log_index: 39,
                    last_log_term: 4
                },
            })
            .contains(&Effect::Send {
                recipient: 2,
                message: Message::VoteResponse {
                    term: 4,
                    granted: false
                },
            })
        );
        let effects = node.step(Event::Campaign);
        let Effect::Persist(Write::HardState(state)) = effects[0] else {
            panic!("campaign must persist its vote");
        };
        assert!(
            node.step(Event::HardStatePersisted(state))
                .contains(&Effect::Send {
                    recipient: 2,
                    message: Message::RequestVote {
                        term: 5,
                        last_log_index: 40,
                        last_log_term: 4
                    },
                })
        );
        node.step(Event::Received {
            from: 3,
            message: Message::VoteResponse {
                term: 5,
                granted: true,
            },
        });
        let respond = |from, accepted, match_index, retry_index| Event::Received {
            from,
            message: Message::AppendResponse {
                term: 5,
                accepted,
                match_index,
                retry_index,
            },
        };
        node.step(respond(3, true, 40, 41));
        node.step(respond(2, false, 0, 1));
        let effects = node.step(Event::HeartbeatTimeout);
        assert!(effects.contains(&Effect::SnapshotRequired {
            recipient: 2,
            term: 5,
            position: LogPosition { index: 40, term: 4 },
        }));
        assert!(effects.contains(&Effect::SendAppend {
            route: skiff_core::AppendRoute::Peer(2),
            message: Message::AppendEntries {
                term: 5,
                prev_log_index: 40,
                prev_log_term: 4,
                leader_commit: 40,
                entry: None,
            },
        }));
        let (revision, entry) = node.propose(Bytes::from_static(b"next")).unwrap();
        assert_eq!(entry.index, 41);
        node.step(Event::LogDurable {
            revision,
            through: 41,
        });
        assert_eq!(node.commit_index(), 40);
        node.step(respond(3, true, 41, 42));
        assert_eq!(node.commit_index(), 41);

        node.step(respond(2, true, 40, 41));
        assert!(
            !node
                .step(Event::HeartbeatTimeout)
                .iter()
                .any(|effect| { matches!(effect, Effect::SnapshotRequired { recipient: 2, .. }) })
        );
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
fn restored_application_replays_only_the_committed_suffix() {
    let log = [entry(1, 1), entry(2, 2), entry(3, 2)];
    let recover = |position| {
        let mut scan = RecoveryScan::new(HardState {
            current_term: 2,
            voted_for: None,
        })
        .with_checkpoint(position);
        let mut byte_end = 0;
        let entries = log
            .iter()
            .map(|entry| {
                byte_end += entry.replication_bytes();
                scan.record(entry.index, entry.term, entry.command.len(), byte_end);
                HistoryEntry {
                    entry: entry.clone(),
                    byte_end,
                }
            })
            .collect();
        Node::recover_from_scan(
            1,
            [2, 3],
            scan,
            3,
            log.last().cloned(),
            Box::new(Retained(0, entries)),
        )
    };
    for (index, term) in [(0, 0), (1, 2), (4, 2)] {
        assert_eq!(
            recover(LogPosition { index, term }).unwrap_err(),
            RecoveryError::InvalidHistoryPosition(index)
        );
    }

    let mut node = recover(log[0].position()).unwrap();
    assert_eq!(
        (
            node.applied_index(),
            node.commit_index(),
            node.durable_index()
        ),
        (1, 1, 3)
    );

    let heartbeat = |previous, term, commit| Event::Received {
        from: 2,
        message: Message::AppendEntries {
            term: 2,
            prev_log_index: previous,
            prev_log_term: term,
            leader_commit: commit,
            entry: None,
        },
    };
    assert!(
        !node
            .step(heartbeat(3, 2, 1))
            .iter()
            .any(|effect| matches!(effect, Effect::Apply { .. }))
    );
    let effects = node.step(heartbeat(3, 2, 3));
    assert!(effects.contains(&Effect::Apply {
        after: 1,
        through: 3
    }));
    assert_eq!(
        node.application_entries(1, 3, &mut Vec::new()).unwrap(),
        &log[1..]
    );
    node.step(Event::ApplicationCompleted(3));
    assert_eq!(node.applied_index(), 3);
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
