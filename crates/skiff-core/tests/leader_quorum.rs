use bytes::Bytes;
use skiff_core::{
    AppendRoute, Effect, Entry, Event, HardState, LogRevision, Message, Node, NodeId,
    ProposalError, RecoveredState, Role, Write,
};

const NO_EFFECTS: [Effect; 0] = [];

fn appends(effects: &[Effect]) -> impl Iterator<Item = (NodeId, u64, Option<u64>)> + '_ {
    effects
        .iter()
        .filter_map(|effect| {
            let Effect::SendAppend(append) = effect else {
                return None;
            };
            let (AppendRoute::Peer(recipient) | AppendRoute::GapRepair(Some(recipient))) =
                append.route
            else {
                return None;
            };
            Some((
                recipient,
                append.leader_commit,
                append.after,
                append.through,
            ))
        })
        .flat_map(|(peer, commit, after, through)| {
            (after + 1..=through)
                .map(move |index| (peer, commit, Some(index)))
                .chain((after == through).then_some((peer, commit, None)))
        })
}

fn live_indexes(effects: &[Effect]) -> impl Iterator<Item = u64> + '_ {
    append_indexes(effects, AppendRoute::MulticastLive)
}

fn repair_indexes(effects: &[Effect]) -> impl Iterator<Item = u64> + '_ {
    append_indexes(effects, AppendRoute::GapRepair(None))
}

fn append_indexes(effects: &[Effect], route: AppendRoute) -> impl Iterator<Item = u64> + '_ {
    effects
        .iter()
        .filter_map(move |effect| match effect {
            Effect::SendAppend(append) if append.route == route => {
                Some(append.after + 1..=append.through)
            }
            _ => None,
        })
        .flatten()
}

fn leader() -> Node {
    elect(Node::new(1, [2, 3]).unwrap())
}

fn elect(mut node: Node) -> Node {
    let state = HardState {
        current_term: node.hard_state().current_term + 1,
        voted_for: Some(1),
    };
    node.step(Event::Campaign);
    node.step(Event::HardStatePersisted(state));
    let peers = node
        .voters()
        .iter()
        .copied()
        .filter(|&id| id != 1)
        .collect::<Vec<_>>();
    for from in peers {
        node.step(Event::Received {
            from,
            message: Message::VoteResponse {
                term: state.current_term,
                granted: true,
            },
        });
        if node.role() == Role::Leader {
            break;
        }
    }
    assert_eq!(node.role(), Role::Leader);
    node
}

fn initial_durable(through: u64) -> Event {
    Event::LogDurable {
        revision: LogRevision::INITIAL,
        through,
    }
}

fn ack(from: NodeId, term: u64, match_index: u64) -> Event {
    Event::Received {
        from,
        message: Message::AppendResponse {
            term,
            accepted: true,
            match_index,
            retry_index: match_index + 1,
        },
    }
}

fn reject(from: NodeId, term: u64, retry_index: u64) -> Event {
    Event::Received {
        from,
        message: Message::AppendResponse {
            term,
            accepted: false,
            match_index: 0,
            retry_index,
        },
    }
}

fn gap(from: NodeId, term: u64, first: u64, through: u64) -> Event {
    Event::Received {
        from,
        message: Message::AppendGap {
            term,
            first,
            through,
        },
    }
}

fn receipt(from: NodeId, term: u64, through: u64) -> Event {
    Event::Received {
        from,
        message: Message::AppendReceipt { term, through },
    }
}

fn propose_durable(node: &mut Node) {
    let (revision, entry) = node.propose(Bytes::from_static(b"command")).unwrap();
    assert_eq!(revision, LogRevision::INITIAL);
    assert_eq!(entry.index, 1);
    let effects = node.step(initial_durable(1));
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

    let effects = node.step(ack(2, 1, 1));
    assert_eq!(node.peer_match_index(2), Some(1));
    assert_eq!(node.commit_index(), 1);
    assert_eq!(node.applied_index(), 0);
    assert!(effects.contains(&Effect::Apply {
        after: 0,
        through: 1
    }));
    assert!(appends(&effects).any(|(_, commit, entry)| commit == 1 && entry.is_none()));
}

#[test]
fn duplicate_acks_and_receipts_cannot_replace_a_distinct_durable_voter() {
    let mut node = elect(Node::new(1, [2, 3, 4, 5]).unwrap().with_multicast_stream());
    let (revision, entry) = node
        .propose(Bytes::from_static(b"one durable prefix"))
        .unwrap();
    let entry = entry.position();
    node.step(Event::LogDurable {
        revision,
        through: entry.index,
    });
    for _ in 0..3 {
        let effects = node.step(ack(2, entry.term, entry.index));
        assert!(
            !effects
                .iter()
                .any(|effect| matches!(effect, Effect::Apply { .. }))
        );
        assert_eq!(node.commit_index(), 0);
    }
    node.step(receipt(3, entry.term, entry.index));
    assert_eq!(node.commit_index(), 0);

    let effects = node.step(ack(3, entry.term, entry.index));
    assert_eq!(node.commit_index(), entry.index);
    assert!(effects.contains(&Effect::Apply {
        after: 0,
        through: entry.index
    }));
}

#[test]
fn byte_window_blocks_large_entries_until_durable_progress() {
    for multicast in [false, true] {
        let node = Node::new(1, [2, 3])
            .unwrap()
            .with_replication_window_bytes(84.try_into().unwrap());
        let mut node = elect(if multicast {
            node.with_multicast_stream()
        } else {
            node
        });
        let sent = |effects: &[Effect]| {
            if multicast {
                live_indexes(effects).collect::<Vec<_>>()
            } else {
                appends(effects)
                    .filter(|(recipient, _, _)| *recipient == 2)
                    .filter_map(|(_, _, entry)| entry)
                    .collect()
            }
        };
        for len in [32, 32, 100, 0] {
            node.propose(vec![0; len].into()).unwrap();
        }
        assert_eq!(sent(&node.step(initial_durable(4))), [1, 2]);
        assert_eq!(node.step(receipt(2, 1, 2)), NO_EFFECTS);
        assert_eq!(node.commit_index(), 0);
        for (matched, next) in [(2, 3), (3, 4)] {
            let effects = node.step(ack(2, 1, matched));
            assert_eq!(sent(&effects), [next]);
        }
    }
}

#[test]
fn uncommitted_bytes_allow_a_new_term_entry_past_an_inherited_suffix() {
    let mut node = elect(
        Node::recover(
            1,
            [2, 3],
            RecoveredState {
                hard_state: HardState {
                    current_term: 1,
                    voted_for: None,
                },
                log: vec![Entry {
                    index: 1,
                    term: 1,
                    command: vec![0; 100].into(),
                }],
            },
        )
        .unwrap()
        .with_multicast_stream()
        .with_uncommitted_bytes(42.try_into().unwrap()),
    );
    node.propose(vec![0; 32].into()).unwrap();
    let Err(ProposalError::Retry(_)) = node.propose(Bytes::new()) else {
        panic!("admission exceeded the byte budget");
    };
    node.step(Event::LogSubmitted {
        revision: LogRevision::INITIAL,
        through: 2,
    });
    node.step(ack(2, 2, 2));
    assert_eq!(node.commit_index(), 0);
    let Err(ProposalError::Retry(_)) = node.propose(Bytes::new()) else {
        panic!("remote durability must not release local admission credit");
    };
    node.step(initial_durable(2));
    assert_eq!(node.commit_index(), 2);
    node.propose(Bytes::new()).unwrap();
}

#[test]
fn a_remote_majority_can_ack_before_the_leader_syncs_without_exposing_commit() {
    let mut node = leader();
    for command in [b"first".as_slice(), b"second".as_slice()] {
        node.propose(Bytes::copy_from_slice(command)).unwrap();
    }
    // A response for data we have not sent cannot advance peer progress.
    assert_eq!(node.step(ack(2, 1, 2)), NO_EFFECTS);
    assert_eq!(node.peer_match_index(2), Some(0));
    assert_eq!(node.commit_index(), 0);

    let sent = node.step(Event::LogSubmitted {
        revision: LogRevision::INITIAL,
        through: 2,
    });
    assert!(
        appends(&sent)
            .map(|(peer, commit, entry)| (peer, commit, entry.unwrap()))
            .eq([(2, 0, 1), (2, 0, 2), (3, 0, 1), (3, 0, 2)])
    );
    assert_eq!(node.durable_index(), 0);

    for from in [2, 3] {
        let effects = node.step(ack(from, 1, 2));
        assert_eq!(effects, [] as [Effect; 0]);
        assert_eq!(node.peer_match_index(from), Some(2));
        assert_eq!(node.commit_index(), 0);
        assert_eq!(node.apply_requested_index(), 0);
    }

    for through in [1, 2] {
        let effects = node.step(initial_durable(through));
        assert_eq!(node.commit_index(), through);
        assert!(effects.contains(&Effect::Apply {
            after: through - 1,
            through
        }));
        assert!(
            appends(&effects)
                .map(|(_, commit, entry)| (commit, entry))
                .eq([(through, None); 2])
        );
    }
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
        [Effect::Persist(Write::HardState(state))]
    );
    let command = Bytes::from_static(b"retry after barrier");
    assert_eq!(
        node.propose(command.clone()),
        Err(ProposalError::Retry(command.clone()))
    );
    assert_eq!(node.log(), []);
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
    let mut node = elect(
        Node::recover(
            1,
            [2, 3],
            RecoveredState {
                hard_state: HardState {
                    current_term: 1,
                    voted_for: None,
                },
                log: (1..=3)
                    .map(|index| Entry {
                        index,
                        term: 1,
                        command: Bytes::new(),
                    })
                    .collect(),
            },
        )
        .unwrap(),
    );
    let effects = node.step(reject(2, 2, 2));
    let [
        Effect::SendAppend(skiff_core::AppendRange {
            route: skiff_core::AppendRoute::Peer(2),
            after: 1,
            through: 2,
            ..
        }),
    ] = effects.as_slice()
    else {
        panic!("expected one probe starting at the follower's hint");
    };
    assert_eq!(node.peer_match_index(2), Some(0));
    assert_eq!(node.commit_index(), 0);
}

#[test]
fn stale_and_unknown_responses_cannot_advance_progress() {
    let mut node = leader();
    propose_durable(&mut node);
    for (from, term) in [(2, 0), (4, 1)] {
        assert_eq!(node.step(ack(from, term, 1)), NO_EFFECTS);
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
fn multicast_tip_follows_whichever_follower_supplies_the_durable_quorum() {
    let window = 2u32.try_into().unwrap();
    let mut node = elect(
        Node::new(1, [2, 3])
            .unwrap()
            .with_multicast_stream()
            .with_replication_window(window),
    );
    let reply = |from, through| ack(from, 1, through);
    for _ in 0..8 {
        node.propose(Bytes::from_static(b"command")).unwrap();
    }
    let first = node.step(initial_durable(8));
    assert!(live_indexes(&first).eq([1, 2]));
    assert_eq!(node.commit_index(), 0);
    assert!(
        node.step(reply(2, 3)).is_empty(),
        "unsent entries cannot count"
    );

    // The fast follower supplies one full window per round; the other
    // follower has yet to finish even one write.
    assert!(live_indexes(&node.step(reply(2, 2))).eq([3, 4]));
    assert!(live_indexes(&node.step(reply(2, 4))).eq([5, 6]));
    assert_eq!(node.commit_index(), 4);
    assert_eq!(node.peer_match_index(3), Some(0));

    // The fast follower goes silent. A receipt and a durable ACK below
    // commit cannot free any space, and repair cannot send beyond the tip.
    assert_eq!(node.step(receipt(3, 1, 6)), NO_EFFECTS);
    assert_eq!(node.step(reply(3, 4)), [] as [Effect; 0]);
    let retry = node.step(Event::HeartbeatTimeout);
    assert!(live_indexes(&retry).next().is_none());
    assert!(appends(&retry).all(|(_, _, entry)| entry.is_none_or(|index| index <= 6)));
    assert_eq!(node.commit_index(), 4);

    // Now the slower follower finishes one entry at a time. The leader
    // publishes one new entry per advancing durable ACK.
    assert!(live_indexes(&node.step(reply(3, 5))).eq([7]));
    assert!(live_indexes(&node.step(reply(3, 6))).eq([8]));
    assert_eq!(node.commit_index(), 6);
    assert_eq!(node.peer_match_index(2), Some(4));
}

#[test]
fn unicast_gap_repair_is_bounded_and_does_not_advance_commit() {
    let mut node = elect(
        Node::new(1, [2, 3])
            .unwrap()
            .with_replication_window(32u32.try_into().unwrap()),
    );
    for _ in 0..32 {
        node.propose(Bytes::from_static(&[0; 118])).unwrap();
    }
    node.step(initial_durable(32));
    assert_eq!(node.step(gap(2, 2, 1, 32)), NO_EFFECTS);
    assert_eq!(node.step(gap(2, 1, 0, 32)), NO_EFFECTS);
    assert_eq!(node.step(gap(2, 1, 2, 33)), NO_EFFECTS);
    let repair = node.step(gap(2, 1, 2, 32));
    assert!(
        appends(&repair)
            .map(|(peer, _, entry)| (peer, entry.unwrap()))
            .eq((2..=17).map(|index| (2, index)))
    );
    assert_eq!(node.step(gap(2, 1, 18, 32)), NO_EFFECTS);
    assert_eq!(node.peer_match_index(2), Some(0));
    assert_eq!(node.commit_index(), 0);

    // Losing the repair still leaves the regular heartbeat fallback.
    let fallback = node.step(Event::HeartbeatTimeout);
    assert!(
        appends(&fallback)
            .filter_map(|(peer, _, entry)| (peer == 2).then_some(entry?))
            .eq(1..=32)
    );
    let retry = node.step(gap(2, 1, 18, 32));
    assert!(
        appends(&retry)
            .map(|(peer, _, entry)| (peer, entry.unwrap()))
            .eq((18..=32).map(|index| (2, index)))
    );
}

#[test]
fn unicast_gap_repair_is_byte_bounded_even_for_empty_entries() {
    let entries = 300u32;
    let through = u64::from(entries);
    let mut node = elect(
        Node::new(1, [2, 3])
            .unwrap()
            .with_replication_window(entries.try_into().unwrap()),
    );
    for _ in 0..entries {
        node.propose(Bytes::new()).unwrap();
    }
    let live = node.step(initial_durable(through));
    assert_eq!(appends(&live).count(), 2 * entries as usize);
    let repairs = node.step(gap(2, 1, 1, through));
    // Even an empty entry costs ten bytes: 204 fit, but 205 exceed 2 KiB.
    assert!(
        appends(&repairs)
            .map(|(peer, _, entry)| (peer, entry.unwrap()))
            .eq((1..=204).map(|index| (2, index)))
    );
    assert_eq!(node.peer_match_index(2), Some(0));
    assert_eq!(node.commit_index(), 0);
}

#[test]
fn gap_repair_keeps_the_missing_suffix_after_a_durable_ack() {
    for multicast in [false, true] {
        let node = Node::new(1, [2, 3]).unwrap();
        let mut node = elect(if multicast {
            node.with_multicast_stream()
        } else {
            node
        });
        for _ in 0..8 {
            node.propose(Bytes::new()).unwrap();
        }
        node.step(initial_durable(8));
        node.step(ack(2, 1, 3));
        assert_eq!(node.step(gap(2, 1, 1, 3)), NO_EFFECTS);
        let effects = node.step(gap(2, 1, 2, 6));
        let repairs = if multicast {
            assert_eq!(effects, [] as [Effect; 0]);
            node.step(Event::FlushRepairs)
        } else {
            effects
        };
        assert!(
            appends(&repairs)
                .filter_map(|(peer, _, entry)| entry.map(|index| (peer, index)))
                .eq((4..=6).map(|index| (2, index)))
        );
        assert_eq!(node.peer_match_index(2), Some(3));
        assert_eq!(node.commit_index(), 3);
    }
}

#[test]
fn nine_voters_send_one_copy_of_each_live_and_repair_entry_in_multicast_mode() {
    for multicast in [false, true] {
        let node = Node::new(1, 2..=9).unwrap();
        let mut node = elect(if multicast {
            node.with_multicast_stream()
        } else {
            node
        });
        for _ in 0..4 {
            node.propose(Bytes::new()).unwrap();
        }
        let live = node.step(initial_durable(4));
        if multicast {
            node.live_send_resolved(1, 4);
        }
        let mut repairs = Vec::new();
        for from in 2..=9 {
            repairs.extend(node.step(gap(from, 1, 2, 3)));
        }
        repairs.extend(node.step(Event::FlushRepairs));
        let fallback = node.step(Event::HeartbeatTimeout);
        if multicast {
            assert!(live_indexes(&live).eq(1..=4));
            assert!(repair_indexes(&repairs).eq(2..=3));
            assert!(appends(&fallback).all(|(_, _, entry)| entry.is_none()));
            assert_eq!(
                fallback
                    .iter()
                    .filter(|effect| {
                        let Effect::Send {
                            message: Message::AppendProbe { term, through },
                            ..
                        } = effect
                        else {
                            return false;
                        };
                        *term == 1 && *through == 4
                    })
                    .count(),
                8
            );
            for effects in [&live, &repairs, &fallback] {
                assert!(appends(effects).all(|(_, _, entry)| entry.is_none()));
            }
        } else {
            assert_eq!(
                appends(&live)
                    .filter(|(_, _, entry)| entry.is_some())
                    .count(),
                32
            );
            assert_eq!(
                appends(&repairs)
                    .filter(|(_, _, entry)| entry.is_some())
                    .count(),
                16
            );
            assert_eq!(
                appends(&fallback)
                    .filter(|(_, _, entry)| entry.is_some())
                    .count(),
                32
            );
        }
        assert_eq!(node.commit_index(), 0);
    }
}

#[test]
fn selective_repair_multicasts_only_the_overlap_and_blocks_a_duplicate_request() {
    let mut node = elect(Node::new(1, 2..=5).unwrap().with_multicast_stream());
    for _ in 0..8 {
        node.propose(Bytes::new()).unwrap();
    }
    node.step(initial_durable(8));
    node.step(gap(2, 1, 2, 4));
    node.step(gap(3, 1, 4, 6));
    let repair = node.step(Event::FlushRepairs);
    assert!(repair_indexes(&repair).eq([4]));
    assert!(
        appends(&repair)
            .filter_map(|(peer, _, entry)| entry.map(|index| (peer, index)))
            .eq([(2, 2), (2, 3), (3, 5), (3, 6)])
    );
    node.step(gap(2, 1, 2, 4));
    assert_eq!(node.step(Event::FlushRepairs), [] as [Effect; 0]);
    node.step(gap(2, 1, 5, 6));
    assert_eq!(appends(&node.step(Event::FlushRepairs)).count(), 2);
    assert_eq!(node.commit_index(), 0);
}

#[test]
fn selective_repair_limits_both_entry_count_and_bytes() {
    let through = 4_100u32;
    // Empty entries hit the 4,096-entry cap; 128-byte charges hit 192 KiB first.
    for (command, expected) in [
        (Bytes::new(), 4_096),
        (Bytes::from_static(&[0; 118]), 1_536),
    ] {
        let mut node = elect(
            Node::new(1, [2, 3])
                .unwrap()
                .with_multicast_stream()
                .with_replication_window(through.try_into().unwrap()),
        );
        for _ in 0..through {
            node.propose(command.clone()).unwrap();
        }
        let live = node.step(initial_durable(through.into()));
        assert!(live_indexes(&live).eq(1..=u64::from(through)));
        node.step(gap(2, 1, 1, through.into()));
        let repair = node.step(Event::FlushRepairs);
        assert!(
            appends(&repair)
                .map(|(peer, _, entry)| (peer, entry.unwrap()))
                .eq((1..=expected).map(|index| (2, index)))
        );
        assert_eq!(node.peer_match_index(2), Some(0));
        assert_eq!(node.commit_index(), 0);
    }
}

#[test]
fn multicast_recovery_holds_live_and_resumes_after_progress_or_silence() {
    for recovered in [false, true] {
        let mut node = elect(Node::new(1, [2, 3]).unwrap().with_multicast_stream());
        for _ in 0..40 {
            node.propose(Bytes::new()).unwrap();
        }
        let local = node.step(initial_durable(40));
        assert!(live_indexes(&local).eq(1..=8));
        for index in [8, 16, 24] {
            assert!(live_indexes(&node.step(ack(2, 1, index))).eq(index + 1..=index + 8));
        }
        node.step(gap(3, 1, 1, 32));
        assert_eq!(live_indexes(&node.step(ack(2, 1, 32))).count(), 0);
        assert_eq!(node.commit_index(), 32);
        assert_eq!(node.peer_match_index(3), Some(0));

        if recovered {
            node.step(ack(3, 1, 24));
            assert_eq!(
                live_indexes(&node.step(Event::HeartbeatTimeout)).count(),
                0,
                "the follower is closer but has not reached the live handoff fence"
            );
            node.step(ack(3, 1, 32));
        } else {
            for _ in 0..3 {
                assert_eq!(live_indexes(&node.step(Event::HeartbeatTimeout)).count(), 0);
                node.step(gap(3, 1, 1, 32));
            }
        }
        assert!(live_indexes(&node.step(Event::HeartbeatTimeout)).eq(33..=40));
        assert_eq!(node.commit_index(), 32);
    }
}

#[test]
fn recovery_probe_advertises_only_resolved_live_sends() {
    let mut node = elect(Node::new(1, [2, 3]).unwrap().with_multicast_stream());
    for _ in 0..8 {
        node.propose(Bytes::new()).unwrap();
    }
    node.step(initial_durable(8));
    let watermarks = |node: &mut Node| {
        let effects = node.step(Event::HeartbeatTimeout);
        for recipient in [2, 3] {
            assert!(
                effects.contains(&Effect::SendAppend(skiff_core::AppendRange {
                    route: AppendRoute::Peer(recipient),
                    term: 1,
                    after: 0,
                    through: 0,
                    previous_term: Some(0),
                    leader_commit: 0,
                    revision: LogRevision::INITIAL
                }))
            );
        }
        effects
            .into_iter()
            .filter_map(|effect| {
                let Effect::Send {
                    message: Message::AppendProbe { through, .. },
                    ..
                } = effect
                else {
                    return None;
                };
                Some(through)
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(watermarks(&mut node), [] as [u64; 0]);
    node.live_send_resolved(1, 4);
    node.live_send_resolved(2, 8);
    assert_eq!(watermarks(&mut node), [4, 4]);
    node.live_send_resolved(1, 8);
    assert_eq!(watermarks(&mut node), [8, 8]);
    assert_eq!(node.commit_index(), 0);
}

#[test]
fn selective_retry_waits_for_the_socket_batch_and_has_a_queue_deadline() {
    let mut node = elect(Node::new(1, [2, 3]).unwrap().with_multicast_stream());
    for _ in 0..8 {
        node.propose(Bytes::new()).unwrap();
    }
    node.step(initial_durable(8));
    let request = |node: &mut Node| {
        node.step(gap(2, 1, 1, 8));
        appends(&node.step(Event::FlushRepairs)).count()
    };
    assert_eq!(request(&mut node), 8);
    node.repair_handed_off(1, Some(2), 1, 4);
    node.repair_handed_off(1, Some(3), 5, 8);
    node.repair_handed_off(2, Some(2), 5, 8);
    for _ in 0..2 {
        node.step(Event::HeartbeatTimeout);
        assert_eq!(request(&mut node), 0);
    }
    node.repair_handed_off(1, None, 5, 8);
    node.step(Event::HeartbeatTimeout);
    assert_eq!(request(&mut node), 0);
    node.step(Event::HeartbeatTimeout);
    assert_eq!(request(&mut node), 8);

    for _ in 0..7 {
        node.step(Event::HeartbeatTimeout);
        assert_eq!(request(&mut node), 0);
    }
    node.step(Event::HeartbeatTimeout);
    assert_eq!(request(&mut node), 8, "even an unqueued repair is retried");
}

#[test]
fn multicast_gap_repair_shares_only_overlaps_without_filling_unrequested_ranges() {
    let mut node = elect(
        Node::new(1, 2..=5)
            .unwrap()
            .with_multicast_stream()
            .with_replication_window(10u32.try_into().unwrap()),
    );
    for _ in 0..10 {
        node.propose(Bytes::new()).unwrap();
    }
    let live = node.step(initial_durable(10));
    assert!(live_indexes(&live).eq(1..=10));

    for (from, first, through) in [(2, 1, 4), (3, 2, 3), (4, 4, 5), (5, 8, 9)] {
        assert_eq!(node.step(gap(from, 1, first, through)), NO_EFFECTS);
    }
    let repairs = node.step(Event::FlushRepairs);
    assert!(repair_indexes(&repairs).eq(2..=4));
    assert!(
        appends(&repairs)
            .filter_map(|(peer, _, entry)| entry.map(|index| (peer, index)))
            .eq([(2, 1), (4, 5), (5, 8), (5, 9)])
    );
}

#[test]
fn inherited_suffix_does_not_block_a_new_terms_live_window() {
    let mut node = elect(
        Node::recover(
            1,
            [2, 3],
            RecoveredState {
                hard_state: HardState {
                    current_term: 1,
                    voted_for: None,
                },
                log: (1..=4)
                    .map(|index| Entry {
                        index,
                        term: 1,
                        command: Bytes::new(),
                    })
                    .collect(),
            },
        )
        .unwrap()
        .with_multicast_stream()
        .with_replication_window(2u32.try_into().unwrap()),
    );
    for _ in 0..3 {
        node.propose(Bytes::new()).unwrap();
    }
    let first = node.step(initial_durable(7));
    assert!(live_indexes(&first).eq([5, 6]));
    assert_eq!(node.commit_index(), 0);
}

#[test]
fn selective_repair_keeps_raft_prefix_search_after_election() {
    let mut node = elect(
        Node::recover(
            1,
            [2, 3],
            RecoveredState {
                hard_state: HardState {
                    current_term: 1,
                    voted_for: None,
                },
                log: (1..=4)
                    .map(|index| Entry {
                        index,
                        term: 1,
                        command: Bytes::new(),
                    })
                    .collect(),
            },
        )
        .unwrap()
        .with_multicast_stream(),
    );
    let term = node.hard_state().current_term;
    let retry = node.step(reject(2, term, 2));
    assert!(
        appends(&retry)
            .filter_map(|(peer, _, entry)| { entry.map(|index| (peer, index)) })
            .eq([(2, 2)])
    );
    node.step(ack(2, term, 2));
    let heartbeat = node.step(Event::HeartbeatTimeout);
    assert!(heartbeat.contains(&Effect::Send {
        recipient: 2,
        message: Message::AppendProbe { term, through: 4 },
    }));
    node.step(gap(2, term, 3, 4));
    assert!(
        appends(&node.step(Event::FlushRepairs))
            .filter_map(|(peer, _, entry)| entry.map(|index| (peer, index)))
            .eq([(2, 3), (2, 4)])
    );
    node.step(ack(2, term, 4));
    assert_eq!(node.peer_match_index(2), Some(4));
    assert_eq!(
        node.commit_index(),
        0,
        "the inherited term cannot commit by itself"
    );
}

#[test]
fn a_fully_received_window_is_probed_for_a_durable_ack() {
    let mut node = leader();
    propose_durable(&mut node);
    node.step(receipt(2, 1, 1));

    let probe = Message::AppendEntries {
        term: 1,
        prev_log_index: 1,
        prev_log_term: 1,
        leader_commit: 0,
        entry: None,
    };
    assert!(
        node.step(Event::HeartbeatTimeout)
            .contains(&Effect::SendAppend(skiff_core::AppendRange {
                route: AppendRoute::Peer(2),
                term: 1,
                after: 1,
                through: 1,
                previous_term: Some(1),
                leader_commit: 0,
                revision: LogRevision::INITIAL
            }))
    );
    assert_eq!(node.peer_match_index(2), Some(0));
    assert_eq!(node.commit_index(), 0);

    let mut follower = Node::recover(
        2,
        [1, 3],
        RecoveredState {
            hard_state: HardState {
                current_term: 1,
                voted_for: Some(1),
            },
            log: node.log().to_vec(),
        },
    )
    .unwrap();
    let ack = Message::AppendResponse {
        term: 1,
        accepted: true,
        match_index: 1,
        retry_index: 2,
    };
    assert!(
        follower
            .step(Event::Received {
                from: 1,
                message: probe
            })
            .contains(&Effect::Send {
                recipient: 1,
                message: ack.clone()
            })
    );

    // Delay the ACK past the next retry: the absence of a new receipt
    // should make the leader send the entry again.
    let fallback = node.step(Event::HeartbeatTimeout);
    assert!(
        appends(&fallback)
            .filter(|(peer, _, _)| *peer == 2)
            .map(|(_, _, entry)| entry.unwrap())
            .eq([1])
    );
    node.step(Event::Received {
        from: 2,
        message: ack,
    });
    assert_eq!(node.commit_index(), 1);
}

#[test]
fn a_receipt_only_skips_a_prefix_for_one_retry() {
    let mut node = leader();
    for _ in 0..3 {
        node.propose(Bytes::from_static(b"command")).unwrap();
    }
    node.step(initial_durable(3));

    for (term, through) in [(1, 2), (1, 4), (2, 3)] {
        assert_eq!(node.step(receipt(2, term, through)), NO_EFFECTS);
    }
    assert_eq!(node.role(), Role::Leader);
    assert_eq!(node.peer_match_index(2), Some(0));
    assert_eq!(node.commit_index(), 0);

    let retry = node.step(Event::HeartbeatTimeout);
    assert!(
        appends(&retry)
            .filter(|(peer, _, _)| *peer == 2)
            .map(|(_, _, entry)| entry.unwrap())
            .eq([3])
    );

    node.step(receipt(2, 1, 2));
    let retry = node.step(Event::HeartbeatTimeout);
    assert!(
        appends(&retry)
            .filter(|(peer, _, _)| *peer == 2)
            .map(|(_, _, entry)| entry.unwrap())
            .eq(1..=3)
    );
    assert_eq!(node.peer_match_index(2), Some(0));
    assert_eq!(node.commit_index(), 0);
}

#[test]
fn cumulative_ack_refills_only_the_acknowledging_peers_window() {
    let mut node = leader();
    for _ in 0..20 {
        node.propose(Bytes::from_static(b"command")).unwrap();
    }
    let initial = node.step(initial_durable(20));
    assert_eq!(
        initial
            .iter()
            .filter(|effect| matches!(effect, Effect::SendAppend(_)))
            .count(),
        2,
        "one range per peer, not one effect per entry",
    );
    assert!(
        appends(&initial)
            .map(|(peer, _, entry)| (entry.unwrap(), peer))
            .eq([2, 3]
                .into_iter()
                .flat_map(|peer| (1..=8).map(move |index| (index, peer))))
    );
    assert_eq!(node.commit_index(), 0);

    assert_eq!(node.step(ack(2, 1, 9)), NO_EFFECTS);
    assert_eq!(node.step(reject(2, 1, 1)), NO_EFFECTS);
    assert_eq!(node.peer_match_index(2), Some(0));

    let effects = node.step(ack(2, 1, 3));
    assert!(
        appends(&effects)
            .filter_map(|(peer, _, entry)| entry.map(|index| (peer, index)))
            .eq([(2, 9), (2, 10), (2, 11)])
    );
    assert_eq!(node.commit_index(), 3);
    assert_eq!(node.step(ack(2, 1, 2)), NO_EFFECTS);
    assert_eq!(node.step(reject(2, 1, 1)), NO_EFFECTS);

    let retry = node.step(Event::HeartbeatTimeout);
    assert!(
        appends(&retry)
            .filter(|(peer, _, _)| *peer == 2)
            .map(|(_, _, entry)| entry.unwrap())
            .eq(4..=11)
    );
    assert_eq!(node.peer_match_index(2), Some(3));
    assert_eq!(node.peer_match_index(3), Some(0));
}
