use skiff_core::{Election, ElectionEffect, ElectionEvent, ElectionMessage, HardState, Role};

fn election(id: u32) -> Election {
    Election::new(
        id,
        [1, 2, 3].into_iter().filter(|voter| *voter != id),
        HardState::default(),
        10,
        2,
    )
    .unwrap()
}

fn persist(election: &mut Election, state: HardState) -> Vec<ElectionEffect> {
    election.step(ElectionEvent::HardStatePersisted(state))
}

#[test]
fn campaign_persists_term_and_self_vote_before_requesting_votes() {
    let mut election = election(1);
    let state = HardState {
        current_term: 1,
        voted_for: Some(1),
    };

    assert_eq!(
        election.step(ElectionEvent::ElectionTimeout),
        vec![ElectionEffect::PersistHardState(state)]
    );
    assert_eq!(election.role(), Role::Follower);
    assert_eq!(election.hard_state(), HardState::default());
    assert!(
        election
            .step(ElectionEvent::Message(ElectionMessage::Heartbeat {
                leader_id: 2,
                term: 1,
            }))
            .is_empty()
    );

    let effects = persist(&mut election, state);
    assert_eq!(election.role(), Role::Candidate);
    assert_eq!(election.hard_state(), state);
    assert_eq!(
        effects
            .iter()
            .filter(|effect| matches!(effect, ElectionEffect::Send { .. }))
            .count(),
        2
    );
    assert!(effects.contains(&ElectionEffect::ResetElectionTimer));
}

#[test]
fn candidate_becomes_leader_after_a_majority_and_sends_heartbeats() {
    let mut election = election(1);
    let state = HardState {
        current_term: 1,
        voted_for: Some(1),
    };
    election.step(ElectionEvent::ElectionTimeout);
    persist(&mut election, state);

    let effects = election.step(ElectionEvent::Message(ElectionMessage::VoteResponse {
        voter_id: 2,
        term: 1,
        granted: true,
    }));
    assert_eq!(election.role(), Role::Leader);
    assert_eq!(election.leader_id(), Some(1));
    assert_eq!(
        effects
            .iter()
            .filter(|effect| matches!(
                effect,
                ElectionEffect::Send {
                    message: ElectionMessage::Heartbeat { .. },
                    ..
                }
            ))
            .count(),
        2
    );
    assert!(effects.contains(&ElectionEffect::ResetHeartbeatTimer));
}

#[test]
fn granted_vote_is_not_sent_before_hard_state_is_persisted() {
    let mut election = election(1);
    let request = ElectionMessage::RequestVote {
        candidate_id: 2,
        term: 4,
        last_log_index: 10,
        last_log_term: 2,
    };
    let state = HardState {
        current_term: 4,
        voted_for: Some(2),
    };

    assert_eq!(
        election.step(ElectionEvent::Message(request)),
        vec![ElectionEffect::PersistHardState(state)]
    );
    assert_eq!(election.hard_state(), HardState::default());
    assert_eq!(
        persist(&mut election, state),
        vec![
            ElectionEffect::Send {
                recipient: 2,
                message: ElectionMessage::VoteResponse {
                    voter_id: 1,
                    term: 4,
                    granted: true,
                },
            },
            ElectionEffect::ResetElectionTimer,
        ]
    );
}

#[test]
fn stale_candidate_log_is_rejected_after_persisting_the_higher_term() {
    let mut election = election(1);
    let state = HardState {
        current_term: 4,
        voted_for: None,
    };
    assert_eq!(
        election.step(ElectionEvent::Message(ElectionMessage::RequestVote {
            candidate_id: 2,
            term: 4,
            last_log_index: 100,
            last_log_term: 1,
        })),
        vec![ElectionEffect::PersistHardState(state)]
    );
    assert_eq!(
        persist(&mut election, state),
        vec![ElectionEffect::Send {
            recipient: 2,
            message: ElectionMessage::VoteResponse {
                voter_id: 1,
                term: 4,
                granted: false,
            },
        }]
    );
}

#[test]
fn node_cannot_vote_for_two_candidates_in_one_term() {
    let mut election = Election::new(
        1,
        [2, 3],
        HardState {
            current_term: 7,
            voted_for: Some(2),
        },
        0,
        0,
    )
    .unwrap();

    let effects = election.step(ElectionEvent::Message(ElectionMessage::RequestVote {
        candidate_id: 3,
        term: 7,
        last_log_index: 0,
        last_log_term: 0,
    }));
    assert_eq!(
        effects,
        vec![ElectionEffect::Send {
            recipient: 3,
            message: ElectionMessage::VoteResponse {
                voter_id: 1,
                term: 7,
                granted: false,
            },
        }]
    );
    assert_eq!(election.hard_state().voted_for, Some(2));
}

#[test]
fn higher_term_heartbeat_is_persisted_before_step_down() {
    let mut election = election(1);
    let campaign = HardState {
        current_term: 1,
        voted_for: Some(1),
    };
    election.step(ElectionEvent::ElectionTimeout);
    persist(&mut election, campaign);
    election.step(ElectionEvent::Message(ElectionMessage::VoteResponse {
        voter_id: 2,
        term: 1,
        granted: true,
    }));
    assert_eq!(election.role(), Role::Leader);

    let higher = HardState {
        current_term: 2,
        voted_for: None,
    };
    assert_eq!(
        election.step(ElectionEvent::Message(ElectionMessage::Heartbeat {
            leader_id: 3,
            term: 2,
        })),
        vec![ElectionEffect::PersistHardState(higher)]
    );
    assert_eq!(election.role(), Role::Leader);

    assert_eq!(
        persist(&mut election, higher),
        vec![ElectionEffect::ResetElectionTimer]
    );
    assert_eq!(election.role(), Role::Follower);
    assert_eq!(election.leader_id(), Some(3));
}

#[test]
fn same_term_heartbeat_forces_a_candidate_to_follow() {
    let mut election = election(1);
    let state = HardState {
        current_term: 1,
        voted_for: Some(1),
    };
    election.step(ElectionEvent::ElectionTimeout);
    persist(&mut election, state);

    assert_eq!(
        election.step(ElectionEvent::Message(ElectionMessage::Heartbeat {
            leader_id: 2,
            term: 1,
        })),
        vec![ElectionEffect::ResetElectionTimer]
    );
    assert_eq!(election.role(), Role::Follower);
    assert_eq!(election.leader_id(), Some(2));
}
