use std::collections::VecDeque;
use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::thread;
use std::time::{Duration, Instant};

use skiff_core::{Election, ElectionEffect, ElectionEvent, ElectionMessage, Role};
use skiff_storage::HardStateStore;
use skiff_transport::protocol::{MAX_DATAGRAM_BYTES, Packet};

use crate::cli::{ElectionArgs, PeerArg};
use crate::platform::set_cpu_affinity;

struct ElectionTimer {
    state: u64,
    min_ms: u64,
    span_ms: u64,
}

impl ElectionTimer {
    fn new(node_id: u32, generation: u64, min_ms: u64, max_ms: u64) -> Self {
        Self {
            state: (u64::from(node_id) << 32) ^ generation ^ 0x9e37_79b9_7f4a_7c15,
            min_ms,
            span_ms: max_ms - min_ms + 1,
        }
    }

    fn deadline(&mut self) -> Instant {
        self.state ^= self.state << 13;
        self.state ^= self.state >> 7;
        self.state ^= self.state << 17;
        Instant::now() + Duration::from_millis(self.min_ms + self.state % self.span_ms)
    }
}

#[allow(clippy::too_many_lines)]
pub(crate) fn run(args: &ElectionArgs) -> Result<(), Box<dyn std::error::Error>> {
    if args.node_id == 0 {
        return Err("node ID must be nonzero".into());
    }
    if !args.duration.is_finite() || !(0.1..=3600.0).contains(&args.duration) {
        return Err("duration must be between 0.1 and 3600 seconds".into());
    }
    if args.election_min_ms < 50
        || args.election_max_ms > 60_000
        || args.election_min_ms >= args.election_max_ms
        || args.heartbeat_ms == 0
        || args.heartbeat_ms >= args.election_min_ms
    {
        return Err("election and heartbeat timeouts are invalid".into());
    }
    if !valid_election_cluster(args.peers.len()) {
        return Err("election mode requires an odd cluster of 3 to 9 voters".into());
    }
    for (position, peer) in args.peers.iter().enumerate() {
        if peer.id == 0
            || peer.id == args.node_id
            || peer.address == args.bind
            || args.peers[..position]
                .iter()
                .any(|previous| previous.id == peer.id || previous.address == peer.address)
        {
            return Err("peer IDs and addresses must be nonzero and unique".into());
        }
    }
    if let Some(cpu) = args.cpu {
        set_cpu_affinity(cpu)?;
    }

    let socket = UdpSocket::bind(args.bind)?;
    socket.set_nonblocking(true)?;
    let mut store = HardStateStore::open(&args.data_dir)?;
    let mut election = Election::new(
        args.node_id,
        args.peers.iter().map(|peer| peer.id),
        store.state(),
        0,
        0,
    )
    .ok_or("election configuration or recovered hard state is invalid")?;
    let mut timer = ElectionTimer::new(
        args.node_id,
        store.generation(),
        args.election_min_ms,
        args.election_max_ms,
    );
    let mut election_deadline = timer.deadline();
    let mut heartbeat_deadline = Instant::now() + Duration::from_millis(args.heartbeat_ms);
    let started = Instant::now();
    let end = started + Duration::from_secs_f64(args.duration);
    let mut buffer = [0_u8; MAX_DATAGRAM_BYTES];
    let mut malformed = 0_u64;
    let mut transitions = 0_u64;

    while Instant::now() < end {
        for _ in 0..256 {
            match socket.recv_from(&mut buffer) {
                Ok((received, source)) => {
                    let Some(message) =
                        decode_election_message(&buffer[..received], source, &args.peers)
                    else {
                        malformed += 1;
                        continue;
                    };
                    process_election_event(
                        ElectionEvent::Message(message),
                        &mut election,
                        &mut store,
                        &socket,
                        &args.peers,
                        &mut timer,
                        &mut election_deadline,
                        &mut heartbeat_deadline,
                        args.heartbeat_ms,
                        &mut transitions,
                        args.node_id,
                    )?;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => return Err(error.into()),
            }
        }

        let now = Instant::now();
        let event = if election.role() == Role::Leader && now >= heartbeat_deadline {
            Some(ElectionEvent::HeartbeatTimeout)
        } else if election.role() != Role::Leader && now >= election_deadline {
            Some(ElectionEvent::ElectionTimeout)
        } else {
            None
        };
        if let Some(event) = event {
            process_election_event(
                event,
                &mut election,
                &mut store,
                &socket,
                &args.peers,
                &mut timer,
                &mut election_deadline,
                &mut heartbeat_deadline,
                args.heartbeat_ms,
                &mut transitions,
                args.node_id,
            )?;
        }
        thread::sleep(Duration::from_millis(1));
    }

    let stable = election.role() == Role::Leader || election.leader_id().is_some();
    println!(
        "election_node node_id={} role={:?} term={} voted_for={} leader_id={} generation={} transitions={transitions} malformed={malformed} elapsed_s={:.6} stable={stable}",
        args.node_id,
        election.role(),
        election.hard_state().current_term,
        election.hard_state().voted_for.unwrap_or(0),
        election.leader_id().unwrap_or(0),
        store.generation(),
        started.elapsed().as_secs_f64(),
    );
    if !stable {
        return Err("node finished without a leader or stable leadership observation".into());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn process_election_event(
    event: ElectionEvent,
    election: &mut Election,
    store: &mut HardStateStore,
    socket: &UdpSocket,
    peers: &[PeerArg],
    timer: &mut ElectionTimer,
    election_deadline: &mut Instant,
    heartbeat_deadline: &mut Instant,
    heartbeat_ms: u64,
    transitions: &mut u64,
    node_id: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    let previous = (
        election.role(),
        election.hard_state().current_term,
        election.leader_id(),
    );
    let mut effects = VecDeque::from(election.step(event));
    while let Some(effect) = effects.pop_front() {
        match effect {
            ElectionEffect::PersistHardState(state) => {
                store.persist(state)?;
                effects.extend(election.step(ElectionEvent::HardStatePersisted(state)));
            }
            ElectionEffect::Send { recipient, message } => {
                let target = peers
                    .iter()
                    .find(|peer| peer.id == recipient)
                    .ok_or("election effect targeted an unknown peer")?
                    .address;
                send_election_message(socket, target, message)?;
            }
            ElectionEffect::ResetElectionTimer => {
                *election_deadline = timer.deadline();
            }
            ElectionEffect::ResetHeartbeatTimer => {
                *heartbeat_deadline = Instant::now() + Duration::from_millis(heartbeat_ms);
            }
        }
    }
    let current = (
        election.role(),
        election.hard_state().current_term,
        election.leader_id(),
    );
    if current != previous {
        *transitions += 1;
        println!(
            "election_transition node_id={node_id} role={:?} term={} leader_id={} generation={}",
            current.0,
            current.1,
            current.2.unwrap_or(0),
            store.generation(),
        );
    }
    Ok(())
}

fn decode_election_message(
    bytes: &[u8],
    source: SocketAddr,
    peers: &[PeerArg],
) -> Option<ElectionMessage> {
    let packet = Packet::decode(bytes).ok()?;
    let (sender, message) = match packet {
        Packet::RequestVote {
            sender,
            term,
            last_log_index,
            last_log_term,
        } => (
            sender,
            ElectionMessage::RequestVote {
                candidate_id: sender,
                term,
                last_log_index,
                last_log_term,
            },
        ),
        Packet::VoteResponse {
            sender,
            term,
            granted,
        } => (
            sender,
            ElectionMessage::VoteResponse {
                voter_id: sender,
                term,
                granted,
            },
        ),
        Packet::Heartbeat { sender, term } => (
            sender,
            ElectionMessage::Heartbeat {
                leader_id: sender,
                term,
            },
        ),
        _ => return None,
    };
    peers
        .iter()
        .any(|peer| peer.id == sender && peer.address == source)
        .then_some(message)
}

fn send_election_message(
    socket: &UdpSocket,
    target: SocketAddr,
    message: ElectionMessage,
) -> io::Result<()> {
    let packet = match message {
        ElectionMessage::RequestVote {
            candidate_id,
            term,
            last_log_index,
            last_log_term,
        } => Packet::RequestVote {
            sender: candidate_id,
            term,
            last_log_index,
            last_log_term,
        },
        ElectionMessage::VoteResponse {
            voter_id,
            term,
            granted,
        } => Packet::VoteResponse {
            sender: voter_id,
            term,
            granted,
        },
        ElectionMessage::Heartbeat { leader_id, term } => Packet::Heartbeat {
            sender: leader_id,
            term,
        },
    }
    .encode()
    .map_err(io::Error::other)?;
    for _ in 0..1_000 {
        match socket.send_to(&packet, target) {
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_micros(10));
            }
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        "election socket remained blocked",
    ))
}

fn valid_election_cluster(peer_count: usize) -> bool {
    (2..=8).contains(&peer_count) && !(peer_count + 1).is_multiple_of(2)
}

#[cfg(test)]
mod tests {
    use super::valid_election_cluster;

    #[test]
    fn election_cluster_requires_an_odd_total_of_three_to_nine_voters() {
        assert!(valid_election_cluster(2));
        assert!(valid_election_cluster(4));
        assert!(valid_election_cluster(8));
        assert!(!valid_election_cluster(1));
        assert!(!valid_election_cluster(3));
        assert!(!valid_election_cluster(9));
    }
}
