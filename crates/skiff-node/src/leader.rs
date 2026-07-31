use std::io;
use std::net::{SocketAddr, SocketAddrV4, UdpSocket};
use std::thread;
use std::time::{Duration, Instant};

use skiff_core::{Entry, LeaderProgress};
use skiff_transport::protocol::{MAX_COMMAND_BYTES, MAX_DATAGRAM_BYTES, Packet};
use socket2::Socket;

use crate::cli::{LeaderArgs, validate_common};
use crate::pacing::{PHYSICAL_PACKET_BYTES, deadline_ns, start_elapsed};
use crate::platform::{SendBatch, monotonic_ns, set_cpu_affinity, sleep_until};
use crate::sockets::{acknowledgement_socket, multicast_sender, send_all};
use crate::storage::StorageWorker;
use crate::telemetry::Telemetry;

#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::too_many_lines
)]
pub(crate) fn run(args: &LeaderArgs) -> Result<(), Box<dyn std::error::Error>> {
    validate_common(&args.common)?;
    if !args.duration.is_finite() || !(0.001..=3600.0).contains(&args.duration) {
        return Err("duration must be between 0.001 and 3600 seconds".into());
    }
    if !args.wire_mbps.is_finite() || !(0.001..=1000.0).contains(&args.wire_mbps) {
        return Err("wire rate must be between 0.001 and 1000 Mbps".into());
    }
    if !(1..=MAX_COMMAND_BYTES).contains(&args.command_bytes) {
        return Err("command size is outside the wire payload limit".into());
    }
    if args.pacing_batch == 0 || args.pacing_batch > args.common.batch {
        return Err("pacing batch must be within the configured send batch".into());
    }
    let mut followers = configured_followers(args)?;
    let mut progress = LeaderProgress::new(
        args.node_id,
        1,
        followers.iter().map(|follower| follower.id),
    )
    .ok_or("leader and follower IDs must be nonzero and unique")?;
    if let Some(cpu) = args.common.cpu {
        set_cpu_affinity(cpu)?;
    }
    let telemetry = Telemetry::from_env("leader", args.node_id)?;

    let sender = multicast_sender(&args.common, args.send_bind)?;
    let ack_socket = acknowledgement_socket(args.ack_bind, args.common.socket_buffer)?;
    let worker = StorageWorker::start(
        args.common.data_dir.clone(),
        args.common.wal_queue,
        args.common.wal_cpu,
        telemetry.clone(),
    )?;
    let command = vec![0x5a; args.command_bytes];
    let duration_ns = u64::try_from(Duration::from_secs_f64(args.duration).as_nanos())?;
    let bits_per_second = (args.wire_mbps * 1_000_000.0).round() as u64;
    let pacing_batch = args.pacing_batch;
    let start = monotonic_ns()?;
    let end = start.saturating_add(duration_ns);
    let mut sequence = 0_u64;
    let mut sender_batch = SendBatch::new(args.common.batch);
    let mut wal_group = Vec::with_capacity(args.common.wal_group_entries);
    let mut pacing_shift = 0_u64;
    let resync_threshold_ns = args.pacing_resync_us.saturating_mul(1_000);
    let mut ack_buffer = [0_u8; MAX_DATAGRAM_BYTES];
    let mut repair_sends = 0_u64;
    let mut commit_announcements = 0_u64;

    while deadline_ns(start, sequence, bits_per_second) + pacing_shift < end {
        let deadline = deadline_ns(start, sequence, bits_per_second) + pacing_shift;
        sleep_until(deadline)?;
        let now = monotonic_ns()?;
        let lateness = now.saturating_sub(deadline);
        let resync = lateness > resync_threshold_ns;
        if resync {
            pacing_shift = pacing_shift.saturating_add(lateness);
        }
        let mut buffers = Vec::with_capacity(pacing_batch);
        let mut entries = Vec::with_capacity(pacing_batch);
        for offset in 0..pacing_batch {
            let index = sequence + offset as u64 + 1;
            let packet = Packet::Append {
                sender: args.node_id,
                term: 1,
                log_index: index,
                commit_index: progress.commit_index(),
                command: command.clone(),
            };
            buffers.push(packet.encode()?);
            entries.push(Entry {
                index,
                term: 1,
                command: command.clone(),
            });
        }
        send_all(&sender, &mut sender_batch, &mut buffers)?;
        sequence += pacing_batch as u64;
        telemetry.pacing_batch(pacing_batch as u64, sequence, lateness, resync);
        wal_group.extend(entries);
        while wal_group.len() >= args.common.wal_group_entries {
            let remainder = wal_group.split_off(args.common.wal_group_entries);
            worker.submit(std::mem::replace(&mut wal_group, remainder))?;
        }
        drain_local_durability(&worker, &mut progress, args.node_id)?;
        let feedback =
            drain_acknowledgements(&ack_socket, &mut ack_buffer, &mut followers, sequence)?;
        record_peer_progress(&mut progress, &followers);
        telemetry.peer_durable(highest_peer_durable(&followers));
        progress.advance_commit(|index| (index > 0 && index <= sequence).then_some(1));
        repair_sends += send_repairs(
            &sender,
            args.node_id,
            &command,
            progress.commit_index(),
            &feedback.repair_indexes,
            &telemetry,
        )?;
    }
    if !wal_group.is_empty() {
        worker.submit(wal_group)?;
    }
    let send_elapsed = start_elapsed(start)?;
    let local = worker.finish()?;
    let _ = progress.record_durable(args.node_id, 1, local.durable_index);
    record_peer_progress(&mut progress, &followers);
    progress.advance_commit(|index| (index > 0 && index <= sequence).then_some(1));
    let acknowledgement_deadline = Instant::now() + Duration::from_secs(5);
    while progress.commit_index() < sequence && Instant::now() < acknowledgement_deadline {
        let feedback =
            drain_acknowledgements(&ack_socket, &mut ack_buffer, &mut followers, sequence)?;
        if !feedback.received_any {
            thread::sleep(Duration::from_millis(1));
        }
        record_peer_progress(&mut progress, &followers);
        telemetry.peer_durable(highest_peer_durable(&followers));
        progress.advance_commit(|index| (index > 0 && index <= sequence).then_some(1));
        repair_sends += send_repairs(
            &sender,
            args.node_id,
            &command,
            progress.commit_index(),
            &feedback.repair_indexes,
            &telemetry,
        )?;
    }
    let committed = progress.commit_index();
    if committed > 0 {
        for _ in 0..3 {
            commit_announcements += u64::from(send_repair(
                &sender,
                args.node_id,
                &command,
                committed,
                committed,
            )?);
            thread::sleep(Duration::from_micros(50));
        }
    }
    telemetry.leader_progress(
        local.durable_index,
        highest_peer_durable(&followers),
        committed,
    );
    let elapsed = start_elapsed(start)?;
    let command_mbps =
        committed as f64 * args.command_bytes as f64 * 8.0 / elapsed.as_secs_f64() / 1_000_000.0;
    let sent_wire_mbps = sequence as f64 * PHYSICAL_PACKET_BYTES as f64 * 8.0
        / send_elapsed.as_secs_f64()
        / 1_000_000.0;
    let actual_wire_mbps = (sequence + repair_sends + commit_announcements) as f64
        * PHYSICAL_PACKET_BYTES as f64
        * 8.0
        / elapsed.as_secs_f64()
        / 1_000_000.0;
    let follower_durable_indexes = followers
        .iter()
        .map(|follower| format!("{}:{}", follower.id, follower.durable_index))
        .collect::<Vec<_>>()
        .join(",");
    println!(
        "static_leader sent_entries={sequence} repair_sends={repair_sends} commit_announcements={commit_announcements} local_durable={} follower_durable_indexes={follower_durable_indexes} committed_entries={committed} command_bytes={} committed_command_mbps={command_mbps:.3} sent_wire_mbps={sent_wire_mbps:.3} actual_wire_mbps={actual_wire_mbps:.3} elapsed_s={:.6} wal_rotations={} wal_fdatasyncs={} complete={}",
        local.durable_index,
        args.command_bytes,
        elapsed.as_secs_f64(),
        local.stats.rotations,
        local.stats.fdatasyncs,
        committed == sequence,
    );
    if committed != sequence {
        telemetry.finish(false)?;
        return Err("a durable voter majority did not acknowledge the complete stream".into());
    }
    telemetry.finish(true)?;
    Ok(())
}

struct FollowerPeer {
    id: u32,
    source: SocketAddr,
    durable_index: u64,
}

fn configured_followers(
    args: &LeaderArgs,
) -> Result<Vec<FollowerPeer>, Box<dyn std::error::Error>> {
    let second = match (args.second_follower_id, args.second_follower_ip) {
        (Some(id), Some(ip)) => Some((id, ip)),
        (None, None) => None,
        _ => return Err("second follower ID and IP must be configured together".into()),
    };
    let mut configured = vec![(args.follower_id, args.follower_ip)];
    configured.extend(second);
    if configured
        .iter()
        .any(|(id, _)| *id == 0 || *id == args.node_id)
    {
        return Err("follower IDs must be nonzero and differ from the leader".into());
    }
    if configured.len() == 2
        && (configured[0].0 == configured[1].0 || configured[0].1 == configured[1].1)
    {
        return Err("follower IDs and IPs must be unique".into());
    }
    Ok(configured
        .into_iter()
        .map(|(id, ip)| FollowerPeer {
            id,
            source: SocketAddr::V4(SocketAddrV4::new(ip, args.common.port)),
            durable_index: 0,
        })
        .collect())
}

fn drain_local_durability(
    worker: &StorageWorker,
    progress: &mut LeaderProgress,
    leader_id: u32,
) -> Result<(), String> {
    while let Some(durable_index) = worker.try_completion()? {
        let _ = progress.record_durable(leader_id, 1, durable_index);
    }
    Ok(())
}

fn record_peer_progress(progress: &mut LeaderProgress, followers: &[FollowerPeer]) {
    for follower in followers {
        let _ = progress.record_durable(follower.id, 1, follower.durable_index);
    }
}

fn highest_peer_durable(followers: &[FollowerPeer]) -> u64 {
    followers
        .iter()
        .map(|follower| follower.durable_index)
        .max()
        .unwrap_or(0)
}

fn send_repair(
    socket: &Socket,
    node_id: u32,
    command: &[u8],
    missing_index: u64,
    commit_index: u64,
) -> Result<bool, Box<dyn std::error::Error>> {
    let packet = Packet::Append {
        sender: node_id,
        term: 1,
        log_index: missing_index,
        commit_index,
        command: command.to_vec(),
    }
    .encode()?;
    match socket.send(&packet) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn send_repairs(
    socket: &Socket,
    node_id: u32,
    command: &[u8],
    commit_index: u64,
    repair_indexes: &[u64],
    telemetry: &Telemetry,
) -> Result<u64, Box<dyn std::error::Error>> {
    let mut sent = 0;
    for &index in repair_indexes {
        if send_repair(socket, node_id, command, index, commit_index)? {
            sent += 1;
            telemetry.repair_sent();
        }
    }
    Ok(sent)
}

struct LeaderFeedback {
    received_any: bool,
    repair_indexes: Vec<u64>,
}

fn drain_acknowledgements(
    socket: &UdpSocket,
    buffer: &mut [u8],
    followers: &mut [FollowerPeer],
    max_sent_index: u64,
) -> io::Result<LeaderFeedback> {
    let mut received_any = false;
    let mut repair_indexes = Vec::new();
    for _ in 0..256 {
        match socket.recv_from(buffer) {
            Ok((received, source)) => {
                received_any = true;
                let Some(follower) = followers.iter_mut().find(|peer| peer.source == source) else {
                    continue;
                };
                match Packet::decode(&buffer[..received]) {
                    Ok(Packet::Acknowledge {
                        sender,
                        term,
                        durable_index: acknowledged,
                    }) if sender == follower.id && term == 1 && acknowledged <= max_sent_index => {
                        follower.durable_index = follower.durable_index.max(acknowledged);
                    }
                    Ok(Packet::RepairRequest {
                        sender,
                        term,
                        missing_index,
                        durable_index: acknowledged,
                    }) if sender == follower.id
                        && term == 1
                        && missing_index <= max_sent_index
                        && acknowledged <= max_sent_index =>
                    {
                        follower.durable_index = follower.durable_index.max(acknowledged);
                        if !repair_indexes.contains(&missing_index) {
                            repair_indexes.push(missing_index);
                        }
                    }
                    _ => {}
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) => return Err(error),
        }
    }
    Ok(LeaderFeedback {
        received_any,
        repair_indexes,
    })
}
