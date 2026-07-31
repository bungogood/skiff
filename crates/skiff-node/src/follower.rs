use std::collections::BTreeMap;
use std::io;
use std::os::fd::AsRawFd;
use std::thread;
use std::time::{Duration, Instant};

use skiff_core::{Effect, Entry, Event, Follower, Message};
use skiff_transport::protocol::{MAX_DATAGRAM_BYTES, Packet};
use socket2::Socket;

use crate::cli::{FollowerArgs, validate_common};
use crate::platform::{RecvBatch, set_cpu_affinity};
use crate::sockets::{multicast_receiver, send_ack, send_repair_request};
use crate::storage::StorageWorker;
use crate::telemetry::Telemetry;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

#[allow(clippy::cast_precision_loss, clippy::too_many_lines)]
pub(crate) fn run(args: &FollowerArgs) -> Result<(), Box<dyn std::error::Error>> {
    validate_common(&args.common)?;
    if args.idle_timeout_ms == 0
        || args.wal_max_delay_us == 0
        || args.reorder_entries == 0
        || args.reorder_entries > 1_000_000
        || args.max_log_bytes == 0
        || args.max_log_entries == 0
        || args.repair_request_interval_us == 0
    {
        return Err("follower bounds and timeouts must be positive and bounded".into());
    }
    if let Some(cpu) = args.common.cpu {
        set_cpu_affinity(cpu)?;
    }
    let telemetry = Telemetry::from_env("follower", args.node_id)?;
    let socket = multicast_receiver(&args.common)?;
    let mut receiver = RecvBatch::new(args.common.batch, MAX_DATAGRAM_BYTES);
    let worker = StorageWorker::start(
        args.common.data_dir.clone(),
        args.common.wal_queue,
        args.common.wal_cpu,
        telemetry.clone(),
    )?;
    let mut follower = Follower::new(args.node_id);
    let mut wal_group = Vec::with_capacity(args.common.wal_group_entries);
    let mut wal_group_started = None;
    let mut first_packet = None;
    let mut last_packet = None;
    let idle_timeout = Duration::from_millis(args.idle_timeout_ms);
    let wal_max_delay = Duration::from_micros(args.wal_max_delay_us);
    let started = Instant::now();
    let mut malformed = 0_u64;
    let mut command_bytes = None;
    let mut reorder = BTreeMap::new();
    let mut retained_log_bytes = 0_usize;
    let repair_request_interval = Duration::from_micros(args.repair_request_interval_us);
    let mut last_repair_request = None;

    loop {
        while let Some(durable) = worker.try_completion()? {
            telemetry.local_durable(durable);
            send_core_effects(
                &socket,
                args.ack_target,
                args.node_id,
                follower.step(Event::Durable(durable)),
            )?;
        }
        if wal_group_started.is_some_and(|started: Instant| started.elapsed() >= wal_max_delay) {
            worker.submit(std::mem::take(&mut wal_group))?;
            wal_group_started = None;
        }
        if last_packet.is_some_and(|last: Instant| last.elapsed() >= idle_timeout) {
            break;
        }
        if first_packet.is_none() && started.elapsed() >= STARTUP_TIMEOUT {
            return Err("timed out waiting for multicast traffic".into());
        }
        maybe_request_repair(
            &socket,
            args,
            &follower,
            &reorder,
            repair_request_interval,
            &mut last_repair_request,
        )?;
        let count = match receiver.receive(socket.as_raw_fd()) {
            Ok(count) => count,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_micros(50));
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        let malformed_before = malformed;
        let mut accepted = 0_u64;
        let mut gaps = 0_u64;
        for index in 0..count {
            if receiver.is_truncated(index) {
                malformed += 1;
                continue;
            }
            if receiver.source_v4(index) != Some(args.leader_source) {
                malformed += 1;
                continue;
            }
            let packet = if let Ok(Packet::Append {
                sender,
                term,
                log_index,
                commit_index,
                command,
            }) = Packet::decode(receiver.packet(index))
            {
                (sender, term, log_index, commit_index, command)
            } else {
                malformed += 1;
                continue;
            };
            let now = Instant::now();
            first_packet.get_or_insert(now);
            last_packet = Some(now);
            let (sender, term, log_index, commit_index, command) = packet;
            if sender != args.leader_id {
                malformed += 1;
                continue;
            }
            if log_index == 0 {
                malformed += 1;
                continue;
            }
            if log_index > args.max_log_entries {
                return Err("follower log entry limit exceeded".into());
            }
            if command_bytes.is_some_and(|bytes| bytes != command.len()) {
                malformed += 1;
                continue;
            }
            command_bytes = Some(command.len());
            let append = ReceivedAppend {
                sender,
                term,
                log_index,
                commit_index,
                command,
            };
            accepted += 1;
            let expected = follower.last_log_index() + 1;
            if append.log_index > expected {
                gaps += 1;
                if reorder.len() < args.reorder_entries {
                    reorder.entry(append.log_index).or_insert(append);
                }
                continue;
            }
            process_append(
                append,
                &mut follower,
                &mut wal_group,
                &mut wal_group_started,
                &worker,
                &socket,
                args,
                &mut retained_log_bytes,
            )?;
            while let Some(buffered) = reorder.remove(&(follower.last_log_index() + 1)) {
                process_append(
                    buffered,
                    &mut follower,
                    &mut wal_group,
                    &mut wal_group_started,
                    &worker,
                    &socket,
                    args,
                    &mut retained_log_bytes,
                )?;
            }
        }
        telemetry.follower_batch(
            accepted,
            malformed - malformed_before,
            gaps,
            reorder.len(),
            retained_log_bytes,
        );
    }
    if !wal_group.is_empty() {
        worker.submit(wal_group)?;
    }
    let result = worker.finish()?;
    send_core_effects(
        &socket,
        args.ack_target,
        args.node_id,
        follower.step(Event::Durable(result.durable_index)),
    )?;
    let active_elapsed = match (first_packet, last_packet) {
        (Some(first), Some(last)) => last.duration_since(first),
        _ => started.elapsed(),
    };
    let command_mbps = result.durable_index as f64 * command_bytes.unwrap_or(0) as f64 * 8.0
        / active_elapsed.as_secs_f64()
        / 1_000_000.0;
    let complete = reorder.is_empty()
        && follower.commit_index() == result.durable_index
        && follower.applied_index() == result.durable_index;
    println!(
        "static_follower durable_entries={} committed_entries={} applied_entries={} malformed={malformed} command_mbps={command_mbps:.3} active_elapsed_s={:.6} wal_rotations={} wal_fdatasyncs={} complete={complete}",
        result.durable_index,
        follower.commit_index(),
        follower.applied_index(),
        active_elapsed.as_secs_f64(),
        result.stats.rotations,
        result.stats.fdatasyncs,
    );
    telemetry.leader_progress(result.durable_index, 0, follower.commit_index());
    telemetry.finish(complete)?;
    if !complete {
        return Err("follower did not durably apply the complete committed stream".into());
    }
    Ok(())
}

fn send_core_effects(
    socket: &Socket,
    target: std::net::SocketAddr,
    node_id: u32,
    effects: Vec<Effect>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut highest = None;
    let mut term = 0;
    for effect in effects {
        if let Effect::Send {
            message:
                Message::AppendResponse {
                    term: response_term,
                    match_index,
                    accepted: true,
                    ..
                },
            ..
        } = effect
        {
            highest = Some(highest.map_or(match_index, |index: u64| index.max(match_index)));
            term = response_term;
        }
    }
    if let Some(index) = highest {
        send_ack(socket, target, node_id, term, index)?;
    }
    Ok(())
}

struct ReceivedAppend {
    sender: u32,
    term: u64,
    log_index: u64,
    commit_index: u64,
    command: Vec<u8>,
}

#[allow(clippy::too_many_arguments)]
fn process_append(
    append: ReceivedAppend,
    follower: &mut Follower,
    wal_group: &mut Vec<Entry>,
    wal_group_started: &mut Option<Instant>,
    worker: &StorageWorker,
    socket: &Socket,
    args: &FollowerArgs,
    retained_log_bytes: &mut usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let effects = follower.step(Event::Message(Message::AppendRequest {
        leader_id: append.sender,
        term: append.term,
        prev_log_index: append.log_index - 1,
        prev_log_term: if append.log_index == 1 {
            0
        } else {
            append.term
        },
        leader_commit: append.commit_index,
        entries: vec![Entry {
            index: append.log_index,
            term: append.term,
            command: append.command,
        }],
    }));
    for effect in effects {
        match effect {
            Effect::Persist(entries) => {
                let new_bytes = entries.iter().try_fold(0_usize, |total, entry| {
                    total.checked_add(entry.command.len())
                });
                *retained_log_bytes = retained_log_bytes
                    .checked_add(new_bytes.ok_or("follower log byte count overflow")?)
                    .ok_or("follower log byte count overflow")?;
                if *retained_log_bytes > args.max_log_bytes {
                    return Err("follower in-memory log byte limit exceeded".into());
                }
                if wal_group.is_empty() {
                    *wal_group_started = Some(Instant::now());
                }
                wal_group.extend(entries);
            }
            Effect::Send { .. } => send_ack(
                socket,
                args.ack_target,
                args.node_id,
                append.term,
                follower.durable_index(),
            )?,
            Effect::Apply(_) => {}
        }
    }
    while wal_group.len() >= args.common.wal_group_entries {
        let remainder = wal_group.split_off(args.common.wal_group_entries);
        worker.submit(std::mem::replace(wal_group, remainder))?;
        *wal_group_started = if wal_group.is_empty() {
            None
        } else {
            Some(Instant::now())
        };
    }
    Ok(())
}

fn maybe_request_repair(
    socket: &Socket,
    args: &FollowerArgs,
    follower: &Follower,
    reorder: &BTreeMap<u64, ReceivedAppend>,
    interval: Duration,
    last_request: &mut Option<(u64, Instant)>,
) -> Result<(), Box<dyn std::error::Error>> {
    let missing_index = follower.last_log_index() + 1;
    if reorder
        .first_key_value()
        .is_none_or(|(&index, _)| index <= missing_index)
    {
        *last_request = None;
        return Ok(());
    }
    if last_request.is_some_and(|(index, sent)| index == missing_index && sent.elapsed() < interval)
    {
        return Ok(());
    }
    send_repair_request(
        socket,
        args.ack_target,
        args.node_id,
        1,
        missing_index,
        follower.durable_index(),
    )?;
    *last_request = Some((missing_index, Instant::now()));
    Ok(())
}
