use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter};
use skiff_core::{LogIndex, Node, NodeId, Role};

#[derive(Clone, Default)]
pub(crate) struct Telemetry {
    inner: Option<Arc<Instruments>>,
}

// Declare each metric's storage and metadata together.
macro_rules! instruments {
    ($meter:ident; $($field:ident: $ty:ty = $instrument:expr),+ $(,)?) => {
        struct Instruments {
            $($field: $ty),+
        }

        impl Instruments {
            fn new($meter: &Meter) -> Self {
                Self { $($field: $instrument,)+ }
            }
        }
    };
}

instruments! {
    meter;
    handoff_frames: Counter<u64> = counter(meter, "skiff.network.handoff.frames",
        "Frames accepted by the socket or by a transport queue", "{datagram}"),
    outbound_drops: Counter<u64> = counter(meter, "skiff.network.outbound.drops",
        "Frames discarded because the outbound queue is full", "{datagram}"),
    transport_drops: Counter<u64> = counter(meter, "skiff.network.transport.drops",
        "Frames discarded by the transport during handoff", "{datagram}"),
    send_mtu_exceeded: Counter<u64> = counter(meter, "skiff.network.send.mtu_exceeded",
        "UDP sends rejected with EMSGSIZE, by attempted destination", "{datagram}"),
    oldest_sent_frame_age_ns: Histogram<u64> =
        duration_histogram(meter, "skiff.network.outbound.oldest_sent.duration",
            "Age of the oldest frame accepted in an outbound send batch"),
    handoff_bytes: Counter<u64> = counter(meter, "skiff.network.handoff.bytes",
        "Encoded frame bytes handed to the transport, excluding outer headers", "By"),
    multicast_bytes_sent: Counter<u64> = counter(meter, "skiff.network.multicast.bytes.sent",
        "Encoded payload bytes accepted by multicast profiles, by traffic class", "By"),
    rejected_input: Counter<u64> = counter(meter, "skiff.replication.input.rejected",
        "Rejected datagrams or append entries, separated by reason", "{rejection}"),
    proposal_deferrals: Counter<u64> = counter(meter, "skiff.proposals.deferred",
        "Admission attempts deferred by local storage, Raft, or a leadership change", "{attempt}"),
    commit_duration: Histogram<u64> = duration_histogram(meter, "skiff.proposal.commit.duration",
        "Time from local proposal admission until its leader observes quorum commit"),
    wal_entries: Counter<u64> = counter(meter, "skiff.wal.entries",
        "Entries completed by durable log persistence", "{entry}"),
    wal_duration: Histogram<u64> = duration_histogram(meter, "skiff.wal.phase.duration",
        "Duration of a WAL phase; checkpoint is included in append group time"),
    wal_group_bytes: Histogram<u64> = meter
        .u64_histogram("skiff.wal.group.bytes")
        .with_description("Encoded log record bytes made durable per persistence group")
        .with_unit("By")
        .with_boundaries(vec![
            1024.0,
            4096.0,
            16_384.0,
            65_536.0,
            262_144.0,
            1_048_576.0,
            4_194_304.0,
            16_777_216.0,
            67_108_864.0,
        ])
        .build(),
    wal_history_page_loads: Counter<u64> = counter(meter, "skiff.wal.history.page.loads",
        "WAL history page loads on cache misses", "{page}"),
    wal_history_load_ns: Counter<u64> = counter(meter, "skiff.wal.history.load.duration",
        "Time spent loading and decoding WAL history pages", "ns"),
    replay_read_ns: Histogram<u64> = duration_histogram(meter, "skiff.wal.replay.read.duration",
        "Time spent reading a committed application batch from the WAL"),
    repair_read_ns: Histogram<u64> = duration_histogram(meter, "skiff.wal.repair.read.duration",
        "Time spent reading a cold replication range from the WAL"),
    local_log_index: Gauge<u64> = index_gauge(meter, "skiff.log.local.last.index",
        "Highest accepted local log index, including entries awaiting durability"),
    hot_log_entries: Gauge<u64> = meter
        .u64_gauge("skiff.log.hot.entries")
        .with_description("Local log entries in the hot tail, excluding the WAL read cache")
        .build(),
    local_durable_index: Gauge<u64> = index_gauge(meter, "skiff.log.local.durable.index",
        "Highest locally durable log index"),
    peer_durable_match_index: Gauge<u64> = index_gauge(meter, "skiff.log.peer.durable_match_index",
        "Highest peer durable index known to this leader"),
    commit_index: Gauge<u64> = index_gauge(meter, "skiff.log.commit.index",
        "Highest quorum-committed log index"),
    apply_index: Gauge<u64> = index_gauge(meter, "skiff.log.apply.index",
        "Highest application-completed log index"),
    applied_commands: Counter<u64> = counter(meter, "skiff.application.applied.commands",
        "User commands applied in this process, including recovery replay", "{command}"),
    applied_command_bytes: Counter<u64> = counter(meter, "skiff.application.applied.command_bytes",
        "Original user bytes applied in this process, including recovery replay", "By"),
    current_term: Gauge<u64> = meter.u64_gauge("skiff.current.term")
        .with_description("Current consensus term").with_unit("{term}").build(),
    role: Gauge<u64> = meter.u64_gauge("skiff.current.role")
        .with_description("Current role: follower=0, candidate=1, leader=2").with_unit("{role}").build(),
    snapshot_time: Gauge<i64> = meter.i64_gauge("skiff.node.snapshot.time")
        .with_description("Unix time when the node last sampled its own runtime state").with_unit("s").build(),
    queue_charge: Gauge<u64> = meter.u64_gauge("skiff.queue.charge")
        .with_description("Bytes charged to the named queue's admission budget").with_unit("By").build(),
    run_complete: Gauge<u64> = meter.u64_gauge("skiff.run.complete")
        .with_description("One for clean shutdown and zero for incomplete shutdown").with_unit("{run}").build(),
}

impl Telemetry {
    pub(crate) fn repair_read(&self, duration: Duration) {
        if let Some(inner) = &self.inner {
            inner.repair_read_ns.record(duration_ns(duration), &[]);
        }
    }

    pub(crate) fn replay_read(&self, duration: Duration) {
        if let Some(inner) = &self.inner {
            inner.replay_read_ns.record(duration_ns(duration), &[]);
        }
    }

    pub(crate) fn new(meter: Option<&Meter>) -> Self {
        Self {
            inner: meter.map(|meter| Arc::new(Instruments::new(meter))),
        }
    }

    pub(crate) fn handoff(&self, datagrams: usize, bytes: usize) {
        if let Some(inner) = &self.inner {
            inner.handoff_frames.add(as_u64(datagrams), &[]);
            inner.handoff_bytes.add(as_u64(bytes), &[]);
        }
    }

    pub(crate) fn multicast_bytes_sent(&self, live: usize, gap_repair: usize, udp_repair: usize) {
        if let Some(inner) = &self.inner {
            for (kind, bytes) in [
                ("live", live),
                ("gap_repair", gap_repair),
                ("udp_repair", udp_repair),
            ] {
                if bytes != 0 {
                    inner
                        .multicast_bytes_sent
                        .add(as_u64(bytes), &[KeyValue::new("kind", kind)]);
                }
            }
        }
    }

    pub(crate) fn outbound_queue_drop(&self) {
        if let Some(inner) = &self.inner {
            inner.outbound_drops.add(1, &[]);
        }
    }

    pub(crate) fn transport_drop(&self, datagrams: usize) {
        if let Some(inner) = &self.inner {
            inner.transport_drops.add(as_u64(datagrams), &[]);
        }
    }

    pub(crate) fn send_mtu_exceeded(&self, destination: SocketAddr) {
        if let Some(inner) = &self.inner {
            inner
                .send_mtu_exceeded
                .add(1, &[KeyValue::new("destination", destination.to_string())]);
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        self.inner.is_some()
    }

    pub(crate) fn oldest_sent_frame_age(&self, age: Duration) {
        if let Some(inner) = &self.inner {
            inner.oldest_sent_frame_age_ns.record(duration_ns(age), &[]);
        }
    }

    pub(crate) fn rejected_input(&self, reason: &'static str, count: u64) {
        if let Some(inner) = &self.inner {
            inner
                .rejected_input
                .add(count, &[KeyValue::new("reason", reason)]);
        }
    }

    pub(crate) fn proposal_deferred(&self, reason: &'static str) {
        if let Some(inner) = &self.inner {
            inner
                .proposal_deferrals
                .add(1, &[KeyValue::new("reason", reason)]);
        }
    }

    pub(crate) fn proposal_committed(&self, duration: Duration) {
        if let Some(inner) = &self.inner {
            inner.commit_duration.record(duration_ns(duration), &[]);
        }
    }

    pub(crate) fn wal_phase(
        &self,
        phase: &'static str,
        duration: Duration,
        reason: Option<&'static str>,
    ) {
        if let Some(inner) = &self.inner {
            let phase = KeyValue::new("phase", phase);
            if let Some(reason) = reason {
                inner.wal_duration.record(
                    duration_ns(duration),
                    &[phase, KeyValue::new("reason", reason)],
                );
            } else {
                inner.wal_duration.record(duration_ns(duration), &[phase]);
            }
        }
    }

    pub(crate) fn log_persisted(&self, entries: u64, bytes: usize) {
        if let Some(inner) = &self.inner {
            inner.wal_entries.add(entries, &[]);
            inner.wal_group_bytes.record(as_u64(bytes), &[]);
        }
    }

    pub(crate) fn node_state(&self, node: &Node, applied_index: LogIndex) {
        if let Some(inner) = &self.inner {
            let ahead = node.take_beyond_reorder_horizon();
            if ahead != 0 {
                self.rejected_input("reorder_horizon", ahead);
            }
            inner.local_log_index.record(node.last_log_index(), &[]);
            inner.hot_log_entries.record(node.log().len() as u64, &[]);
            inner.local_durable_index.record(node.durable_index(), &[]);
            inner.commit_index.record(node.commit_index(), &[]);
            inner.apply_index.record(applied_index, &[]);
            inner
                .current_term
                .record(node.hard_state().current_term, &[]);
            inner.role.record(role_value(node.role()), &[]);
            inner
                .snapshot_time
                .record(jiff::Timestamp::now().as_second(), &[]);
            let history = node.take_history_read_stats();
            if history.pages_loaded != 0 {
                inner.wal_history_page_loads.add(history.pages_loaded, &[]);
                inner.wal_history_load_ns.add(history.load_nanoseconds, &[]);
            }
        }
    }

    pub(crate) fn peer_durable_match(&self, peer: NodeId, index: LogIndex) {
        if let Some(inner) = &self.inner {
            inner
                .peer_durable_match_index
                .record(index, &[KeyValue::new("peer", i64::from(peer))]);
        }
    }

    pub(crate) fn commands_applied(&self, commands: u64, bytes: u64) {
        if let Some(inner) = &self.inner {
            inner.applied_commands.add(commands, &[]);
            inner.applied_command_bytes.add(bytes, &[]);
        }
    }

    pub(crate) fn queue_charge(&self, outbound: usize, wal: usize) {
        if let Some(inner) = &self.inner {
            inner
                .queue_charge
                .record(as_u64(outbound), &[KeyValue::new("queue", "outbound")]);
            inner
                .queue_charge
                .record(as_u64(wal), &[KeyValue::new("queue", "wal")]);
        }
    }

    pub(crate) fn finish(&self, complete: bool) {
        if let Some(inner) = &self.inner {
            inner.run_complete.record(u64::from(complete), &[]);
        }
    }
}

fn counter(
    meter: &opentelemetry::metrics::Meter,
    name: &'static str,
    description: &'static str,
    unit: &'static str,
) -> Counter<u64> {
    meter
        .u64_counter(name)
        .with_description(description)
        .with_unit(unit)
        .build()
}

fn duration_histogram(
    meter: &opentelemetry::metrics::Meter,
    name: &'static str,
    description: &'static str,
) -> Histogram<u64> {
    meter
        .u64_histogram(name)
        .with_description(description)
        .with_unit("ns")
        // Common defaults from 5 µs to 1 s; the application can override them with an SDK view.
        .with_boundaries(vec![
            5_000.0,
            25_000.0,
            100_000.0,
            250_000.0,
            500_000.0,
            1_000_000.0,
            5_000_000.0,
            25_000_000.0,
            100_000_000.0,
            250_000_000.0,
            1_000_000_000.0,
        ])
        .build()
}

fn index_gauge(
    meter: &opentelemetry::metrics::Meter,
    name: &'static str,
    description: &'static str,
) -> Gauge<u64> {
    meter
        .u64_gauge(name)
        .with_description(description)
        .with_unit("{entry}")
        .build()
}

fn duration_ns(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn as_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn role_value(role: Role) -> u64 {
    match role {
        Role::Follower => 0,
        Role::Candidate => 1,
        Role::Leader => 2,
    }
}
