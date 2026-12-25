use std::env;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Gauge, Histogram, MeterProvider as _};
use opentelemetry_otlp::{MetricExporter, Protocol, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{Aggregation, PeriodicReader, SdkMeterProvider, Stream};
use skiff_core::{LogIndex, Node, NodeId, Role};

const EXPORT_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Clone, Default)]
pub(crate) struct Telemetry {
    inner: Option<Arc<Instruments>>,
}

struct Instruments {
    provider: SdkMeterProvider,
    messages_received: Counter<u64>,
    datagrams_sent: Counter<u64>,
    paced_queue_drops: Counter<u64>,
    priority_repairs_sent: Counter<u64>,
    oldest_sent_frame_age_ns: Histogram<u64>,
    paced_send_lateness_ns: Histogram<u64>,
    receive_storage_blocked_ns: Counter<u64>,
    frame_bytes_sent: Counter<u64>,
    multicast_bytes_sent: Counter<u64>,
    logical_deliveries_sent: Counter<u64>,
    malformed_datagrams: Counter<u64>,
    unauthenticated_datagrams: Counter<u64>,
    beyond_reorder_horizon: Counter<u64>,
    proposals: Counter<u64>,
    proposal_deferrals: Counter<u64>,
    hard_state_duration_ns: Histogram<u64>,
    wal_groups: Counter<u64>,
    wal_entries: Counter<u64>,
    wal_group_duration_ns: Histogram<u64>,
    wal_collection_ns: Histogram<u64>,
    wal_input_wait_ns: Histogram<u64>,
    wal_handoff_ns: Histogram<u64>,
    wal_pickup_ns: Histogram<u64>,
    wal_group_bytes: Histogram<u64>,
    wal_sync_duration_ns: Histogram<u64>,
    wal_history_page_loads: Counter<u64>,
    wal_history_load_ns: Counter<u64>,
    local_log_index: Gauge<u64>,
    hot_log_entries: Gauge<u64>,
    local_durable_index: Gauge<u64>,
    peer_durable_match_index: Gauge<u64>,
    commit_index: Gauge<u64>,
    apply_index: Gauge<u64>,
    applied_commands: Gauge<u64>,
    applied_command_bytes: Gauge<u64>,
    current_term: Gauge<u64>,
    role: Gauge<u64>,
    outbound_datagrams: Gauge<u64>,
    outbound_logical_deliveries: Gauge<u64>,
    outbound_bytes: Gauge<u64>,
    run_complete: Gauge<u64>,
}

impl Telemetry {
    #[allow(clippy::too_many_lines)]
    pub(crate) fn from_env(
        node_id: u32,
        transport_profile: &'static str,
        storage_mode: &'static str,
    ) -> Result<Self, String> {
        if !export_configured() {
            return Ok(Self::default());
        }
        let exporter = MetricExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .build()
            .map_err(|error| format!("build OTLP metrics exporter: {error}"))?;
        let reader = PeriodicReader::builder(exporter)
            .with_interval(export_interval())
            .build();
        let resource = Resource::builder()
            .with_service_name("skiff-node")
            .with_attributes([
                KeyValue::new("service.instance.id", node_id.to_string()),
                KeyValue::new("skiff.node.id", i64::from(node_id)),
                KeyValue::new("skiff.transport.profile", transport_profile),
                KeyValue::new("skiff.storage.mode", storage_mode),
            ])
            .build();
        let provider = SdkMeterProvider::builder()
            .with_reader(reader)
            .with_resource(resource)
            .with_view(|instrument| {
                let boundaries = match instrument.name() {
                    "skiff.network.paced.send_lateness.duration" => vec![
                        5_000.0,
                        10_000.0,
                        25_000.0,
                        50_000.0,
                        100_000.0,
                        250_000.0,
                        500_000.0,
                        1_000_000.0,
                        5_000_000.0,
                    ],
                    "skiff.hard_state.persistence.duration"
                    | "skiff.wal.group.duration"
                    | "skiff.wal.collection.duration"
                    | "skiff.wal.input_wait.duration"
                    | "skiff.wal.handoff.duration"
                    | "skiff.wal.completion_pickup.duration"
                    | "skiff.wal.sync.duration"
                    | "skiff.network.outbound.oldest_sent.duration" => vec![
                        100_000.0,
                        250_000.0,
                        500_000.0,
                        1_000_000.0,
                        2_000_000.0,
                        5_000_000.0,
                        10_000_000.0,
                        20_000_000.0,
                        50_000_000.0,
                        100_000_000.0,
                        250_000_000.0,
                        1_000_000_000.0,
                    ],
                    _ => return None,
                };
                Stream::builder()
                    .with_aggregation(Aggregation::ExplicitBucketHistogram {
                        boundaries,
                        record_min_max: true,
                    })
                    .build()
                    .ok()
            })
            .build();
        let meter = provider.meter("skiff-node");
        let inner = Instruments {
            messages_received: counter(
                &meter,
                "skiff.network.messages.received",
                "Authenticated, decoded consensus messages received",
                "{message}",
            ),
            datagrams_sent: counter(
                &meter,
                "skiff.network.datagrams.sent",
                "Physical datagrams sent by the transport",
                "{datagram}",
            ),
            paced_queue_drops: counter(
                &meter,
                "skiff.network.paced_queue.drops",
                "Datagrams discarded because the paced UDP queue is full",
                "{datagram}",
            ),
            priority_repairs_sent: counter(
                &meter,
                "skiff.network.gap_repairs.priority_sent",
                "Gap repair datagrams accepted ahead of bulk replication",
                "{datagram}",
            ),
            oldest_sent_frame_age_ns: duration_histogram(
                &meter,
                "skiff.network.outbound.oldest_sent.duration",
                "Age of the oldest frame accepted in an outbound send batch",
            ),
            paced_send_lateness_ns: duration_histogram(
                &meter,
                "skiff.network.paced.send_lateness.duration",
                "Time past the scheduled send of a paced batch that left queued frames behind",
            ),
            receive_storage_blocked_ns: counter(
                &meter,
                "skiff.network.receive.storage_blocked",
                "Time spent waiting for storage while Raft receive was gated",
                "ns",
            ),
            frame_bytes_sent: counter(
                &meter,
                "skiff.network.frame_bytes.sent",
                "Encoded frame bytes taken by the transport, excluding outer headers",
                "By",
            ),
            multicast_bytes_sent: counter(
                &meter,
                "skiff.network.multicast.bytes.sent",
                "Encoded payload bytes accepted by multicast profiles, by traffic class",
                "By",
            ),
            logical_deliveries_sent: counter(
                &meter,
                "skiff.network.logical_deliveries.sent",
                "Logical peer deliveries represented by sent datagrams",
                "{delivery}",
            ),
            malformed_datagrams: counter(
                &meter,
                "skiff.network.malformed",
                "Truncated or malformed datagrams rejected",
                "{datagram}",
            ),
            unauthenticated_datagrams: counter(
                &meter,
                "skiff.network.unauthenticated",
                "Datagrams rejected because their source is not a configured peer",
                "{datagram}",
            ),
            beyond_reorder_horizon: counter(
                &meter,
                "skiff.log.receive.beyond_reorder_horizon",
                "Ahead append entries discarded beyond the reorder horizon after socket receipt",
                "{entry}",
            ),
            proposals: counter(
                &meter,
                "skiff.proposals",
                "Proposals delivered to the consensus state machine",
                "{proposal}",
            ),
            proposal_deferrals: counter(
                &meter,
                "skiff.proposals.deferred",
                "Admission attempts deferred by local storage, Raft, or a leadership change",
                "{attempt}",
            ),
            hard_state_duration_ns: duration_histogram(
                &meter,
                "skiff.hard_state.persistence.duration",
                "Hard-state persistence duration",
            ),
            wal_groups: counter(
                &meter,
                "skiff.wal.groups",
                "Durably completed log persistence groups",
                "{group}",
            ),
            wal_entries: counter(
                &meter,
                "skiff.wal.entries",
                "Entries completed by durable log persistence",
                "{entry}",
            ),
            wal_group_duration_ns: duration_histogram(
                &meter,
                "skiff.wal.group.duration",
                "Log append and synchronization duration per persistence group",
            ),
            wal_collection_ns: duration_histogram(
                &meter,
                "skiff.wal.collection.duration",
                "Time collecting a WAL group after taking the first append, by close reason",
            ),
            wal_input_wait_ns: duration_histogram(
                &meter,
                "skiff.wal.input_wait.duration",
                "Time the WAL collector spent obtaining the first append in a group",
            ),
            wal_handoff_ns: duration_histogram(
                &meter,
                "skiff.wal.handoff.duration",
                "Time from completing a WAL group collection to starting disk work",
            ),
            wal_pickup_ns: duration_histogram(
                &meter,
                "skiff.wal.completion_pickup.duration",
                "Time between disk work completing and the runtime observing its completion",
            ),
            wal_group_bytes: meter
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
            wal_sync_duration_ns: duration_histogram(
                &meter,
                "skiff.wal.sync.duration",
                "Time spent synchronizing WAL data and its published checkpoint",
            ),
            wal_history_page_loads: counter(
                &meter,
                "skiff.wal.history.page.loads",
                "WAL history page loads on cache misses",
                "{page}",
            ),
            wal_history_load_ns: counter(
                &meter,
                "skiff.wal.history.load.duration",
                "Time spent loading and decoding WAL history pages",
                "ns",
            ),
            local_log_index: index_gauge(
                &meter,
                "skiff.log.local.last.index",
                "Highest accepted local log index, including entries awaiting durability",
            ),
            hot_log_entries: meter
                .u64_gauge("skiff.log.hot.entries")
                .with_description("Local log entries in the hot tail, excluding the WAL read cache")
                .build(),
            local_durable_index: index_gauge(
                &meter,
                "skiff.log.local.durable.index",
                "Highest locally durable log index",
            ),
            peer_durable_match_index: index_gauge(
                &meter,
                "skiff.log.peer.durable_match_index",
                "Highest peer durable index known to this leader",
            ),
            commit_index: index_gauge(
                &meter,
                "skiff.log.commit.index",
                "Highest quorum-committed log index",
            ),
            apply_index: index_gauge(
                &meter,
                "skiff.log.apply.index",
                "Highest application-completed log index",
            ),
            applied_commands: meter
                .u64_gauge("skiff.application.applied.commands")
                .with_description(
                    "Number of user commands applied through the contiguous log prefix",
                )
                .with_unit("{command}")
                .build(),
            applied_command_bytes: meter
                .u64_gauge("skiff.application.applied.command_bytes")
                .with_description(
                    "Original user command bytes applied through the contiguous log prefix",
                )
                .with_unit("By")
                .build(),
            current_term: meter
                .u64_gauge("skiff.current.term")
                .with_description("Current consensus term")
                .with_unit("{term}")
                .build(),
            role: meter
                .u64_gauge("skiff.current.role")
                .with_description("Current role: follower=0, candidate=1, leader=2")
                .with_unit("{role}")
                .build(),
            outbound_datagrams: meter
                .u64_gauge("skiff.network.outbound.queued.datagrams")
                .with_description("Datagrams currently queued for transport")
                .with_unit("{datagram}")
                .build(),
            outbound_logical_deliveries: meter
                .u64_gauge("skiff.network.outbound.queued.logical_deliveries")
                .with_description("Logical peer deliveries represented by queued datagrams")
                .with_unit("{delivery}")
                .build(),
            outbound_bytes: meter
                .u64_gauge("skiff.network.outbound.queued.bytes")
                .with_description("Encoded bytes currently queued for transport")
                .with_unit("By")
                .build(),
            run_complete: meter
                .u64_gauge("skiff.run.complete")
                .with_description("One for clean shutdown and zero for incomplete shutdown")
                .with_unit("{run}")
                .build(),
            provider,
        };
        Ok(Self {
            inner: Some(Arc::new(inner)),
        })
    }

    pub(crate) fn messages_received(&self, count: usize) {
        if count != 0
            && let Some(inner) = &self.inner
        {
            inner.messages_received.add(as_u64(count), &[]);
        }
    }

    pub(crate) fn datagrams_sent(&self, datagrams: usize, logical_deliveries: usize, bytes: usize) {
        if let Some(inner) = &self.inner {
            inner.datagrams_sent.add(as_u64(datagrams), &[]);
            inner.frame_bytes_sent.add(as_u64(bytes), &[]);
            inner
                .logical_deliveries_sent
                .add(as_u64(logical_deliveries), &[]);
        }
    }

    pub(crate) fn multicast_bytes_sent(
        &self,
        live: usize,
        gap_repair: usize,
        replay: usize,
        udp_repair: usize,
        tcp_repair: usize,
    ) {
        if let Some(inner) = &self.inner {
            for (kind, bytes) in [
                ("live", live),
                ("gap_repair", gap_repair),
                ("replay", replay),
                ("udp_repair", udp_repair),
                ("tcp_repair", tcp_repair),
            ] {
                if bytes != 0 {
                    inner
                        .multicast_bytes_sent
                        .add(as_u64(bytes), &[KeyValue::new("kind", kind)]);
                }
            }
        }
    }

    pub(crate) fn paced_queue_drop(&self) {
        if let Some(inner) = &self.inner {
            inner.paced_queue_drops.add(1, &[]);
        }
    }

    pub(crate) fn priority_repairs_sent(&self, count: usize) {
        if let Some(inner) = &self.inner {
            inner.priority_repairs_sent.add(as_u64(count), &[]);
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

    pub(crate) fn paced_send_lateness(&self, lateness: Duration) {
        if let Some(inner) = &self.inner {
            inner
                .paced_send_lateness_ns
                .record(duration_ns(lateness), &[]);
        }
    }

    pub(crate) fn receive_storage_blocked(&self, reason: &'static str, elapsed: Duration) {
        if let Some(inner) = &self.inner {
            inner
                .receive_storage_blocked_ns
                .add(duration_ns(elapsed), &[KeyValue::new("reason", reason)]);
        }
    }

    pub(crate) fn malformed_datagram(&self) {
        if let Some(inner) = &self.inner {
            inner.malformed_datagrams.add(1, &[]);
        }
    }

    pub(crate) fn unauthenticated_datagram(&self) {
        if let Some(inner) = &self.inner {
            inner.unauthenticated_datagrams.add(1, &[]);
        }
    }

    pub(crate) fn proposals_admitted(&self, count: usize) {
        if count != 0
            && let Some(inner) = &self.inner
        {
            inner.proposals.add(as_u64(count), &[]);
        }
    }

    pub(crate) fn proposal_deferred(&self, reason: &'static str) {
        if let Some(inner) = &self.inner {
            inner
                .proposal_deferrals
                .add(1, &[KeyValue::new("reason", reason)]);
        }
    }

    pub(crate) fn wal_group_timing(
        &self,
        reason: &'static str,
        input_wait: Duration,
        collection: Duration,
        handoff: Duration,
        pickup: Duration,
    ) {
        if let Some(inner) = &self.inner {
            inner
                .wal_collection_ns
                .record(duration_ns(collection), &[KeyValue::new("reason", reason)]);
            inner.wal_input_wait_ns.record(duration_ns(input_wait), &[]);
            inner.wal_handoff_ns.record(duration_ns(handoff), &[]);
            inner.wal_pickup_ns.record(duration_ns(pickup), &[]);
        }
    }

    pub(crate) fn hard_state_persisted(&self, duration: Duration) {
        if let Some(inner) = &self.inner {
            inner
                .hard_state_duration_ns
                .record(duration_ns(duration), &[]);
        }
    }

    pub(crate) fn log_persisted(&self, duration: Duration, entries: u64, bytes: usize) {
        if let Some(inner) = &self.inner {
            inner.wal_groups.add(1, &[]);
            inner.wal_entries.add(entries, &[]);
            inner.wal_group_bytes.record(as_u64(bytes), &[]);
            inner
                .wal_group_duration_ns
                .record(duration_ns(duration), &[]);
        }
    }

    pub(crate) fn wal_checkpoint(&self, sync_ns: u64) {
        if let Some(inner) = &self.inner {
            inner.wal_sync_duration_ns.record(sync_ns, &[]);
        }
    }

    pub(crate) fn node_state(&self, node: &Node, applied_index: LogIndex) {
        if let Some(inner) = &self.inner {
            let ahead = node.take_beyond_reorder_horizon();
            if ahead != 0 {
                inner.beyond_reorder_horizon.add(ahead, &[]);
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

    pub(crate) fn command_progress(&self, commands: u64, bytes: u64) {
        if let Some(inner) = &self.inner {
            inner.applied_commands.record(commands, &[]);
            inner.applied_command_bytes.record(bytes, &[]);
        }
    }

    pub(crate) fn outbound_queue(&self, datagrams: usize, logical_deliveries: usize, bytes: usize) {
        if let Some(inner) = &self.inner {
            inner.outbound_datagrams.record(as_u64(datagrams), &[]);
            inner
                .outbound_logical_deliveries
                .record(as_u64(logical_deliveries), &[]);
            inner.outbound_bytes.record(as_u64(bytes), &[]);
        }
    }

    pub(crate) fn finish(&self, complete: bool) -> Result<(), String> {
        if let Some(inner) = &self.inner {
            inner.run_complete.record(u64::from(complete), &[]);
            inner
                .provider
                .shutdown()
                .map_err(|error| format!("flush OTLP metrics: {error}"))?;
        }
        Ok(())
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

fn export_configured() -> bool {
    env::var_os("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT").is_some()
        || env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_some()
}

fn export_interval() -> Duration {
    env::var("OTEL_METRIC_EXPORT_INTERVAL")
        .ok()
        .and_then(|value| value.parse::<std::num::NonZeroU64>().ok())
        .map_or(EXPORT_INTERVAL, |millis| {
            Duration::from_millis(millis.get())
        })
}
