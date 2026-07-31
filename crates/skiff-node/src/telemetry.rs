use std::env;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Gauge, Histogram, MeterProvider as _};
use opentelemetry_otlp::{MetricExporter, Protocol, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{Aggregation, PeriodicReader, SdkMeterProvider, Stream};

const EXPORT_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Clone, Default)]
pub struct Telemetry {
    inner: Option<Arc<Instruments>>,
}

struct Instruments {
    provider: SdkMeterProvider,
    network_entries: Counter<u64>,
    network_malformed: Counter<u64>,
    network_gaps: Counter<u64>,
    repair_sends: Counter<u64>,
    pacing_resyncs: Counter<u64>,
    wal_groups: Counter<u64>,
    wal_entries: Counter<u64>,
    pacing_lateness_ns: Histogram<u64>,
    wal_group_duration_ns: Histogram<u64>,
    sent_index: Gauge<u64>,
    local_durable_index: Gauge<u64>,
    peer_durable_index: Gauge<u64>,
    commit_index: Gauge<u64>,
    reorder_entries: Gauge<u64>,
    retained_log_bytes: Gauge<u64>,
    wal_groups_inflight: Gauge<u64>,
    wal_durable_index: Gauge<u64>,
    run_complete: Gauge<u64>,
}

impl Telemetry {
    #[allow(clippy::too_many_lines)]
    pub fn from_env(role: &'static str, node_id: u32) -> Result<Self, String> {
        if !export_configured() {
            return Ok(Self::default());
        }
        let exporter = MetricExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .build()
            .map_err(|error| format!("build OTLP metrics exporter: {error}"))?;
        let reader = PeriodicReader::builder(exporter)
            .with_interval(EXPORT_INTERVAL)
            .build();
        let resource = Resource::builder()
            .with_service_name("skiff-node")
            .with_attributes([
                KeyValue::new("service.instance.id", format!("{role}-{node_id}")),
                KeyValue::new("skiff.role", role),
                KeyValue::new("skiff.node.id", i64::from(node_id)),
            ])
            .build();
        let provider = SdkMeterProvider::builder()
            .with_reader(reader)
            .with_resource(resource)
            .with_view(|instrument| {
                let boundaries = match instrument.name() {
                    "skiff.pacing.lateness" => vec![
                        1_000.0,
                        2_000.0,
                        5_000.0,
                        10_000.0,
                        20_000.0,
                        50_000.0,
                        100_000.0,
                        200_000.0,
                        500_000.0,
                        1_000_000.0,
                        2_000_000.0,
                        5_000_000.0,
                        10_000_000.0,
                    ],
                    "skiff.wal.group.duration" => vec![
                        100_000.0,
                        250_000.0,
                        500_000.0,
                        1_000_000.0,
                        1_500_000.0,
                        2_000_000.0,
                        3_000_000.0,
                        5_000_000.0,
                        7_500_000.0,
                        10_000_000.0,
                        20_000_000.0,
                        50_000_000.0,
                        100_000_000.0,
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
            network_entries: meter
                .u64_counter("skiff.network.entries")
                .with_description("Append entries sent or accepted")
                .with_unit("{entry}")
                .build(),
            network_malformed: meter
                .u64_counter("skiff.network.malformed")
                .with_description("Rejected or malformed datagrams")
                .with_unit("{packet}")
                .build(),
            network_gaps: meter
                .u64_counter("skiff.network.gaps")
                .with_description("Append sequence gaps observed by a follower")
                .with_unit("{gap}")
                .build(),
            repair_sends: meter
                .u64_counter("skiff.network.repair.sends")
                .with_description("Experimental repair datagrams sent")
                .with_unit("{packet}")
                .build(),
            pacing_resyncs: meter
                .u64_counter("skiff.pacing.resyncs")
                .with_description("Sender pacing deadline resynchronizations")
                .with_unit("{resync}")
                .build(),
            wal_groups: meter
                .u64_counter("skiff.wal.groups")
                .with_description("Durably completed WAL groups")
                .with_unit("{group}")
                .build(),
            wal_entries: meter
                .u64_counter("skiff.wal.entries")
                .with_description("Entries durably completed by the WAL worker")
                .with_unit("{entry}")
                .build(),
            pacing_lateness_ns: meter
                .u64_histogram("skiff.pacing.lateness")
                .with_description("Sender wake-up lateness against its pacing deadline")
                .with_unit("ns")
                .build(),
            wal_group_duration_ns: meter
                .u64_histogram("skiff.wal.group.duration")
                .with_description("WAL append and durable checkpoint duration per group")
                .with_unit("ns")
                .build(),
            sent_index: gauge(
                &meter,
                "skiff.log.sent.index",
                "Highest multicast log index sent",
            ),
            local_durable_index: gauge(
                &meter,
                "skiff.log.local.durable.index",
                "Highest locally durable log index",
            ),
            peer_durable_index: gauge(
                &meter,
                "skiff.log.peer.durable.index",
                "Highest peer durable index observed by the leader",
            ),
            commit_index: gauge(
                &meter,
                "skiff.log.commit.index",
                "Highest quorum-committed log index",
            ),
            reorder_entries: gauge(
                &meter,
                "skiff.network.reorder.entries",
                "Entries currently retained in the reorder window",
            ),
            retained_log_bytes: meter
                .u64_gauge("skiff.log.retained.bytes")
                .with_description("Command bytes retained by the follower core")
                .with_unit("By")
                .build(),
            wal_groups_inflight: gauge(
                &meter,
                "skiff.wal.groups.inflight",
                "WAL groups queued or being persisted",
            ),
            wal_durable_index: gauge(
                &meter,
                "skiff.wal.durable.index",
                "Highest index completed by the WAL worker",
            ),
            run_complete: gauge(
                &meter,
                "skiff.run.complete",
                "One when the node exited without a locally detected incomplete stream",
            ),
            provider,
        };
        Ok(Self {
            inner: Some(Arc::new(inner)),
        })
    }

    pub fn pacing_batch(&self, entries: u64, sent_index: u64, lateness_ns: u64, resync: bool) {
        if let Some(inner) = &self.inner {
            inner.network_entries.add(entries, &[]);
            inner.sent_index.record(sent_index, &[]);
            inner.pacing_lateness_ns.record(lateness_ns, &[]);
            if resync {
                inner.pacing_resyncs.add(1, &[]);
            }
        }
    }

    pub fn repair_sent(&self) {
        if let Some(inner) = &self.inner {
            inner.repair_sends.add(1, &[]);
        }
    }

    pub fn leader_progress(&self, local_durable: u64, peer_durable: u64, commit: u64) {
        if let Some(inner) = &self.inner {
            inner.local_durable_index.record(local_durable, &[]);
            inner.peer_durable_index.record(peer_durable, &[]);
            inner.commit_index.record(commit, &[]);
        }
    }

    pub fn local_durable(&self, durable_index: u64) {
        if let Some(inner) = &self.inner {
            inner.local_durable_index.record(durable_index, &[]);
        }
    }

    pub fn peer_durable(&self, durable_index: u64) {
        if let Some(inner) = &self.inner {
            inner.peer_durable_index.record(durable_index, &[]);
        }
    }

    pub fn follower_batch(
        &self,
        accepted: u64,
        malformed: u64,
        gaps: u64,
        reorder_entries: usize,
        retained_log_bytes: usize,
    ) {
        if let Some(inner) = &self.inner {
            inner.network_entries.add(accepted, &[]);
            inner.network_malformed.add(malformed, &[]);
            inner.network_gaps.add(gaps, &[]);
            inner
                .reorder_entries
                .record(u64::try_from(reorder_entries).unwrap_or(u64::MAX), &[]);
            inner
                .retained_log_bytes
                .record(u64::try_from(retained_log_bytes).unwrap_or(u64::MAX), &[]);
        }
    }

    pub fn wal_group_completed(&self, entries: u64, duration_ns: u64, durable_index: u64) {
        if let Some(inner) = &self.inner {
            inner.wal_groups.add(1, &[]);
            inner.wal_entries.add(entries, &[]);
            inner.wal_group_duration_ns.record(duration_ns, &[]);
            inner.wal_durable_index.record(durable_index, &[]);
        }
    }

    pub fn wal_inflight(&self, groups: u64) {
        if let Some(inner) = &self.inner {
            inner.wal_groups_inflight.record(groups, &[]);
        }
    }

    pub fn finish(&self, complete: bool) -> Result<(), String> {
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

fn gauge(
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

fn export_configured() -> bool {
    env::var_os("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT").is_some()
        || env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_some()
}
