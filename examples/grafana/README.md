# Skiff dashboards for Grafana

Use the Grafana and Prometheus already included in LGTM. The dashboards
query Skiff's OpenTelemetry metrics. The embedding application configures
its exporter and passes its meter provider to `NodeConfig::with_meter_provider`.
The [distributed KV example](../distributed-kv/README.md#see-the-metrics)
includes this setup and two application metrics.

### Metric boundaries

| Question | Instrument and aggregation |
| --- | --- |
| How much user work applied? | `skiff.application.applied.command_bytes` and `.commands` are cumulative counters per process, including recovery replay. Use `rate()` per voter; never sum replicated user work. |
| How long did quorum commit take? | `skiff.proposal.commit.duration` times a locally admitted proposal until the same leader observes a durable quorum. It excludes client queueing, apply and replies. A proposal can be omitted if leadership changes or a new proposal replaces its timing after a timeout. |
| Where is a voter behind? | Accepted, durable, commit and apply indexes are gauges in Raft entries. Role freshness uses the value of `skiff.node.snapshot.time`, not the collector's sample timestamp. The 15 s dashboard cutoff assumes timely exports and synchronized host clocks. |
| Where are the bytes going? | Transport handoff counts encoded frames, with separate multicast traffic classes. It excludes outer headers and retransmits, and transports can discard frames after handoff. WAL group bytes count encoded records, excluding filesystem and device overhead. |
| Where does backpressure occur? | `skiff.queue.charge` uses the runtime's admission accounting: outbound charges payload and metadata per destination; WAL charges records until the reactor takes the completion. Outbound age measures delay to handoff. WAL phase histograms separate collection, durable work, and completion pickup. Checkpoint time is part of append-group time; don't add the percentiles. |
| Was traffic rejected? | Track paced queue drops, malformed frames, rejected append payloads, unknown source endpoints and entries beyond the reorder horizon separately. Sender and receiver counters do not establish link loss. A missing series or baseline is unknown. |
| Did the run finish? | Recent Runs shows exits of observed voters. Use local final results and the expected voter set to verify full workload apply; an OTLP export is not the completion record. |

Use cumulative counters for completed work, gauges for instantaneous
state, and histograms for timings with a defined observation boundary.
Keep labels bounded to traffic class, reason, or configured peer IDs.
With LGTM, OTLP flows through the Collector to Prometheus's OTLP
receiver. Queries use the translated suffixes (`_total`, `_seconds`,
`_bucket`); check those names and the resulting `job`/`instance` labels
when changing the backend or Collector config. Resource attributes are
not necessarily labels on every series. Use unique `service.namespace`
values for measurements and bound retention when generating many runs.

Use the WAL size histogram's observation count for groups/s, and
proposal deferrals by reason to distinguish WAL admission pressure from
Raft retry or step-down. The hot-log and cold-history metrics help diagnose
catch-up and recovery. Cold-history totals can include startup reads. Treat
peer-match samples as leader-only diagnostics: the last exported sample
can survive a step-down, so gate queries on fresh leader role.

For telemetry overhead measurements, interleave the same workload with
OTLP disabled, the normal export interval, and a short diagnostic
interval. Compare user bytes/s, CPU and drain. Keep local completion
records independent of exports in each run.

| Dashboard | Use it to answer |
| --- | --- |
| [Recent runs](skiff-recent-runs.json) | When did a run happen, did it shut down cleanly, and how far did its slowest voter get? Click a run to open its Raft charts. |
| [Raft progress](skiff-raft-progress.json) | Is a voter behind in replication, local durability, commit propagation, or apply? |
| [WAL and transport](skiff-wal-transport.json) | Are WAL groups filling? Is sync, pacing, or the outbound queue adding pressure? |

Start the local LGTM container from the repository root:

```sh
docker compose -f examples/grafana/compose.yaml up -d
```

Grafana is at `http://127.0.0.1:3000`. Compose provisions the dashboards
in the **Skiff** folder and keeps LGTM data in a named volume. If you
already run LGTM, use **Dashboards → New → Import** and upload the
JSON files instead.

Open [Recent runs](http://127.0.0.1:3000/d/skiff-recent-runs) and select
LGTM's Prometheus in **Metrics source**. The table shows the six most
recent hours by default. Use Grafana's time picker for older runs or
filter the **Run / cluster** column to find a particular job. Reuse a
namespace only for a continuously running cluster; use a different
namespace for each benchmark so the runs appear as separate rows.
The detailed dashboard links carry the selected source, cluster, and time
range across. Set **Rate window** to `1s` or `5s` for short experiments
with 100 ms exports; use a wider window for normal 5-second exports.

For several hosts, set `SKIFF_OTLP_BIND` when starting Compose to bind
port 4318 on an address the applications can reach. Configure their OTLP
exporters for the same endpoint and set the same namespace for the cluster:

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://lgtm-host:4318
export OTEL_RESOURCE_ATTRIBUTES=service.namespace=skiff-rk1
```

For one voter per process, set `service.instance.id` to the voter ID on
the application's OpenTelemetry resource. The library also includes the
voter ID in the instrumentation scope.

Start on **Raft progress** with **Quorum commit latency**. Compare
committed-but-unaccepted entries with accepted-but-undurable entries,
then use **WAL and transport** to correlate slow commits with sync latency,
group fill, and outbound queue age.
The sender drop panel counts Skiff's paced queue drops; it does not show
kernel UDP receive-buffer drops.
