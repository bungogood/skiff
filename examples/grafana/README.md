# Skiff dashboards for Grafana

Use the Grafana and Prometheus already included in LGTM. The dashboards
query Skiff's existing OTLP metrics; they do not require a sidecar or a
dashboard plugin.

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
port 4318 on an address the voters can reach. Point each voter at that
same OTLP endpoint and set the same namespace for the cluster:

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://lgtm-host:4318
export OTEL_RESOURCE_ATTRIBUTES=service.namespace=skiff-rk1
```

Skiff sets `service.instance.id` from the voter ID, so Prometheus shows,
for example, `job="skiff-rk1/skiff-node"` and `instance="2"`.

Start on **Raft progress**: compare committed-but-unaccepted entries with
accepted-but-undurable entries, and check **Voter sample age** before
interpreting a flat line. Then use **WAL and transport** to correlate
that interval with sync latency, group fill, and outbound queue age.
The sender drop panel counts Skiff's paced queue drops; it does not show
kernel UDP receive-buffer drops.
