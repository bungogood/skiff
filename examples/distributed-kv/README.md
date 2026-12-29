# Distributed key-value store

A small RESP2 application built on Skiff's public Rust API. Each process owns
its network listener and its in-memory map; Skiff keeps the three voters in
agreement and persists their logs. No Redis server is needed.

## Run three voters

From the repository root in Bash, with Rust and `redis-cli` installed and at least
3 GiB free for the WALs:

```sh
cargo build --locked -p distributed-kv
demo=$(mktemp -d)
cp examples/distributed-kv/node-*.toml "$demo/"
for i in 1 2 3; do
  target/debug/distributed-kv -c "$demo/node-$i.toml" --init
done
pids=
for i in 1 2 3; do
  target/debug/distributed-kv \
    -c "$demo/node-$i.toml" -l "127.0.0.1:$((6400+i))" &
  pids="$pids $!"
done
redis-cli -p 6401
```

Try `PING`, `SET color blue`, `GET color`, and `DEL color`. If you get
`TRYAGAIN`, wait for the election or connect to the indicated voter at
`6401`, `6402`, or `6403`. `GET` also goes through Raft so an isolated former
leader cannot serve a stale value. Exit `redis-cli` and run `kill $pids`
to stop the processes. Reuse the same configs to replay their state on
restart, skipping `--init`. Use fresh directories for older development
builds or for a clean run.

`SAVE` saves the contacted voter's local applied state, on the leader or a
follower. Wait for `OK` before testing a restart. The KV map shares an
immutable root with a background writer, and Skiff restores the image
before replaying the committed suffix. `SAVE` waits on the Redis connection;
the voter continues to process Raft traffic during image serialization.
The example configs retain the full WAL. To enable segment reclamation and
automatic follower installation, configure [snapshot transfer](../../docs/SNAPSHOTS.md)
on all voters.

## See the metrics

Optionally start the included [Grafana stack](../grafana/README.md) and set
these variables **before** starting the three voters:

```sh
docker compose -f examples/grafana/compose.yaml up -d
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_METRIC_EXPORT_INTERVAL=1000
```

Open [Raft progress](http://127.0.0.1:3000/d/skiff-raft-progress) and select
the `distributed-kv` job. Each voter exports Skiff's Raft and WAL metrics
through the same OpenTelemetry provider as these application metrics:

| Metric | What it measures |
| --- | --- |
| `skiff.kv.applied.operations` | Applied `SET`, `GET`, and `DEL` operations per voter, including replay. The `command` attribute identifies the operation. |
| `skiff.kv.keys` | Keys in the voter's applied state. |

`PING` is local and does not count as an applied operation. Without an
OTLP endpoint configured, the demo does not start an exporter.

## Adapt it to your application

Start with [src/kv.rs](src/kv.rs) for the replicated command format,
deterministic apply, and typed reply. [src/main.rs](src/main.rs) translates
between that interface and RESP. `Voter::bootstrap` creates storage once.
The example reopens it with `Voter::start_with_snapshots`. Its state machine
also implements `SnapshotStateMachine` for capture and restore.
`Client::execute` returns the typed reply after commit and local apply; if
the outcome is unknown, retry only if the operation is safe to repeat.

For a file-sharing service, the same pattern can replicate operations such
as publishing a file reference or changing its permissions. Keep the file
transfer in the application. Encode the decisions that must agree across
voters, and make `apply` depend only on the encoded command and replicated
state, so recovery replay makes the same decisions.
