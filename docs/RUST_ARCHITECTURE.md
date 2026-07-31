# Rust Architecture

Skiff is a Rust implementation with deterministic consensus logic and
replaceable storage and transport implementations.

## Goals

- Keep consensus state deterministic and independent of sockets, threads, wall
  clocks, and filesystems.
- Sustain approximately 1 Gbit/s multicast replication on the RK1 cluster.
- Never acknowledge replication beyond a locally durable contiguous WAL prefix.
- Bound memory, files, recovery work, and backpressure explicitly.
- Test protocol behavior deterministically before using real network or storage.

## Workspace

```text
crates/skiff-core  Pure replication state and effects
crates/skiff-storage  Memory storage and checksummed segmented WAL
crates/skiff-transport Protocol codec, TCP, UDP, multicast, and simulation
crates/skiff-node  Runtime composition and static-leader integration gate
```

`skiff-core` consumes explicit events and returns effects. Tests decide when a
message arrives and when storage becomes durable. The core has no async runtime
or operating-system dependency.

`skiff-storage` defines log and hard-state capabilities. `MemoryStorage` supports
portable deterministic tests. `SegmentedWal` reports a durable contiguous index
only after a two-phase checkpoint: record bytes complete `fdatasync`, then the
alternate durable-header generation completes a second `fdatasync`.

`skiff-transport` owns both protocol framing and delivery. It defines the bounded
MTU-1500 datagram, validates protocol identity, lengths, fields, and CRC32C, and
provides framed TCP, portable UDP/multicast, deterministic simulation, and Linux
batched datagram primitives. The portable path runs on macOS and Linux; Linux
batching and CPU affinity remain optional platform optimizations.

`skiff-node` currently supplies the first integration gate: a static leader
persists locally while multicasting to one or two followers. Each follower feeds
decoded appends through `skiff-core` to a bounded WAL worker and emits cumulative
unicast acknowledgements only from durable-completion events. With two followers,
the leader validates and tracks each peer independently and commits the highest
current-term index held by a durable voter majority. Subsequent appends propagate
that commit index, and a terminal retransmission propagates the final commit.
This is a fixed-leader benchmark gate, not complete Raft.

The second voter is configured with `--second-follower-id` and
`--second-follower-ip`; omitting both preserves the two-node benchmark. The two
options must appear together, and all voter IDs and follower IPs must be unique.

The follower reports a detected sequence gap with a coalesced, checksummed
`RepairRequest` carrying the exact missing index and its separate durable index.
The leader validates the request against peer identity, source, term, and its
highest sent index before retransmitting that entry. Durable lag never triggers
repair and received progress never advances commit. The static benchmark can
regenerate an entry because every command is identical; production catch-up
must read the actual entry from the WAL and send it peer-to-peer rather than
multicasting repairs.

## Telemetry

`skiff-node` exports bounded OTLP metrics when either
`OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` or `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
Export uses OTLP/HTTP protobuf from a background SDK thread every five seconds;
short runs explicitly flush at completion. With neither variable set, telemetry
is a no-op. These are push-based metrics: Prometheus stores the Collector's
forwarded samples and does not scrape `skiff-node`. For the cluster LGTM
collector:

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://10.43.109.52:4318
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
```

Use `http://lgtm.telemetry.svc.cluster.local:4318` instead when running inside
the Kubernetes cluster. The collector currently has no node-local listener, so
`127.0.0.1:4318` is not a valid endpoint.

Grafana is available at `http://grafana.turing.local` or through the fallback
NodePort at `http://192.168.1.165:30030`. The provisioned dashboard is **Skiff
Static Durable Replication** (`skiff-static-durable`). Its source of truth is
`cluster/turing/k8s/observability/dashboards/skiff-overview.json`.

Metrics cover sent or accepted entries, malformed packets, sequence gaps,
repairs, pacing lateness and resynchronization, WAL groups and duration, WAL
in-flight work, retained/reordered data, durable prefixes, commit index, and run
completion. Role and node ID are resource attributes rather than per-record
labels. Instrumentation records once per send batch, receive batch, or WAL
group; it deliberately emits no per-packet logs or spans.

## Segmented WAL

The production default is a 1 GiB segment. Segment files are physically
preallocated with `posix_fallocate` on Linux. At 75% usage, a background worker
preallocates the next `.prep` segment so allocation is normally outside the
rollover path.

Each committed segment contains:

```text
4 KiB header region
  two checksummed generation slots
  segment ID, first index, capacity
  durable index and durable byte offset

aligned records
  format magic and bounded total length
  log index and term
  command length and bytes
  CRC32C
  commit magic and repeated log index
```

The record flush completes before publishing its alternate header slot, so a
valid newer generation cannot reference record bytes from an interrupted first
phase. Recovery selects the newest valid generation, validates every record
through its durable offset, and ignores bytes beyond it. Corruption inside the
durable prefix is fatal rather than silently truncating acknowledged state.

The WAL holds a nonblocking exclusive lock on `writer.lock` for its lifetime.
Storage errors after writing begins poison that instance; callers must stop and
restart through recovery rather than continue from ambiguous partial progress.

The next segment is activated by writing and synchronizing its initial header,
renaming `.prep` to `.wal`, and synchronizing the directory. Rotation first
synchronizes the completed segment.

## Persistent Hard State

`skiff-storage` provides `HardStateStore` for the Raft `current_term` and
`voted_for` fields. It deliberately uses explicit byte encoding rather than an
mmapped Rust struct. The fixed 8 KiB `hard-state` file contains two checksummed
4 KiB copies with format versions and monotonically increasing generations.

Each update writes the inactive copy with `pwrite`, calls `fdatasync`, writes the
same generation to the second copy, and calls `fdatasync` again before returning.
Publishing both copies prevents corruption of one post-sync slot from reverting
the node to an older term or vote. Recovery accepts a complete newer first copy
after a crash interrupted the second publication, ignores a torn first copy,
and fails if neither copy is valid or equal generations disagree.

Initial creation writes and synchronizes both copies in `hard-state.prep`, then
renames it and synchronizes the directory. A separate `hard-state.lock` prevents
multiple hard-state writers while allowing the same node to hold the segmented
WAL's `writer.lock`. Storage failures poison the open store until restart and
recovery. Terms cannot regress; a vote cannot change or be cleared within its
term, while entering a higher term can atomically clear or replace the vote.
Historical RK1 hardware results are retained in the `barge` repository; fleet
p99 was at most 2.11 ms for the complete two-`fdatasync` transition.

## Elections

`skiff-core::Election` is a deterministic election state machine with explicit
election timeout, heartbeat timeout, message, and hard-state completion events.
It emits persistence, send, and timer-reset effects. A campaign persists the new
term and self-vote before sending `RequestVote`; a granted vote is persisted
before its response; and a higher term is persisted before stepping down or
accepting its leader. Candidate logs are compared lexicographically by last term
and index. Votes are deduplicated against the fixed voter set, and a majority
promotes a candidate to leader and starts heartbeats.

`skiff-transport` provides checksummed `RequestVote`, `VoteResponse`, and `Heartbeat`
datagrams. The `skiff-node election` hardware gate binds each node to a unicast
address and accepts a message only when its packet sender and UDP source both
match a configured `--peer ID@IP:PORT`. Election deadlines are randomized per
node and generation within configured bounds. Every persistence effect is
completed synchronously through `HardStateStore` before dependent packets are
sent.

The hardware gate elected node 1 in term 1, re-elected node 2 in term 2 with node
1 offline, converged deliberately divergent persisted terms, and made a stale
node durably adopt term 4 and follow the active leader. Historical results are
retained in the `barge` repository.

## Current Correctness Boundary

The Rust core currently implements deterministic follower append, durability,
acknowledgement, and ordered application behavior. `LeaderProgress` tracks a
fixed voter set, rejects stale-term and unknown-voter progress, selects a durable
majority index, and enforces Raft's current-term commit rule. Conflicting retained
entries are rejected because durable suffix truncation is not implemented yet.
This is deliberately safer than claiming incomplete conflict repair.

It is not complete Raft. The election gate is not yet joined to multicast append
and quorum commit in one dynamic-role service. Leader state-machine application,
safe conflict repair, snapshots, and crash/restart state-machine replay also
remain required before fault-tolerance claims.

## Next Slices

1. Replace the benchmark's exact-index multicast repair with peer-specific
   unicast or TCP catch-up backed by actual WAL entries.
2. Build the complete node harness on the deterministic transport and memory
   storage to cover partitions, delay, duplication, crashes, and restarts.
3. Join elections to dynamic-role append/commit processing and complete Raft
   conflict rules.
4. Add checksummed snapshots and whole-segment compaction.
