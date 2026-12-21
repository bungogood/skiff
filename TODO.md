# Skiff roadmap

Keep one deterministic, `no_std` consensus core. The runtime owns storage,
transport, timers, and application execution. Compare performance changes
under the same quorum and durability rules.

## Storage and replication

- [x] Tag log writes and completions with their revision so stale completions
  cannot certify different entries at the same index. Report local proposal
  admission explicitly so the runtime can retain commands during barriers.
- [x] Run a single writer on a bounded queue. Keep local proposals queued when
  the writer is full or core is waiting on a barrier. Carry typed storage
  failures through the worker and stop before sending dependent replies.
- [x] Batch consecutive queued appends and report one cumulative durable index
  per sync. Test delayed completions, queue saturation, and failed syncs.
- [x] Coalesce ready follower ACKs within one leader and term without
  acknowledging beyond the matched durable prefix.
- [ ] Test writer ordering across leader changes and replacement during catch-up.
- [x] Pipeline replication with a bounded per-peer window. Track sent
  positions separately from confirmed matches, and test that loss and reordering
  cannot either strand a follower or turn a retry into durability evidence.
- [ ] Benchmark unicast versus multicast and synchronous versus batched writes
  on the RK1s. Measure commit latency, throughput, datagrams, syncs, and queue
  depth under equivalent durability settings.
- [ ] Prototype a shared immutable wire/WAL entry record. Compare direct record
  writes against the current single-copy WAL encoder, including recovery and
  suffix replacement.

## Correctness and usability

- [ ] Connect the Lean append-response and WAL publication models to the
  enclosing Rust transitions. Cover term/vote persistence, WAL rotation, and
  interrupted suffix replacement, then use the resulting durable ACK facts
  to prove leader quorum commit.
- [ ] Extend deterministic fault schedules beyond the existing scenarios,
  including a four-voter cluster and losing a reply around a crash.
- [ ] Define a real application state machine and its recovery contract:
  durable applied progress or replay with idempotent effects. Keep application
  work out of the network loop when it becomes expensive.
- [ ] Add snapshots and log compaction. Handle membership changes separately.
- [ ] Validate constructible messages against codec limits at the input
  boundary. Document the trusted-network assumption: source endpoint checks
  are in place; peer authentication is not.
- [ ] Keep consensus transition rules in core and defensive checks at
  storage entry points. Narrow the public storage API around `FileStorage`
  while retaining memory and fault-injection backends for tests.
- [ ] Read retry and catch-up entries from storage when the runtime starts
  evicting in-memory log entries.
- [ ] Automate formatting, strict Clippy, workspace tests, Lean verification,
  and AArch64 Linux builds. Keep macOS as the portable baseline.
- [ ] Add a concise root README describing what runs today and the scope of the
  Lean proofs.

## Later, guided by benchmarks

- [ ] Reuse receive buffers and reduce WAL/codec copies. Keep platform-specific
  batching and CPU affinity private to the runtime and adapters.
- [ ] Evaluate Mio readiness polling for sockets, timers, and storage wakeups
  against the current 1 ms polling loop. Measure idle CPU and ACK tail latency.
- [ ] Compare TCP with the same core and durability rules.
- [ ] Evaluate MoldUDP64-style packet batching, sequence numbers, and gap
  repair for UDP transport while preserving Raft's durable acknowledgments.
- [ ] Profile segment rotation, allocation rates, and durable/commit/apply lag.
  Evaluate a fixed-width WAL index and LZ4 if those measurements justify them.

## Working baseline

- [x] One `Node::step(Event)` and `Node::recover`, with private role state and
  one shared RPC model. Empty appends are heartbeats.
- [x] Explicit durable append ACKs and application completions. An apply
  request does not advance the applied index.
- [x] Shared memory and file storage interface; preallocated WAL segments,
  alternating published headers, redundant term/vote records, and durable
  replacement of conflicting uncommitted suffixes.
- [x] TOML-only node configuration, UDP unicast and multicast profiles,
  peer-specific control/retries, and OTLP runtime metrics.
- [x] Deterministic runtime, codec, and storage fault tests for election,
  replication, conflicting-suffix repair, recovery, and application failure.
- [x] Lean checks for selected Rust recovery, follower commit, and
  append-response functions, plus an abstract WAL publication proof. See the
  [verification scope](docs/RUST_ARCHITECTURE.md#lean-verification).
