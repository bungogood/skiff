# Skiff roadmap

Keep one deterministic, `no_std` consensus core. The runtime owns storage,
transport, timers, and application execution. Compare performance changes
under the same quorum and durability rules.

## Review fixes, in order

- [x] Validate the selected WAL checkpoint before stabilizing it. Rejected
  Raft recovery must leave the checkpoint bytes unchanged.
- [x] Reject decreasing entry terms in both recovery paths. Check the
  invariant in the extracted scan proof and in public recovery tests.
- [x] Make the main Lean results importable and check their axiom dependencies
  from a separate module. Label extracted contracts and abstract models.
- [ ] Pin and verify the extraction tools in CI. Automate mutations that
  exercise callers as well as predicates.
- [x] Keep deferred matches scoped to the leader, term, and log revision that
  established them. Check the Rust completion and ACK guards in Lean.
- [ ] Connect Rust append acceptance and WAL publication to exact prefix
  evidence. Construct a certificate from the leader's actual quorum selection,
  then prove election preservation.
- [ ] Verify the DTLS admission call sites, session transitions, and
  classifier-to-decoder agreement rather than just the Boolean predicates.
- [ ] Measure timer delay and lock hold times under cold WAL repair. Make
  history reads and failures explicit at the core boundary.
- [ ] Make outbound capacity handling consistent across transports. Measure
  queued, consumed, dropped, and transmitted work separately.
- [ ] Test crash boundaries around publication, rotation, and truncation on
  Linux storage fault fixtures. Document what the checkpoint slots and
  filesystem syncs actually guarantee.

## Next: repair and backpressure

- [x] Model MoldUDP-style receipt hints, durable ACKs, and repair deadlines
  separately from consensus in [`ReceiptRepair.lean`](verification/ReceiptRepair.lean).
- [x] Send cumulative volatile receipts and use them to skip a received
  prefix for one retry tick. Check the Rust watermark and retry calculations
  in Lean and keep durable ACKs as the only evidence of follower durability.
- [x] Probe a fully received window for lost durable ACKs and make receipts
  part of wire v3 after comparing replication traffic and latency on loopback.
- [ ] Measure receipt traffic and repair on the RK1s under sustained load and
  with a slow follower.
- [x] Send the live tip once over multicast with a fixed commit-based window
  and keep peer repair on unicast.
- [x] Retain a bounded out-of-order tail and resume it through the normal
  append path once a repair fills the gap.
- [x] Request the exact gap ahead of buffered entries and serve it with bounded
  unicast repair. Retain heartbeat fallback for losses the follower cannot
  report or repair traffic that never arrives.
- [x] Multicast all log data in multicast mode, including repair ranges and
  heartbeat replay. Union overlapping repairs and support a second group and
  interface. Compare physical send counts against UDP unicast with nine voters.
- [ ] Advertise the live sent position independently of the commit watermark
  so a follower can request a missing final entry without waiting for replay.
- [ ] Reduce whole-window retries when targeted repair is in flight. Carry
  explicit receiver incarnation if hints need to survive beyond one retry
  tick. Coalesce replies without losing recovery from a dropped ACK.
- [x] Report multicast live, targeted repair, and periodic replay bytes
  separately at UDP handoff.
- [ ] Measure repair queue age separately and test a bounded repair budget
  under isolated loss and loss shared by the quorum. Verify repair cannot
  crowd out live data or starve a follower needed to commit.
- [x] Test that loss of the live multicast group still allows commit
  through the separate repair multicast group.
- [ ] Add a bounded explicit unicast fallback for loss of both multicast
  groups when point-to-point connectivity is still available.
- [ ] Keep higher-term traffic, votes, and ACKs moving under WAL and send
  backpressure. Bound work per turn, reserve control capacity, and make a
  full outbound queue nonfatal. Make deferred replication retryable and
  retire stale queued sends after a term change.
- [x] Bound admitted-but-uncommitted work by entries and bytes.
- [ ] Report admitted, committed, and applied work at timed shutdown.
- [ ] Add a current-term no-op on leadership acquisition so an idle cluster can
  relearn commit progress after restart. Test idle restart and writer ordering
  across leader changes and suffix replacement.

## Measure before optimizing further

- [ ] Split traffic metrics into new appends, retries, durable ACKs,
  rejections, and heartbeats. Track actual UDP bytes, syscall counts,
  socket drops, per-peer lag, queue age, and time at capacity.
- [ ] On the RK1s, measure raw UDP, the core/codec without disk, and durable WAL
  independently. Then compare unicast and multicast at equal offered load and
  durability. Report committed goodput and p50/p99 from scheduled arrival and
  leader admission, alongside backlog, actual WAL group sizes, and syncs.
  Keep the local burst as a regression case, not a steady-state capacity test.
- [ ] Reuse receive and send scratch buffers. Avoid pinning an MTU-sized
  allocation for a short command; compare compact ownership against copying.
  Flush outbound once per bounded turn and compare portable UDP with Linux
  `recvmmsg`/`sendmmsg` at the same packet rate.
- [ ] Compare socket and writer readiness with 1 ms polling. The low-load
  Chicago trace put roughly 1 ms in storage-channel sleeps spanning UDP
  arrivals. Measure idle CPU, timer lateness, and ACK tail latency.
- [ ] Evaluate syncing a lone append immediately while collecting queued writes
  up to the existing byte and time limits under load. Confirm mixed-load
  latency and throughput with all voters applying the full workload.
- [ ] Skip clean WAL checkpoints, use positional writes, and profile sequential
  recovery reads and rotation separately from the ordinary append path.

## Storage and replication baseline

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
- [x] Pipeline replication with a bounded per-peer window. Track sent
  positions separately from confirmed matches. Test recovery of a lost
  middle append and rejection of ACKs beyond the sent range.
- [x] Publish ordinary WAL batches with one sync and validate the checkpoint
  against its records on recovery. Require fresh data directories for the new
  format; test torn batches and stale suffix bytes.
- [x] Sync recovered term/vote state before using it. Reject an initialized
  directory missing its hard-state file.

## Correctness and usability

- [ ] Connect the Lean append-response and WAL publication models to the
  enclosing Rust transitions. Cover term/vote persistence, WAL rotation, and
  interrupted suffix replacement, then use the resulting durable ACK facts
  to prove leader quorum commit.
- [ ] Extend deterministic fault schedules beyond the existing scenarios,
  including a four-voter cluster and losing a reply around a crash.
- [ ] Define a real application state machine and its recovery contract:
  durable applied progress or replay with idempotent effects. Make apply
  completion exact or explicitly retry partial batches, and keep expensive
  application work out of the network loop.
- [x] Keep only a hot log tail and a bounded WAL read page in memory.
- [ ] Bound on-disk history with application snapshots, safe segment reclamation,
  and snapshot installation for followers behind the retained prefix.
  Handle membership changes separately.
- [ ] Validate constructible messages against codec limits at the input
  boundary. Plain transports require a trusted network; authenticated TCP
  TLS and UDP DTLS pin directed traffic to configured peers.
- [ ] Keep consensus transition rules in core and defensive checks at
  storage entry points. Narrow the public storage API around `FileStorage`
  while retaining memory and fault-injection backends for tests.
- [x] Read retry and catch-up entries on demand from sparse WAL history after
  the runtime evicts in-memory log entries.
- [ ] Automate formatting, strict Clippy, workspace tests, Lean verification,
  and AArch64 Linux builds. Keep macOS as the portable baseline.
- [x] Add a concise root README describing what runs today and the scope of the
  Lean proofs.

## Wire and disk format experiments

- [ ] Evaluate [split multicast](docs/RUST_ARCHITECTURE.md#proposed-split-multicast-mode):
  compare gateway-multicast bodies and leader-multicast
  order references against full-entry multicast at the same durability.
- [x] Pack contiguous live and repair appends into MTU-sized frames.
- [ ] Benchmark small-command packing under sustained load, and evaluate
  MoldUDP64-style next-sequence heartbeats for a missing final packet.
- [ ] For large commands, measure scatter/gather before changing both formats.
  Then prototype a shared immutable wire/WAL entry record with the mutable RPC
  fields in a separate envelope. Compare copy counts, recovery, and suffix
  replacement against the current single-copy WAL encoder.
- [x] Provide a point-to-point TCP transport with the same core and WAL.
- [ ] Compare TCP, UDP unicast, and multicast under the same workload and
  durability rules.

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
- [x] Lean checks for selected Rust recovery, commit bounds, and
  append-response functions, plus an abstract single-sync WAL publication
  proof. See the [verification scope](docs/RUST_ARCHITECTURE.md#lean-verification).
