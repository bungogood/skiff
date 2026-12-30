# Skiff roadmap

## Release candidate

`1.0.0-rc.1` targets a fixed-membership, disk-backed Raft library. Applications
own command encoding, deterministic apply, replies, and metrics export.
Wire v13 requires freshly bootstrapped voter directories.

### Immediate priorities from the architecture review

1. **Cluster contract.**
   - [x] Make the append frame budget an immutable `[cluster]` setting. Bind
     it to the voter manifest and reject different budgets before messages
     enter Raft. Test reopen with a changed budget and differently configured
     peers; keep WAL credits, election timers, and socket tuning node-local.
2. **Memory and control progress under load.**
   - [x] Stop small append frames from keeping full UDP receive slots alive.
     Check retained RSS on local small and MTU-sized appends.
   - [x] Bound each hot and archived application batch.
   - [x] Bound WAL completion work per reactor turn. Under exhausted append
     credit, preserve a bounded append backlog and exercise heartbeats, ACKs,
     and an ordered term/vote write without granting an early reply.
   - [x] Give a validated higher-term append priority over the stalled
     append backlog. Check that a corrupt frame cannot displace the backlog
     and that the replacement still waits for durability before its ACK.
   - [ ] Profile receive allocation bytes, RSS, and CPU on the Linux
     workload, including packed appends and follower catch-up.
   - [x] Exercise heartbeat and term progress during a stalled cold leader
     repair read. Check that a result cannot send after the leader steps down.
   - [ ] Exercise control progress while application callbacks are stalled.
     Bound remaining per-turn work in the effect and outbound paths.
   - [x] Remove filesystem I/O from the shared history-index lock. Check
     that append and segment rotation can finish during a planned cold read.
   - [x] Read archived application batches on a worker. Verify a durable
     vote can proceed during a stalled replay read.
   - [x] Move leader-side archived AppendEntries reads onto the history worker.
   - [x] Move archived follower prefix checks to the history worker. Verify
     that a heartbeat and durable vote proceed during a stalled read.
   - [ ] Move snapshot planning off the reactor. Establish that the Rust
     reactor implements the modeled nonwaiting queue interface.
   - [ ] Stage segment preparation outside snapshot activation and measure
     the remaining publication pause.
3. **Bounded send work.**
   - [x] Give receive, outbound, effect execution, timers, and snapshot
     activation their own runtime modules. Group receive, send, and timer state.
   - [x] Use directed prefix search on all transports. Keep multicast for
     new entries and overlapping gaps. Pack cold read results directly
     through the shared outbound path.
   - [x] Replace per-entry send effects with bounded append ranges. Encode
     hot slices and completed cold reads directly into wire packets.
   - [x] Persist contiguous new entries from a received frame as one Raft
     range. Pause at WAL credit and receive-work limits.
   - [ ] Reduce per-entry work on replayed, archived, and reordered input.
     Keep planned, transport-accepted, received, and durable progress
     distinct. Separate TCP queue drops from socket writes in metrics.
4. **Multicast recovery and readiness.**
   - [ ] Support online installation and WAL reclamation on the multicast
     profile. Publish restart time against log size and test crash boundaries.
   - [ ] Expose an explicit applied/readiness boundary and establish it on an
     idle restarted cluster without an application command.
5. **Evidence before tuning.**
   - [ ] Run the three-host Linux baseline below, including slow followers
     and disk stalls; capture healthy-quorum p99/p99.9, CPU and RSS, and
     user, encoded, WAL, and interface byte rates. Keep bypass experimental
     until it beats the kernel path at equal durability and offered load.

### 1. Fix the contracts and make the code reviewable

- [x] Separate explicit first boot from reopening a voter. Bind storage to its
  voter, membership, and application namespace. Make fresh directory creation
  durable and define what missing or rolled-back storage can be detected.
  Cover a missing last segment and the wrong voter directory.
- [x] Route follower append admission through the same core transition and
  effect interpreter as other received messages.
- [ ] Apply the same rule to leader proposal, replication fanout, and outbound
  backpressure: one owner for each decision, with no duplicate fast path
  unless the bare-metal measurements justify it.
- [ ] Yield between replay batches; isolate or account for blocking cold reads
  and application callbacks. Verify that a stalled WAL or outbound queue does
  not starve safe control work. Define when an idle restarted voter is ready
  and how a current-term barrier establishes replay without client traffic.
- [x] Restore exact local snapshots and replay the committed suffix. Keep
  capture cheap and stream publication on a worker separate from WAL writes.
- [x] Recover and probe a retained-log boundary distinct from the hot cache.
- [x] Install snapshots below the retained boundary and reclaim whole WAL
  segments on configured plain UDP unicast and TCP voters.
- [ ] Test online snapshot installation under machine crashes and add
  authenticated bulk transfer and directed multicast-profile ingress.
  See the [snapshot design](docs/SNAPSHOTS.md).
- [ ] Keep each change small enough for one maintainer to review. A reader
  should be able to follow admission → WAL → commit → apply, or one recovery
  path, without reconstructing side effects across unrelated modules. Prefer
  deleting duplicate paths to moving code into more files. Keep the 2,000-line
  Rust reduction goal as a like-for-like comparison against `ed55d64`; report
  production and test/example changes separately. Preserve fault coverage,
  comment the invariants, and drop compatibility paths for development formats.

### 2. Verify the public contract

- [ ] From a clean Linux checkout, run workspace checks and Lean verification,
  build the AArch64 node, verify the packages, and run a separate embedding
  crate. Add a small Ubuntu CI smoke for the documented KV and ledger commands.
- [ ] Exercise Linux crash boundaries at term/vote sync, checkpoint publication,
  rotation, and suffix cuts. Separate process kills from simulated or actual
  storage loss. Check exact acknowledged contents and votes after reopen.
- [ ] On three disk voters, verify follower loss and repair, leader failover,
  minority read rejection, full restart, and exact ordered apply. Confirm no
  reply before local apply or to a replaced entry. Document `OutcomeUnknown`
  and demonstrate safe application-level retry after a lost reply. Retest
  the supported TCP TLS and UDP DTLS paths.

### 3. Produce publishable performance evidence

All new published performance numbers come from **three Vultr bare-metal
Linux hosts in one region**, with one disk-backed voter per host and workload
traffic on a private network. Local runs are for smoke tests and debugging;
older VM, loopback, and lab measurements remain historical.

- [ ] Preflight the exact Vultr network attachment: verify one multicast send
  reaches both followers, record the private interfaces and MTU, and confirm
  failover on that network before starting paid measurement runs.
- [ ] Keep the closed-loop [ledger smoke](examples/benchmarks/README.md).
  Drive scheduled arrivals independently of replies for the cluster benchmark.
  Compare kernel UDP unicast and multicast first, at matched offers with the
  same WAL policy, payload sizes, and entropy. Separate compressible and
  pseudorandom inputs, sparse latency and sustained load, and clean and
  follower-loss runs. Keep saturation and profiled runs separately labeled.
- [ ] Verify exact ordered apply on all three voters. Publish scheduled,
  admitted, replied, failed/unknown, and applied counts; client latency
  distributions with sample counts; slowest-voter goodput, repair and drain;
  and CPU including polling cores. Report user, encoded, WAL, and interface
  bytes separately. Save the SHA, commands, configs, payload seed, hardware,
  kernel, network/storage settings, telemetry settings, and raw results.
- [ ] With matched writes, compare snapshot-off and snapshot-on client tails,
  WAL sync tails, capture pause, and memory on the Vultr cluster. Check the
  cost of the application's snapshot-friendly data structure separately.

### 4. Make the public repo easy to assess

- [ ] Keep the README to one page: the design, a runnable example, and links to
  correctness and reproducible results. Fix the wire-version and proof-link
  drift. State the fixed-membership and log-growth limits, and distinguish
  checked Rust helpers, conditional theorems, and open refinement.
- [ ] Give the KV demo a short failover/repair walkthrough with expected output
  and reliable cleanup. State its connection limits and separate local `PING`
  from a committed request. Tag the candidate with its validation record and
  a pinned dependency example.

## Deferred

- Complete the reachable-Rust proof linking append admission, WAL publication
  and quorum evidence to later elections. Keep the
  [proof boundary](docs/RUST_ARCHITECTURE.md#lean-verification) current.
- Keep vector-batch WAL handoff. Revisit SPSC or bypass tuning only if the
  Vultr baseline identifies a bottleneck. Qualify AF_XDP copy, strict
  zero-copy, and DPDK separately on supported hardware before comparing
  them with kernel UDP at equal load and correctness.
- Membership changes are separate work.

[Historical roadmap and experiments](https://github.com/bungogood/skiff/blob/ed55d64/TODO.md)
