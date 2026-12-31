# Architecture

| Crate | Responsibility |
| --- | --- |
| `skiff-core` | Deterministic `no_std` Raft with `alloc`, fixed membership, and explicit events and effects |
| `skiff-storage` | Segmented WAL, hard state, recovery, and the in-memory test backend |
| `skiff-transport` | Bounded v13 codec, sockets, and simulated delivery |
| `skiff-node` | Embedding API, effect interpreter, and WAL worker |

`Node::step` owns elections, replication, and commit. The runtime owns
timers, I/O, and application callbacks. A cold transition may read a bounded
page from the WAL synchronously; core does not control reads through the
ordinary persistence effect queue.

## Commit, storage, and replay

- The writer persists term and vote before dependent replies. Follower receipts
  guide repair; only ACKs for the matched, durable term and log revision advance
  quorum progress. Suffix replacement is a durable barrier. A revision or
  process change invalidates earlier completions or saved matches.
- Append credits do not gate control messages. With no append credit, the
  reactor saves up to one batch of deferred data frames and lets Raft repair
  overflow. One term/vote write can queue behind pending appends; its reply
  still waits for persistence. An in-flight barrier gates further delivery.
  A validated higher-term data append can queue that term write even when
  the deferred backlog is full. Its entries wait for the ordered durable
  term update.
- A leader sends queued entries while its own WAL sync runs.
  Commit still requires a current-term entry,
  a durable quorum, and the leader's own synced prefix.
- The WAL syncs records and an alternate checkpoint together. Recovery validates
  the physically selected prefix, including terms and record checksums, before
  making that checkpoint stable. An incomplete newest batch can expose the
  older valid prefix. The durable WAL root selects the active segment and any
  snapshot. A truncation intent updates the root before reusing the suffix.
  This does not detect a rollback of the whole directory to an older copy.
- The log keeps a hot tail and sparse disk positions rather than materializing
   the full WAL at startup. Cold reads capture their scan bounds under the
   index lock, then read under a file-stability lock shared with suffix
   replacement and reclamation. Ordinary appends and rotation can continue
   during the scan. The reactor applies committed ranges in order in bounded
   batches, borrowing the hot tail or reading one outstanding archived batch
   on a worker. The reactor continues to process control traffic during that
   read and applies the returned entries in order. The worker read duration
   is recorded as `skiff.wal.replay.read.duration`. A restarted application
   begins with empty state or a restored local snapshot. A new committed
   request can trigger replay of the remaining prefix. External side effects
   need their own replay and retry policy.
- Cold leader appends also use the history worker. The reactor plans a
  bounded range using the maximum entry charge, then checks leadership, term,
  log revision, and retained floor before sending completed work. An
  overloaded repair queue relies on normal Raft retry. A read completion
  carries no follower match credit. `skiff.wal.repair.read.duration`
  records the disk read time.
- For an archived follower prefix check, Raft retains one pending append
  and sends only index bounds to the history worker. Other archived checks
  rely on normal Raft retry while that read runs. The completion must still
  match the follower's leader, term, revision, and retained floor. The
  checked predecessor's byte position is reused if the suffix is replaced.

## Transport

The leader plans bounded append ranges, up to 256 entries per effect. The
outbound packetizer borrows hot entries or uses a completed WAL read and
encodes MTU-sized frames directly. Peers with identical hot ranges share an
encoding. Prefix search is directed to each peer on every transport.
Multicast sends new entries and can share a repair for overlapping follower
gaps; a single reported gap is repaired directly. The receiver processes
all of these as ordinary AppendEntries.

The receiver validates the whole frame before passing its first entry to
Raft. A paused batch retains a cursor over the frame, and each command
shares that allocation as it is admitted. Once the first entry extends
the hot log, Raft takes the contiguous run allowed by WAL credit and the
receive work budget, then submits one borrowed range for persistence.
The writer can split the range across sync groups; only durable
completions advance the acknowledged prefix.

Receive polls limit the number of frames, not their size. The transport
enforces the fixed wire ceiling of 1,452 bytes, and the decoder separately
checks the cluster's configured budget. Oversized UDP datagrams are dropped
and counted at receive; no partial payload enters the reactor.

The send API reports a prefix count and one disposition for that prefix:
socket-accepted, queued by the transport, or dropped. The reactor reuses the
same batch descriptors when offering the remaining suffix. TCP drops frames
when a peer's queue is full or backing off so the next peer can still
make progress. Transport handoff and drop counters are separate; accepting a
frame into a TCP queue does not mean it was written to the socket or
acknowledged by a voter.
UDP `EMSGSIZE` retires the rejected frame and leaves other sends eligible.
`skiff.network.send.mtu_exceeded` counts these failures by attempted
destination. It does not change the cluster's append budget.

V13 frames use CRC32C. Every frame declares the cluster's append budget.
One or more appends share the same bounded batch
layout, with the entry term stored only for inherited entries. UDP delivers a frame per
datagram; TCP adds a two-byte length. A command has a one-byte codec tag.
LZ4 also carries the expanded length and is selected only if the whole payload
is smaller than raw. Replication and the WAL use the same payload
bytes. Encoding a wire frame and writing a WAL record are separate copies;
decoding shares frame storage. UDP detaches short append frames from the
receive slab when their slot is at least four times as wide. Apply borrows
raw commands and expands compressed commands into reusable scratch.

Multicast sends the live stream once. Control and single-requester repair
stay directed. Overlapping repair requests can share a multicast send.
Followers retain a bounded out-of-order tail and use sent-frontier probes to
recover missing final frames or a lost ACK. See [multicast recovery](MULTICAST_RECOVERY.md).
In a deterministic nine-voter test, four appends produced 32 unicast send
effects or four multicast effects before runtime packing. That is a packet
fanout comparison, not a throughput result.

The WAL and wire formats are independent of the package version. V13
requires freshly bootstrapped voter storage. The budget declaration costs
two bytes per frame. AF_XDP and
DPDK are opt-in Linux receive paths; see [setup and evidence](KERNEL_BYPASS.md).

## Node configuration

Use `NodeConfig::new(id, bind, data_dir, peers)` for default UDP unicast, or
`NodeConfig::from_toml_file(path)` for deployment settings. Relative paths
from TOML are resolved from its directory. Unknown keys fail startup.
Run `Voter::bootstrap(&config, application_id)` once for a new voter.
`Voter::start(config, application_id, state_machine, state)` reopens
`data_dir/applications/<application_id>` and checks its voter, membership,
and application IDs and the agreed `[cluster] append_frame_bytes`. All peers
need the same application format and cluster budget. A different budget
fails reopen; received frames with a different budget are rejected before
Raft and counted as `cluster_frame_budget_mismatch`. Never bootstrap to
replace lost voter storage. Older development
directories are unsupported; start a fresh cluster in new directories.

`Client::execute` returns the local application result after commit and apply.
`NotLeader`, `Busy`, and `Unavailable` are pre-admission failures;
`OutcomeUnknown` means the command may still commit. A timeout does not
cancel an admitted command. `Voter::shutdown` stops new admissions, finishes
local writes, and releases the WAL without waiting for a quorum.

See the [distributed KV example](../examples/distributed-kv/README.md) for
the application source and three-voter configs.
The retired standalone CLI used `data_dir/payload-v1`. Those logs stay in
their original namespace; the embedding API does not migrate their commands.

### Local snapshots

`Voter::start_with_snapshots` takes a `SnapshotStateMachine` and returns a
separate `SnapshotClient`. Its `request` queues one local capture between applies.
Capture runs on the voter thread and must be cheap. A separate worker streams
and syncs the image. The WAL writer publishes the selection in order with log
writes. Image I/O can still compete for the same disk.

At startup Skiff opens the image selected by the WAL root and validates its
voter binding and log boundary. The application decodes a detached state.
A missing or invalid selected image fails startup; a root with no image
allows full replay. Only later entries whose commit is established by Raft
are applied. The proof contract is that the image represents an exact,
previously committed and applied prefix.

With `[snapshot_transfer]`, the voter reclaims whole WAL segments and a
follower can install an image when an append predecessor is no longer
retained. Otherwise checkpoints keep the full WAL. See the
[snapshot design](SNAPSHOTS.md) for the supported profiles and configuration.

| Setting | Default or meaning |
| --- | --- |
| `[timing] heartbeat_ms`, `election_min_ms`, `election_max_ms` | 100, 300, 600 |
| `[performance] busy_poll` | `true` |
| `[cluster] append_frame_bytes` | 1,452 by default; 1,399 with DTLS. Set a lower common limit for smaller MTUs before bootstrapping. Explicit values must fit the selected transport. |
| `replication_window`, `replication_window_bytes`, `uncommitted_bytes` | 32,768 entries, 16 KiB, 256 KiB |
| `wal_queue_bytes`, `wal_group_bytes`, `wal_group_delay_us` | 256 KiB, 64 KiB, zero. Actual encoded WAL record bytes count toward the budgets. |
| `udp_socket_buffer_bytes` | Optional UDP socket buffer size. |

Call `config.with_meter_provider(&provider)` before starting a voter to
record Skiff metrics through your application's OpenTelemetry provider.
The application owns export and shutdown. See the
[Grafana dashboards](../examples/grafana/README.md) for metric boundaries.

## Deployment profiles

UDP unicast is the default. For IPv4 multicast, bind the IPv4 wildcard on
the group port and give every voter that same port:

```toml
[transport]
mode = "udp-multicast"
group = "239.192.0.1:9000"
interface = "192.0.2.1"
```

`interface` is the voter's local unicast IPv4 address. Use private links
and trusted voters. Plain UDP and TCP do not authenticate peers.

### Encrypted UDP

Add `[transport.dtls]` with `cert_file` and `key_file` to either UDP mode,
and `tls_cert_file` to each `[[peers]]` entry. Each voter needs a distinct
ECDSA P-256 or P-384 key and exact peer leaf pins. Directed traffic uses
mutually authenticated DTLS 1.3. Unicast uses a concrete bind IP.

For multicast, all voters set `key_distributor` under `[transport.dtls]`;
only that voter sets `group_key_file` to a file with 32 random bytes. It
distributes the key over DTLS. Rotation needs a new key and coordinated
restarts. Synchronize clocks within one second for group replay checks.
Only data-bearing appends use group AEAD; group members still share authority
on that channel. There is no plaintext fallback.

### TCP TLS

Set `[transport] mode = "tcp-tls"` with `ca_file`, `cert_file`, and `key_file`.
Pin each peer leaf using `tls_cert_file`. Use separate keys, a dedicated CA,
and certificates suitable for both TLS server and client authentication.
Each leaf needs the peer endpoint's IP SAN. Mode `tcp` is the plaintext
point-to-point alternative.

## Verification

The deterministic harness runs the production event/effect path with
simulated delivery and in-memory storage. It checks election, commit and
apply, loss, reordering, partition/heal, restart, and persistence failures.
The seeded test varies delivery order, drops, duplicates, one-way cuts,
and restarts for both unicast and multicast. It heals two voters and
requires them to apply a new command while the third remains disconnected.
It then reconnects the third voter and requires all three to apply the same
exact log, including another fresh command. Elections and heartbeats are
explicit events.
Each profile runs with inline sync and with a scheduled disk that can
delay completions and lose queued writes on restart. Scripted tests
separately stall the actual writer thread; file tests cover the real WAL
and constructed crash images. Run:

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

The workspace run exercises 32 seeds per network/disk pair and separately
retains seed `1180`, which exposed a stuck multicast repair after failover.
On the same revision, the seed repeats the harness's fault and scheduling
choices; it is not a recording of a real process trace. To replay a seed
or sweep a larger sample:

```sh
SKIFF_SIM_SEED=17 cargo test -p skiff-node seeded_faults_heal
SKIFF_SIM_CASES=1024 cargo test -p skiff-node seeded_faults_heal
```

### Lean verification

The `lean` job in [Check](../.github/workflows/check.yml) regenerates the
translations from the current Rust checkout and builds Lake's `ProofAudit`
target on every push and pull request. The Rust job runs separately.
Generated Lean stays out of Git; `lean-toolchain` and `lake-manifest.json`
pin the checker and its libraries.

From the repo root, run `./verification/verify.sh` with Charon
`bea3fcc27f625ee05ffe2a1acd1d761e8d2f32b9` and Aeneas
`6aaefc2be07fd1dc53a4074c383c29b33ff369fb`; set `CHARON` and `AENEAS` if
they are not on `PATH`. The CI job shows the pinned Nix command to provision
both. After the first extraction, run `lake build` inside `verification/`
for proof-only edits, and rerun `verify.sh` after edits to extracted Rust.

| Boundary | What Lean proves |
| --- | --- |
| Transport → core | [TransportContract](../verification/TransportContract.lean): UDP admits complete datagrams; TCP length framing returns a whole sent frame from a frame boundary. Both models supply the same provenance property, which lifts through a shared decoder. Delivery can be lost, delayed, duplicated, or reordered at the core boundary. |
| Storage → core | [StorageContract](../verification/StorageContract.lean) and [WalPublication](../verification/WalPublication.lean): a completion witnesses an exact stable prefix, and the modeled snapshot root recovers one complete image/WAL pair across publication and reclamation. [DurableVote](../verification/DurableVote.lean) checks the validator shared by memory and disk, and proves one vote per term in a linear history of writes and modeled two-slot recovery. |
| Recovery scan | [Recovery](../verification/Recovery.lean) checks vote and entry validation and proves that accepted scan steps preserve contiguous indexes, term order, and cumulative byte offsets for the records storage supplies. It does not prove that the filesystem scan selects those records. |
| Reactor handoff | [ReceiptRepair](../verification/ReceiptRepair.lean) checks the extracted leader-side cold-repair fence and receipt index decisions. Its bounded queue model assumes nonwaiting operations; it does not verify Rust/OS scheduling, the follower-side prefix read fence, or reactor latency. |
| Follower ACK and commit | [AppendAck](../verification/AppendAck.lean) checks the extracted ACK and durable-completion predicates. Given a recorded prefix witness, it proves that a sync covering only part of a matched batch can ACK exactly that durable part. [Progress](../verification/Progress.lean) checks the follower's commit bounds and the suffix replacement predicate. |
| Core | [CommitCertificate](../verification/CommitCertificate.lean) composes the leader's quorum rank and extracted Rust commit calculation: each advance has a majority witnessing the exact prefix in the modeled match history. [Election](../verification/Election.lean) connects granted replies to recorded votes and proves election uniqueness for majorities backed by durable histories. |
| Election across terms | [LeaderCompleteness](../verification/LeaderCompleteness.lean) proves later leaders retain committed entries given the vote-log evidence in its premises. |
| Core → client | [ClientContract](../verification/ClientContract.lean) identifies the result on successful apply. Ending the wait without a reply leaves worker progress unchanged: the request may expire in the queue, commit later, or already be committed. Retrying submits a new request. |

The adapter models assume correct source attribution under the crash-fault
model and that the filesystem and decoder match their models. They do not
verify the sockets, filesystem, or complete Rust codec. Snapshot publication
assumes the file and root sync order; it does not prove that snapshot transfer
and installation implement that model. The extracted
[DTLS admission](../verification/DtlsAdmission.lean) checks admission decisions
separately. The receipt model rejects stale feedback when it is labeled with
an old incarnation; production wire receipts have no incarnation field and
use term checks and expiry for advisory repair state.

The exact-prefix certificate is historical: each member witnessed a durable
copy at publication, even when its ACK arrives later. The modeled history
retains those witnesses through watermark updates and leader appends. The
remaining Rust proof is to derive that history from reachable core
transitions under the adapter contracts, including `step_with_appends`,
archived prefix completion, recovery, and snapshot activation. The direct
core API accepts test-injected votes, ACKs, and storage completions (see [the leader quorum
tests](../crates/skiff-core/tests/leader_quorum.rs)); those events only carry
their intended meaning when the adapters supply the corresponding evidence.
[LogMatching](../verification/LogMatching.lean) connects the follower's
durable ACK prefix to the leader's exact entries given term origin and
endpoint agreement. The Rust refinement still has to derive the vote-log
trace: order the ACK before the counted vote's check, associate each
replacement with the leader that sent it, and tie the candidate's advertised
log to its election snapshot.
The hard-state recovery model assumes a synced slot survives and damaged
bytes do not decode as a different valid generation.
At the client boundary,
`StateMachine::apply` and the Rust channels still need to be connected to the
model. [ProofAudit](../verification/ProofAudit.lean) checks the exported
theorems' axiom dependencies.

[Earlier design notes](https://github.com/bungogood/skiff/blob/ed55d64/docs/RUST_ARCHITECTURE.md)
and the [December benchmark review](https://github.com/bungogood/skiff/blob/ed55d64/docs/benchmarks/2026-12-24-24h.md)
remain in Git.
