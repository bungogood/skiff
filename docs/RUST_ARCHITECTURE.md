# Architecture

Skiff is a small deterministic consensus implementation. Consensus policy lives
in one place, and the executable only delivers events and executes effects.

## Workspace

```text
skiff-core       deterministic Node, messages, events, and effects
skiff-storage    memory and file-backed durable state
skiff-transport  bounded wire codec, UDP, TCP, and deterministic simulation
skiff-node       CLI, runtime, ordered storage worker, and OTLP telemetry
```

The dependency direction is one way:

```text
skiff-node -> skiff-core
           -> skiff-storage -> skiff-core
           -> skiff-transport -> skiff-core
```

`skiff-core` is `no_std` with `alloc`. It retains `Vec`, ordered collections,
and reference-counted `Bytes`; it has no filesystem, clock, thread, or socket
dependency. The Linux runtime and its I/O adapters use `std`.

## Core

`skiff_core::Node` is the only consensus state machine. It owns fixed membership,
the persisted term and vote, the replicated log, and one active role:

- A follower keeps the recognized leader, matched prefix, advertised commit,
  and outstanding acknowledgment indexes. The persisted term scopes all of
  them; a new term resets the role before accepting an append.
- A candidate keeps the voters that granted it a vote.
- A leader keeps replication progress for each peer; its leader ID is its own ID.

The log keeps its durable, committed, apply-requested, and applied watermarks
separate: none implies the next stage has completed. A separate write state
allows at most one hard-state or suffix-replacement barrier. Ordinary append
progress is tracked by the log's durable watermark, independently of the role.

`Node::step(Event)` handles protocol traffic, timers, and completions, and
returns `Effect` values. `Node::propose` separately admits a local command:
it returns a persistence effect on success, or returns the command when the
caller needs to retry it or forward it to a leader. The runtime must complete
hard-state persistence before dependent messages are sent, make log entries
durable before successful append responses, and confirm application before
`applied_index` advances.

The canonical RPC model contains `RequestVote`, `VoteResponse`, `AppendEntries`,
and `AppendResponse`. Heartbeats are empty `AppendEntries` messages. The core
emits individual appends; the runtime can pack them together for transmission.

Within `node`, `log.rs` handles the hot tail and durable history; `commit.rs`
contains the pure commit rules; `progress.rs` feeds those rules with local and
peer progress and requests application. Transport and storage writes run
outside `Node::step`. A cold log read inside a transition calls the
`LogHistory` adapter synchronously and can wait for disk or the WAL index lock.

### Release baseline

Focus on fixed membership, disk-backed commit and restart, one-copy UDP
multicast with bounded repair, and disk-backed TCP where multicast is
unavailable. Volatile profiles, AF_XDP, and DPDK are lab tools.

The release gates are evidence for committed-prefix safety through elections
and restart, real filesystem crash/recovery tests, and repeated three-host
private-link runs with loss and a slow voter. Deployment needs a trusted
private network: configured endpoint checks and CRCs do not authenticate peers.
The benchmark's no-op apply path does not validate an application's durable
state or client retry semantics.

## Storage

The `Storage` interface is shared by `MemoryStorage` and `FileStorage`. It covers
recovery, hard-state persistence, contiguous log append, durability, and indexed
reads. `FileStorage` combines the segmented WAL and hard-state file and publishes
a synchronized initialization manifest so missing WAL segments are fatal rather
than interpreted as a fresh node.

One sync flushes both the WAL records and the alternate header. The header
names the durable prefix and includes a checksum of the ordered record
checksums appended since the previous checkpoint. Recovery validates each
record and the batch checksum. If the newest header of the active segment
reached disk alongside an incomplete batch, recovery can fall back to the
verified previous header at the start of that batch.

Before reusing space, recovery syncs the chosen checkpoint, invalidates the
other slot, and syncs that invalidation. Only plain WAL segments are supported.
Opening an unsupported segment stops without rewriting or deleting existing
segments. Linux uses `posix_fallocate`; macOS
attempts `F_PREALLOCATE` before setting segment length.

For a conflict above the known commit index, the follower fences its previous
appends and requests a durable suffix replacement. The WAL publishes a
checksummed truncation intent, shortens the target segment, and removes later
segments before making the cut region available for reuse. Opening the WAL
finishes an interrupted cut before reading entries. A crash may recover the
old log, the common prefix, or the prefix with the new entry; core sends no
successful reply for the replacement until storage confirms that entry.

## Transport

`DatagramTransport` is the runtime's message-oriented interface. UDP,
length-prefixed TCP, and the simulator deliver the same complete frames.

The v8 codec uses a 14-byte common prefix (magic, version, kind, and leader term), the
fields specific to the message kind, then a 4-byte CRC32C. The kind also
distinguishes heartbeats from entries with empty commands, and carries vote and
append response outcomes. An entry's index is its checked predecessor index
plus one; its term must still be sent because it can differ from the leader's
term. UDP supplies the frame size, and TCP supplies a two-byte outer length;
in a single-entry frame the command extends from the append fields to the CRC.

| UDP payload | Wire v8, uncompressed |
| --- | ---: |
| Vote response | 18 B |
| Receipt | 26 B |
| Vote request, durable append response, or gap request | 34 B |
| Heartbeat | 42 B |
| Single-entry append | 50 B + command |
| Fixed-size batch, current term | 44 B + commands |
| Variable-size batch, current term | 44 B + 2 B per entry + commands |
| Batch of inherited entries | Same layout + one 8 B entry term |

Following [MoldUDP64]’s whole-record packing, a batch shares the starting
predecessor, leader term, commit watermark, and record count. Indexes follow
from their position. All entries in a batch have the same 64-bit term, using
the leader term for current entries and one explicit term for inherited runs.
Equal-size commands infer their length from the payload size and count.
When a length changes, the encoder adds two-byte command lengths if the
records still fit. The batch is bounded to 256 entries even for empty
commands. Current-term packets can hold 44 commands of 32 bytes (1,452 UDP
payload bytes), up from 33 in v6.

The runtime packs consecutive live and repair appends with the same route
until a term change, metadata change, or the MTU closes the frame. It adds no
batching timer. A receiver validates the whole frame before feeding its
entries through the usual Raft and persistence path.

The node packs commands already available at ingress into an `SP1` payload
block. One block is one Raft entry. Its header holds the codec, user-command
count, and expanded length; the body has length-prefixed commands. The leader
uses LZ4 if a compressed prefix fits the frame and is smaller, otherwise it
stores a raw prefix under the same header. One block fits one MTU-sized append;
one WAL sync can cover many blocks.

The same body bytes go into the leader's WAL, the multicast frame, and each
follower's WAL. The node does not use an outer wire or WAL compression layer.
A follower checks the frame CRC, the Raft metadata, and the block header before
accepting it, without inflating the body. This assumes a trusted leader and
crash faults: a successful durable ACK validates storage of the bytes, not
LZ4 decodability. The built-in no-op application reads the headers to count
commands and original bytes; it does not execute handlers or inflate payloads.
The WAL and wire each have one framing format. The LZ4 codec is used only
inside the `SP1` command payload.

[MoldUDP64]: https://www.nasdaqtrader.com/content/technicalSupport/specifications/dataproducts/moldudp64.pdf

Frames are capped at 1,452 bytes across transports for the shared IPv6 MTU
budget; the node's raw user-command limit is 1,392 bytes. All voters in a
cluster must use the same payload format. The runtime maps configured source
addresses to voters. TCP TLS and UDP DTLS authenticate the certificate
assigned to each endpoint for directed traffic. Encrypted multicast data
uses a shared cluster key.

`Frame` is an alias for `Bytes`. Core log entries, messages, and received
frames can share backing allocations. UDP receives into a reusable slab;
TCP receives straight into spare frame capacity and transfers the completed
buffer to the decoder. In both cases decoding slices command bodies without
another payload copy. The normal
socket path still copies data from the kernel. A retained UDP payload can
keep a slab alive, so profile retained bytes as well as allocation counts.

Encoding copies command bodies into a contiguous frame. WAL append copies
them into a reusable segment write buffer. These are separate copies of
the same opaque payload; wire and WAL framing have different jobs.
Bounded vectored WAL writes could remove the WAL staging copy without
changing the format or publication order.

Startup scans WAL records once per candidate checkpoint. The scan checks
record and batch CRCs, builds sparse positions, and feeds Raft's index,
term, and byte-position validator. It retains the selected tail, without
materializing historical commands. If the newest checkpoint is torn, the
previous candidate starts from the original validation cursor. Incorrect
Raft metadata in the physically selected prefix fails startup rather than
triggering fallback. A later history lookup transfers buffers for the
records it returns into `Bytes` and slices out the command.

An immutable entry record is a candidate for sharing across the wire and WAL.
It would carry the index, entry term, length, payload, and record checksum. A
separate RPC envelope would carry the leader term, previous position, and
commit watermark. Retrying an RPC could then rebuild only the envelope, and an
accepting follower could write the validated record slice directly. The WAL's
segment headers, durable prefix publication, and suffix replacement would
remain storage concerns. This would require a new on-disk and wire version.

`UdpTransport` supports a unicast baseline and an IPv4 multicast comparison
profile. Multicast listeners bind the wildcard address on the group port, join
an explicit interface, select that interface for sends, use TTL 1, and disable
local loopback. The same socket continues to carry unicast control and response
traffic. The TCP profile uses the same message codec and durability path over
point-to-point streams. Each frame has a two-byte length prefix. A connection
announces its listening port so the runtime can map the source IP and port to
the configured peer. With `tcp-tls`, the preface and frames travel inside
TLS 1.3; the receiver checks the certificate pin before accepting the endpoint
claimed by the preface.

## Runtime

`skiff-node` selects exactly one transport profile per run. It recovers `Node` from
`Storage`, checks datagram sources against configured peer addresses,
executes persistence/send/timer/application effects,
and feeds completions back into core. A single writer thread owns `FileStorage`.
Its bounded queue counts work in progress and completions the runtime has yet
to consume. It batches consecutive appends for the same revision. By default
it takes only writes already queued; an optional delay can collect a larger
group. The writer never waits to fill a group once it sees a barrier. Each
batch reports one cumulative durable index, and a follower emits at most one
success response for that completion. A storage failure stops the node
before it sends dependent replies. The synchronous driver remains available
to the deterministic test harness.

Hard-state writes and suffix replacement are ordered barriers. The runtime
retains local proposals and the remainder of its receive batch when it hits
a barrier or the outstanding-write limit. With `replicate_before_sync` enabled,
the leader can send entries as soon as it has submitted them to the local writer. Even if a remote
majority acknowledges first, the leader only commits and applies through its
own durable index. A suffix
replacement uses a new revision: prior writes finish before the cut, and
core waits for the matching completion before adopting the revision or ACKing.
Recovery starts a new node instance; the runtime must not deliver completions
from the previous instance.

The leader probes for a common prefix on election when it has a retained log.

- In `udp-unicast`, each peer gets a window (eight entries by default) ahead
  of its durable match. A cumulative ACK frees slots for that peer. Equal
  unicast appends can share an encoded `Frame`.
- In `udp-multicast`, the leader sends each new eligible entry to the group once
  as the live stream advances. The send limit is the higher of the commit
  index and the inherited log boundary at election, plus the configured
  window. The inherited boundary leaves room for a current-term entry even
  when an older uncommitted suffix is longer than a window. A slow follower
  cannot hold back the live stream while another durable majority advances
  commit. A receipt does not release window space.
- Votes, responses, gap requests, and empty appends stay point-to-point.
  Multicast heartbeat probes advertise the sent frontier so a follower can
  request a missing final frame or repeat a lost durable ACK. Followers
  retain out-of-order data within the configured window (at most 256 entries
  and 256 KiB of command bytes), then resume it through the normal Raft and
  persistence checks when the gap closes.
- A gap request is a hint, not a durable ACK. Repair is clipped to the active
  term, the available send window, and the range above the peer's durable
  match. Multicast repair serves up to 4,096 entries or 192 KiB per request:
  overlapping requests from the same receive batch share one group send,
  and single-requester ranges use unicast. Ordinary unicast gap repair has a
  2 KiB cap per peer per heartbeat. When pacing is enabled, up to eight exact
  repair frames can move ahead of bulk traffic before the next bulk send.

[HovercRaft (EuroSys 2020)](https://marioskogias.github.io/docs/hovercraft.pdf)
is a precedent for this split: HovercRaft++ uses a programmable switch to
multicast append metadata and repairs lagging followers point to point before
they rejoin the live stream. Skiff multicasts complete entries and requires
disk-durable ACKs at the Raft boundary.
[Log-Based Receiver-Reliable Multicast (SIGCOMM 1995)](https://conferences.sigcomm.org/sigcomm/1995/papers/holbrook.pdf)
is a precedent for remulticasting shared losses and using a separate repair
group. Skiff uses explicit gap requests instead of inferring loss from
missing ACKs.

A deterministic nine-voter comparison counts the leader's data-bearing
send effects before runtime packet packing:

| Scenario, eight followers | UDP unicast | UDP multicast |
| --- | ---: | ---: |
| Send four new entries | 32 | 4 |
| All followers request the same two entries in one batch | 16 | 2 |
| Heartbeat before any gap feedback | 32 | 0 |

Multicast heartbeat probes and other control frames are excluded from those
data counts. A single-requester repair in either mode costs one unicast send.
Benchmark physical link bytes, committed goodput, and p99 on real nodes
before interpreting these counts as speedup. TCP is a separate point-to-point
baseline using the same durability and payload limits.

The outbound queue charges each datagram for encoded bytes plus queue metadata.
It tracks logical recipient deliveries separately, so one multicast datagram
can represent several peer deliveries. Empty heartbeats can be replaced
under backpressure. Telemetry reports
physical datagrams and logical deliveries separately and includes the bounded
`skiff.transport.profile` resource attribute.

Skiff sends OpenTelemetry metrics over OTLP/HTTP to a collector such as
the one in `grafana/otel-lgtm`. Set the same `service.namespace` on every
voter in a cluster or benchmark run; Skiff sets `service.instance.id` to
the voter ID. In Prometheus these identify the `job` (`namespace/skiff-node`)
and `instance` (voter ID).

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://lgtm-host:4318
export OTEL_RESOURCE_ATTRIBUTES=service.namespace=skiff-rk1
export OTEL_METRIC_EXPORT_INTERVAL=1000
```

The interval is in milliseconds and defaults to 5,000. Use a shorter
interval for short experiments; Skiff samples progress and queue gauges
at runtime turn boundaries, at most once per 10 ms. Accepted proposals
and decoded messages are counted per turn. The same exporter publishes
shutdown status and final progress before flushing. Without an OTLP
endpoint, no exporter starts.

Import the [Skiff Grafana dashboards](../examples/grafana/README.md) to
see voter progress, WAL activity, and transport pressure together.

Plot these gauges by `instance` together in Grafana:

| Prometheus metric | What it measures |
| --- | --- |
| `skiff_log_local_last_index` | Accepted local tail, including entries awaiting WAL completion |
| `skiff_log_local_durable_index` | Locally durable prefix |
| `skiff_log_commit_index` | Commit known to this voter |
| `skiff_log_apply_index` | Completed application prefix |

Compare the leader's commit with each follower's accepted tail to find
replication lag. On the follower, subtract durable from accepted for
pending WAL work and applied from commit for application lag. If the
follower's durable index is ahead of its commit, look at commit
propagation instead of blaming its disk. Check sample freshness during
an outage: Prometheus can keep displaying the last value after a voter
stops exporting. These gauges show backlog, not per-command latency.

At the same 100 ms export cadence, two Mac bursts with the old per-event
gauge updates took 1.2–1.7 s from the first proposal sample to full leader
apply. With turn-batched counters and snapshots they took 0.8–1.0 s.
WAL sync time varied between runs, so this small comparison does not
isolate telemetry's CPU cost.

For example, graph committed entries the voter has yet to accept:

```promql
clamp_min(
  max by (job) (
    skiff_log_commit_index and on (job, instance) (skiff_current_role == 2)
  ) - on (job) group_right skiff_log_local_last_index,
  0
)
```

In a three-process durable Mac loopback trace with 100 ms OTLP exports,
two clean 1,048,576-command bursts reached full apply on all voters
within 1.7–1.8 s of the first positive leader tail sample. In a separate
run one follower was paused before the burst. The leader finished at
1.5 s and the resumed follower finished at 2.3 s. While catching up, its
accepted tail was up to 859k entries behind leader commit; the gap
between its own accepted and durable indexes never exceeded the
32,768-entry window. Its applied index tracked its durable index. WAL
sync calls still occupied about 0.67 s of its 1.2 s catch-up interval:
there was no application backlog, but the repair stream still depended
on disk durability to reopen its window.

The trace used the production exporter and LGTM's metrics path
(OTLP Collector forwarding into Prometheus), run natively because
Docker's store was read-only. It verifies series names, per-voter
identity and time-series queries. It does not reproduce a prolonged
minority lag or establish a physical-network ceiling.

## Proposed split multicast mode

[HovercRaft §3.2 and §6.3](https://marioskogias.github.io/docs/hovercraft.pdf)
separates payload distribution from Raft ordering. Compare two multicast
replication modes with the same quorum, commit window, and storage settings:

| Mode | New entries | Recovery |
| --- | --- | --- |
| Full-entry multicast (current) | The leader multicasts the order and command bytes in one append. | Unicast full entries by log position. |
| Split multicast (candidate) | A gateway multicasts command bodies, including to the leader. The leader multicasts ordered references in batches. | The leader can supply a full append at the missing position over unicast. |

An ordering stream cannot replace the body stream. Sending bodies by unicast
to every follower would reintroduce fan-out; sending both streams from the
leader would add packets without removing its payload sends.

### Where it fits

- **Ingress.** [`main.rs`](../crates/skiff-node/src/main.rs) currently loads
  startup proposals from TOML; there is no network client interface. Start
  with a benchmark gateway and a bounded body cache in the runtime. A
  namespace, sender incarnation, and sequence number identify a proposal;
  retransmission reuses that ID. A reference binds the ID to the expected
  body length and digest. Treat gateway traffic separately from the
  configured-voter traffic checked by the Raft socket.
- **Gateway replies.** A gateway multicasts a proposal and tracks the pending
  client request by ID. Start with a unicast notification from the leader
  carrying that ID and its committed log position, or an applied result when
  the response depends on execution. The multicast send itself confers no
  success. A timeout leaves the outcome unknown; application-level
  deduplication is needed before automatic retries of non-idempotent commands.
  A replayable stream of committed or applied records can serve gateways that
  need to recover notifications after reconnecting. To recover a result by
  request ID across leadership changes, retain that identity in replicated
  application data or state; the disposable body cache cannot provide it.
- **Leader.** [`submit_proposal`](../crates/skiff-node/src/runtime.rs#L405)
  receives bytes and gets an assigned log index in the persistence effect.
  Record an index-to-reference association for the current leader term
  before executing that effect: an inline completion can already emit a send.
  At [`MulticastAppend`](../crates/skiff-node/src/runtime.rs#L471), encode
  consecutive eligible appends as references when that association exists.
  Keep full appends available for inherited entries, missing associations,
  and repair. The existing send eligibility and commit window still apply.
- **Follower.** The runtime joins orders and bodies before delivering a
  normal `AppendEntries` to core. Stage bodies by proposal ID and orders by
  leader, term, and index; bound both by bytes as well as entries. Feed only
  contiguous, fully resolved appends through the existing predecessor and
  conflict checks. Keep votes, heartbeats, and higher-term handling moving
  while a body or ordering packet is missing. Drop stale staged orders on a
  leader change; a new leader can always repair with full entries.
- **Storage and consensus.** [`Entry`](../crates/skiff-core/src/model.rs#L28)
  continues to contain command bytes. The writer already syncs complete
  entries before reporting revision-tagged durability. The lookup cache
  is disposable after restart. A body or order by itself cannot advance the
  receipt or durable match; the follower first needs a validated matching
  prefix. Keep the wire change explicit and enable split mode only when all
  voters can decode references.

### What would justify the mode?

For a 1,368-byte command, v5 full-entry multicast uses 1,418 bytes of UDP payload.
An illustrative ordering packet with a 64-byte header and 16 references of
32 bytes uses 576 bytes, or 36 bytes per command **on the leader's outbound
stream**. That is a byte budget, not a committed throughput estimate. The
gateway still sends the body, every keeping-up voter still receives it and
writes the same WAL bytes, and each follower also receives order packets.
Body lookup, short batches, cache eviction, and the tail of missing-body
repair can erase the gain. Test batched full-entry appends as the small-command
baseline, where removing payload fan-out saves less.

The current stream already has bounded reordering and exact-range repair;
both modes can share that recovery path. A/B with the same gateway, arrivals,
three voters, WAL policy, and commit window. Count leader, gateway, and follower
wire bytes and packets separately. Measure sustained committed goodput,
arrival-to-commit p99, and time spent waiting on missing bodies or orders.
Exercise independent loss on each stream, a slow follower, and a leader change
between body and order. Keep full-entry multicast as the baseline; add split
mode only if the leader bandwidth saving translates into a useful improvement
at the same durability and tail-latency budget.

## Node Configuration

### Run a three-node cluster locally

From the repository root, build once and start all three [example nodes](../examples/three-nodes/):

```sh
cargo build -p skiff-node
target/debug/skiff-node -c examples/three-nodes/node-1.toml &
target/debug/skiff-node -c examples/three-nodes/node-2.toml &
target/debug/skiff-node -c examples/three-nodes/node-3.toml &
wait
```

The nodes use UDP unicast on loopback. Node 1 has the shortest election timeout
and submits three commands after becoming leader. After six seconds, each
process prints its role, term, block indexes, and applied user-command totals.
On a fresh run, all three should report `commit_index=1 applied_index=1`
and `applied_commands=3`. Each node keeps its new log under `payload-v1`
inside its configured `data_dir`; older logs in the parent are not opened.
Rerunning recovers the block log and submits the three proposals again.

### Configure an individual node

Skiff reads `skiff.toml` from its working directory by default. Save one file
per node and use `--config` (or `-c`) to select a different path:

```sh
cargo run -p skiff-node -- --config node-1.toml
```

For example, `node-1.toml` for UDP unicast (the default):

```toml
node_id = 1
bind = "192.0.2.1:9000"
data_dir = "data/node-1"

[[peers]]
id = 2
address = "192.0.2.2:9000"

[[peers]]
id = 3
address = "192.0.2.3:9000"
```

A relative `data_dir` is resolved from the directory containing the TOML file.
Unknown keys and invalid settings fail startup before Skiff opens its data
directory.

For TCP, add `[transport]` with `mode = "tcp"` on all voters. The bind and
peer addresses are TCP listening endpoints; use the same address family.
Outgoing connections and queues are bounded per peer. A disconnect or a full
peer queue can lose Raft frames without blocking the other peers; Raft's
ordinary retries remain responsible for recovery. TCP does not use
`udp_socket_buffer_bytes`.

To encrypt and authenticate TCP replication, use `mode = "tcp-tls"` on all
voters. For example, on voter 1:

```toml
[transport]
mode = "tcp-tls"
ca_file = "pki/cluster-ca.pem"
cert_file = "pki/node-1.pem"
key_file = "pki/node-1.key"

[[peers]]
id = 2
address = "192.0.2.2:9000"
tls_cert_file = "pki/node-2-leaf.pem"

[[peers]]
id = 3
address = "192.0.2.3:9000"
tls_cert_file = "pki/node-3-leaf.pem"
```

Credential paths are relative to the TOML file. Use a dedicated CA, a separate
private key per voter, and leaf certificates valid for both TLS server and
client authentication. Each leaf needs the IP used by the other voters to
connect to it in an IP SAN. The local certificate file is leaf-first, followed
by any intermediates. Each peer pin file contains only that voter's leaf
certificate. Peers must have distinct pins. Rotation requires distributing
the new pins and coordinating restarts. Both sides verify the certificate
chain and pin; there is no plaintext fallback or TLS 0-RTT. Use separate
credentials per cluster.

`run_duration_ms` and `proposals` are optional top-level keys. Put them before
any table headers. Without them the node runs until stopped and has no startup
proposals. Timing overrides go in `[timing]`; omitted fields keep the defaults
shown here:

```toml
[timing]
election_min_ms = 300
election_max_ms = 600
heartbeat_ms = 100
```

`[performance]` sets separate byte budgets for the network, leader
admission, and disk. The replication window charges a fixed 10 bytes
plus the stored payload block size ahead of each peer's durable match
(ahead of quorum commit for multicast live data). It does not charge packet
headers or retries, and is independent of wire packing.
`uncommitted_bytes` uses the same charge ahead of quorum
commit. A new leader can admit one current-term entry past a full inherited
suffix so it can reestablish commit. An otherwise empty window can admit
one entry larger than its byte budget.

The WAL budgets count actual encoded record bytes, including alignment and
checksums. `wal_queue_bytes` includes submitted records, the group being
synced, and completions not yet drained. `wal_group_bytes` limits the record
bytes accumulated for one ordinary sync. Even an empty command uses a
nonempty WAL record. Defaults:

```toml
[performance]
replicate_before_sync = false
append_frame_bytes = 1452
replication_window_bytes = 16384
uncommitted_bytes = 262144
wal_queue_bytes = 262144
wal_group_bytes = 65536
replication_window = 32768
wal_group_delay_us = 0
```

For IPv4 UDP on a 1450-byte IP MTU, set `append_frame_bytes = 1422` on
every voter (20 bytes for IPv4 plus 8 bytes for UDP, with no IP options).
The cap includes Skiff framing and the payload block. Use a fresh cluster
or verify that existing encoded blocks fit before lowering the limit.
A 1422-byte frame fits a raw user command of up to 1362 bytes.

Raft indexes now count blocks. Compare application throughput using
`skiff.application.applied.commands` or
`skiff.application.applied.command_bytes` at the slowest voter, not the
block index multiplied by a presumed command size.

A bulk-throughput starting point for 32-byte commands can use:

```toml
[performance]
replication_window_bytes = 1376256
uncommitted_bytes = 2752512
wal_queue_bytes = 6291456
wal_group_bytes = 2097152
replication_window = 32768
wal_group_delay_us = 4000
udp_socket_buffer_bytes = 4194304
```

Set `replicate_before_sync = true` to test overlapping network replication with
the leader's local sync, using the same window, WAL groups, and commit contract.

`wal_group_delay_us` bounds how long the writer waits for another entry after
starting a group, up to 250 ms. The WAL group byte budget must fit in the
queue byte budget.
Large groups need enough replication and admission bytes to keep the writer
fed, and a longer delay can increase commit latency when the group fills slowly.
The optional socket buffer setting requests
that size in both directions; the kernel can cap it. When the runtime reads a
full receive batch and has room for more writes, it polls again without a
1 ms idle wait.

Remove `wal_prepare_ahead`, `wal_queue_entries`, and `wal_group_entries` from
older configs. The single ordered writer uses the WAL byte budgets.

The runtime groups consecutive writes into queue items bounded by
`wal_group_bytes`, charging actual encoded record sizes. It flushes
partial submissions at the end of each receive or proposal turn, before
polling storage, and before a barrier. Staged entries consume the same
writer byte credits as queued entries.

Size the replication window from the desired encoded replication byte rate
times the observed durable-ACK round trip. Size a WAL group from the desired
encoded WAL byte rate times the measured checkpoint time, then check
the additional delay allowed by the latency budget. Use `skiff.wal.group.bytes`
alongside `skiff.wal.sync.duration` to see actual group fill and final checkpoint
time. The group-duration metric also includes encoding, writing, and any segment
rotation. `skiff.network.frame_bytes.sent` counts encoded frames and retries
taken by the transport, before outer headers. For TCP that includes frames
discarded by a full or disconnected peer queue.

An instrumented three-node sync-first Mac loopback check used 128 MiB WAL
segments, a 4 ms group delay, and the bulk byte profile above. The narrow
variant divided all four byte budgets by four and left the entry ceilings
unchanged. Each row is one completed queued burst:

| Commands | Replication / WAL group budget | Committed entries/s | Payload Gbps | Admission-to-apply p50 / p99 |
| --- | --- | ---: | ---: | ---: |
| 524,288 × 32 B | 336 KiB / 512 KiB | 419k | 0.107 | 37 / 54 ms |
| 524,288 × 32 B | 1,344 KiB / 2 MiB | 1.08M | 0.275 | 49 / 71 ms |
| 65,536 × 1,368 B | 1,344 KiB / 2 MiB | 52.8k | 0.578 | 35 / 53 ms |

For 32-byte commands the narrow followers needed 95–97 WAL groups; the wide
followers needed 36 each. The same wide replication budget fits 32,768
32-byte commands or 998 1,368-byte commands per peer. Admission-to-apply
starts after admission credit is available, so the latency excludes waiting
for admission and the client's network hop.

### Where 32-byte command latency goes

Instrumented 524,288-entry bursts used the wide byte profile, 128 MiB WAL
segments, and three voters on Mac loopback. Ranges are from two runs; the
zero-delay disk row is a single run.

| Setting | Committed entries/s | Leader admission-to-apply p99 |
| --- | ---: | ---: |
| Disk, sync-first, 4 ms group delay | 1.04–1.10M | 61–75 ms |
| Disk, sync-first, 1 ms group delay | 938–940k | 79–83 ms |
| Disk, sync-first, zero group delay | 907k | 86 ms |
| Disk, replication during the leader sync, 4 ms group delay | 1.11–1.21M | 42–56 ms |
| Memory writer, 4 ms group delay (non-durable control) | 1.13–1.14M | 25–33 ms |
| Memory writer, zero group delay (non-durable control) | 624–666k | 33–36 ms |

In the 4 ms sync-first runs, the mean per-command critical path was **7 ms**
from admission to the start of its WAL write (queue and group formation),
**9–10 ms** in leader WAL service, and **30–32 ms** from local durability to
leader apply. The last interval includes replication scheduling, transfer,
follower queueing and sync, the ACK, and commit. Checkpoint sync accounted for
about 90% of aggregate WAL service time on each voter, excluding group
formation. The placeholder application's `apply` calls consumed less than
0.6 ms in total per node across each burst. Replication during the leader
sync overlapped the two sides of the durable path; leaders still required
their own durable prefix and a durable quorum to commit.

Removing the group timer in the memory control produced roughly 46k–52k
completion groups per follower per burst versus 90–92 with the timer. A
separate one-second wall-clock stack sample of the zero-delay memory path
frequently caught `sendto`, `recvfrom`, and semaphore waits. That sample
identifies work to profile in the socket and wakeup paths; it does not give
CPU shares for the disk configuration. For this workload, removing the
timer increased completion traffic enough that lower batching wait did not
translate into higher throughput.

### What overlaps in the 32-byte pipeline

A separate trace matched WAL groups by log-index range on the three-node Mac
loopback setup. Across two sync-first bursts, **90–93%** of the leader's WAL
sync-call time overlapped a follower sync call, but **zero entries** had
their leader and follower sync calls overlap: the leader was syncing newer
entries while the followers synced older ones. Also, **72–85%** of sampled
leader writer submissions and **55–72%** of sampled follower submissions
occurred while that node's writer was in its previous sync call (sampling
every 256th entry).

With replication during the leader sync, **19–28%** of sampled follower
writer submissions happened before the leader's sync call for those entries
ended. **9–11%** of entries per follower had their leader and follower sync
calls overlap for the same indexes. The trace measures overlapping
process-level calls on a shared filesystem, not device-level I/O
concurrency. These traces used the serial WAL writer: the runtime could
queue new entries during sync, but the writer assembled and encoded the
next WAL group only after that sync returned.

An A/B of the former prepare-ahead writer used the wide byte profile, 4 ms
delay, sync-first replication, and two 524,288-entry bursts with 32-byte
commands per setting. With preparation enabled, **91–97%** of sampled
encodes happened during the previous group's sync call (one sample per 16
entries). All nodes finished all four runs.

| WAL path | Committed entries/s | Admission-to-apply p99 | Leader time inside checkpoint syncs |
| --- | ---: | ---: | ---: |
| Serial | 1.07–1.21M | 56–68 ms | 222–235 ms |
| Prepare ahead | 888–945k | 75–78 ms | 468–520 ms |

Preparation moved encoding off the serial path, but the prepared runs had
more checkpoints and spent longer in those calls on the shared filesystem.
The single ordered writer is now the only runtime WAL path.

### Isolating shared-filesystem checkpoint cost

A WAL-only Mac control wrote 524,288 32-byte commands in 32 groups of 16,384
entries (1 MiB of encoded records per group), with one checkpoint per group.
A single writer reached **1.84–2.50M entries/s** in two runs. With three
independent writers on the same filesystem, each writer reached
**0.99–1.10M entries/s** across two runs, with no networking or Raft. The
aggregate checkpoint call time per writer rose from **144–148 ms** to
**393–460 ms**. For scale, two three-voter sync-first Raft bursts on that
host reached about **1.10M entries/s**. This measures contention in the
shared-filesystem durable path, not the drive's sequential bandwidth or
the behavior of three nodes on separate drives.

A separate APFS test on the Mac's internal Apple AP0512R SSD measured
**3.94–4.76 GB/s** for one sequential file and **2.13–3.22 GB/s aggregate**
for three. Each file was preallocated, written in 4 MiB chunks with
`F_NOCACHE`, and synced once after 384 MiB. A separate 192 MiB-per-stream
Skiff WAL sweep used 64-byte records (32 command bytes plus framing) and a
checkpoint after every group. Three streams reached **202–213 MB/s** with
1 MiB groups, **396–401 MB/s** with 2 MiB groups, and **2.49–2.52 GB/s**
with 16 MiB groups. Rates are aggregate across the three files. The WAL
test includes record encoding and publication, but no Raft or networking.

The longer three-stream sweep wrote 768 MiB per WAL file without rotation.
The raw control wrote 640 MiB per file with one final sync.

| Three-stream operation | Aggregate throughput | WAL sync p99 |
| --- | ---: | ---: |
| Raw sequential, one final sync | 2.21–2.31 GB/s | — |
| WAL, sync every 2 MiB | 0.384 GB/s | 23.9 ms |
| WAL, sync every 4 MiB | 0.952 GB/s | 18.8 ms |
| WAL, sync every 8 MiB | 1.60 GB/s | 16.7 ms |
| WAL, sync every 16 MiB | 1.80–1.86 GB/s | 21.2–22.4 ms |
| WAL, sync every 32 MiB | 1.63–1.93 GB/s | 30.4–57.2 ms |
| WAL, sync every 64 MiB | 2.00 GB/s | 50.6 ms |
| WAL, one final sync | 2.33 GB/s | — |

Ranges are two trials; single values are one trial. The raw control and
final-sync WAL control measure bulk file writes and do not represent normal
commit latency. The short 16 MiB burst was faster than the longer run.
The WAL-only sweep allows groups larger than the current Raft flight limits
can ordinarily supply for small commands.

### Filling larger groups in Raft

Three durable UDP unicast voters on Mac loopback processed 1,048,576
queued 32-byte commands per trial. The old and new receive paths used the
same settings within each row. The new path handles in-order appends from
the established leader without allocating per-entry effects, and processes
up to 256 receive work items per turn instead of 64. Latency is measured
from admission to apply on the leader; ranges are from two trials.

| WAL group cap and mode | Old commands/s | New commands/s | New p50 / p99 | New UDP buffer drops |
| --- | ---: | ---: | ---: | ---: |
| 2 MiB, sync-first | 1.22M | 1.31–1.34M | 40–41 / 56–67 ms | 0 |
| 2 MiB, early replication | 1.24–1.34M | 1.42–1.45M | 32–34 / 48–52 ms | 0 |
| 8 MiB, sync-first | 0.81–1.23M | 0.97–1.36M | 149–197 / 249–357 ms | 0 |
| 16 MiB, early replication | 0.72–0.88M | 1.02–1.19M | 192–195 / 401–482 ms | 4,582–5,685 |

The 8 and 16 MiB profiles used batched writer submissions and group delays
of 60 and 150 ms, respectively (4 ms at 2 MiB). At 16 MiB the leader averaged
12.8 MiB per checkpoint and spent 21–25 ms total inside checkpoint sync calls
versus 400–416 ms with the faster 2 MiB early-replication profile. The 16 MiB
profile sent 105–109 MB of encoded frames versus 71–72 MB at 2 MiB. Fewer syncs
alone did not improve committed goodput under the larger burst and retry load.

With two seconds of paced input at 1.0M commands/s, there were no UDP buffer
drops. The 2 MiB early-replication profile applied all 2M commands at
875k/s, including drain time, with scheduled-to-apply p50/p99 of 18/400 ms.
The 16 MiB profile applied them at 904k/s with 135/402 ms latency. At 1.4M/s
offered, the 2 MiB profile finished at 1.10M/s with 23/579 ms latency in one
trial; the other reached 2.08M of 2.8M commits by the 4.7 s process deadline.
These are in-process offered-load tests, with no external client or physical
network.

### UDP socket batching

Linux uses `sendmmsg` and `recvmmsg` for batches of up to 32 datagrams per
syscall, with the single-datagram path for singleton calls. Both Linux and
macOS receive into shared buffer allocations; each frame retains its slice
without another payload copy.

In an arm64 Linux VM, a transport-only loopback test sent and received
320,000 1,452-byte datagrams on one thread. With 32 datagrams per turn,
three trials improved from **455–458k to 667–669k datagrams/s**. With one
datagram per turn, throughput was **447–452k versus 450–457k datagrams/s**.

Two Mac three-voter unicast bursts of 1,048,576 32-byte commands per build
isolated the portable buffer change. With 2 MiB groups and early replication,
the old path applied **1.31–1.41M commands/s** and the new path applied
**1.51–1.54M/s** at **31–32 ms p50 / 50–53 ms p99** admission to apply.
Neither dropped packets at 2 MiB. At 16 MiB, both paths still dropped
packets and throughput varied across runs. These tests do not establish
the effect of Linux syscall batching on durable Raft over a physical link.

### Pacing UDP replication

Set `[performance] udp_pace_mbps` to pace UDP appends and ordered
heartbeats independently of the replication window and WAL group size.
The rate covers the node's aggregate sends, counting every unicast copy
and estimating 70 bytes of overhead per frame for tagged IPv4 Ethernet.
Each multicast data or repair frame is charged once at the sender,
regardless of how many followers receive it.
The runtime releases up to 32 frames per paced batch. Votes, ACKs,
receipts and gap requests don't wait behind a paced batch. Pacing is off
by default. The paced queue charges encoded bytes plus queue metadata
against a 32 MiB budget. Overflow is counted in `skiff.network.paced_queue.drops` and recovered
through ordinary Raft retries.

The UDP pacer preserves its schedule after a slightly late wake. Each
paced batch can recover at most half its own wire time, so idle time
cannot build up credit for a large burst. Remove `udp_pace_schedule`
from older configs; the pacer uses the former `catch-up` behavior.
`skiff.network.paced.send_lateness.duration` measures missed deadlines
for sends that leave additional frames in the queue.

For the same million-command Mac UDP unicast burst at a 16 MiB WAL group
cap, two unpaced runs applied **1.03M commands/s**, with **2,569–4,135**
kernel buffer drops and **433–456 ms** admission-to-apply p99. A
**1,200 Mbps** aggregate pacing target applied **1.18–1.24M/s** with
**157–188 ms p50 / 251–313 ms p99** and no kernel or paced-queue drops.
At 800 Mbps, the 16 MiB workload completed at just **0.59–0.66M/s** and
overflowed the paced queue. At 400 Mbps both trials missed the deadline.
The slower targets allowed retries to build up behind unsent appends.
The unpaced 2 MiB profile remained fastest on this host at **1.46–1.47M/s**.
The pacing rates are loopback settings; they are not measured link rates.

When a paced queue holds at least a quarter of a heartbeat interval's
worth of wire time, the leader now sends priority empty appends instead
of starting another full-window retry on that tick. Keepalives are
coalesced by peer, and gap requests can still trigger targeted repair.
After at most three deferrals, the next tick runs the existing retry even
if the queue is still busy. This is a bounded queue heuristic; it does
not track when each log range actually reached the UDP socket.

The multicast comparison used three voters on an arm64 Linux Docker
bridge, separate file-backed WAL directories in the same VM, and the
same 1,048,576-command burst with early replication. Live and repair
data used the multicast group; ACKs and gap requests were unicast.
The multicast sender was paced at half the unicast rate for each WAL
profile, since unicast sends two copies to the two followers. These
targets match the nominal replication rate before repairs. The VM
reported `SO_RCVBUF = 425984` after a 4 MiB request. An internal
Docker bridge did not deliver multicast data in this setup; the test
used a standard bridge without publishing any ports.

| WAL group cap | UDP mode / pacing target | Leader apply rate | Leader encoded MB | Admission-to-apply p99 |
| --- | --- | ---: | ---: | ---: |
| 2 MiB | Multicast / 500 Mbps | 1.16–1.34M/s | 38–58 | 81–214 ms |
| 2 MiB | Unicast / 1,000 Mbps | 0.85–1.20M/s | 76–80 | 118–234 ms |
| 16 MiB | Multicast / 600 Mbps | 0.26–0.32M/s | 127–148 | 2.69–3.47 s |
| 16 MiB | Unicast / 1,200 Mbps | 0.33–0.35M/s | 203–214 | 2.26–2.44 s |

All measured paced bursts completed on the leader (three trials per
mode at 2 MiB and two at 16 MiB); one 2 MiB multicast trial ended with a
follower behind the leader. At 2 MiB, multicast halved the median leader
traffic (38.7 versus 76.8 MB), with similar median throughput. At 16 MiB
both modes dropped packets in the kernel and overflowed the paced queue.
Multicast cut the leader's traffic but did not remove receiver pressure
or retry buildup. These are single-host VM results, not physical-network
goodput measurements.

An 8 MiB follow-up used the same burst and early replication with a 60 ms
group delay. It completed all commands at **0.45–0.58M/s multicast** and
**0.39–0.61M/s unicast**, across four runs per mode. The pacing targets
were 500 and 600 Mbps for multicast and 1,000 and 1,200 Mbps for unicast.
Multicast p50/p99 admission to apply was **521–680 / 1,077–1,307 ms**
and the leader sent 78–99 MB. It averaged about 5.8–6.4 MiB per WAL
checkpoint. Three of the four multicast trials had no sender-queue
drops; the fourth dropped 1,517 frames. The followers still dropped
2,244–5,822 frames combined across the trials. At 8 MiB the tail was
shorter than at 16 MiB, but 2 MiB was still considerably faster.

Holding the 8 MiB cap, windows, and multicast pacing target at 500 Mbps,
two trials per setting varied the partial-group delay:

| Leader / follower delay | Leader apply rate | Admission-to-apply p99 |
| --- | ---: | ---: |
| 60 / 60 ms | 0.46–0.50M/s | 1.16–1.31 s |
| 60 / 20 ms | 0.42–0.54M/s | 1.21–1.78 s |
| 60 / 4 ms | 0.39–0.57M/s | 1.17–1.96 s |
| 4 / 4 ms | 0.43–0.58M/s | 1.13–1.72 s |

With a 60 ms leader delay, lowering the follower delay from 60 to 4 ms
increased the checkpoints per follower from 15–17 to 91–124 with no
consistent p99 improvement. This varied the timer for all partial groups;
it did not test a checkpoint triggered specifically by a replication gap.

In a follow-up A/B on the same bridge, the new build combined bounded
retry deferral with an extra socket poll after draining a saved receive
batch. The workload and pacing targets were unchanged within each row.

| WAL cap / pacing | Leader apply rate, old → new | Admission-to-apply p99, old → new | Leader encoded MB, old → new |
| --- | ---: | ---: | ---: |
| 2 MiB / 500 Mbps | 1.12–1.20 → 1.36–1.48M/s | 145–191 → 60–66 ms | 38–58 → 37 |
| 8 MiB / 500 Mbps | 0.30 → 0.56M/s | 2.48 → 0.99 s | 133 → 64 |
| 16 MiB / 600 Mbps | 0.34–0.42 → 0.73–0.77M/s | 1.99–2.38 → 0.78–0.89 s | 103–130 → 58–77 |

There were two trials per build at 2 and 16 MiB and one at 8 MiB. All
leaders applied the whole burst. One old 2 MiB follower was still behind
at the deadline; all new followers completed. The 16 MiB sender's queue
drops fell from 17.3–17.4k to zero; combined follower buffer drops fell
from 6.7–7.5k to 2.1–2.6k. A separate 8 MiB trial of smaller pacing
quanta, with retry deferral but before the receive repoll fix, reached
0.34–0.36M/s at 8 frames, 0.46–0.54M/s at 16 frames, and 0.53–0.57M/s
at 32 frames (two trials each). Smaller quanta were not a throughput
win on this VM.

UDP receive can hold one raw batch (up to 64 datagrams) while the WAL
writer is blocked, in addition to the remainder of one decoded packet.
The runtime still waits for write credit before delivering any of those
messages to Raft. `skiff.network.receive.storage_blocked` reports time
spent in timed storage polls while gated, labeled by barrier, entry
credit, or byte credit. `skiff.network.outbound.oldest_sent.duration`
measures the oldest frame in the prefix accepted by each transport
send, from runtime enqueue to handoff.

A more eager read-ahead prototype was A/B tested at 2 and 16 MiB in the
same VM. Across both followers and all eight runs there was no timed
receive wait for entry or byte credits; hard-state barrier waits totaled
at most 16 ms per follower. The prototype never read ahead while the
followers were storage-gated and did not show a repeatable throughput win.
The runtime only prefetches past a retained decoded tail when the writer
is actually blocked. A stalled-writer test exercises that path directly.

Exact periodic replay deduplication was also tested using the destination,
term, and packet's log-index range. Suppressing a packet while an identical
range was queued or had recently been accepted by UDP dropped 3–10.5k
replay candidates in 16 MiB trials, but did not improve apply p99
consistently and made both 2 MiB trials slower. It was not shipped. UDP
acceptance is not evidence that the follower has the data, and equality
of frame ranges does not identify all partially overlapping repairs.

Priority alone sent no targeted repairs in an initial burst sweep. With
index hints from discarded out-of-order packets, renewed requests on
empty appends, and the byte-based repair cap, the 16 MiB multicast leader
sent 17–26 priority repairs per trial. In two matched bursts per build,
the old path reached 0.52–0.61M/s at 1.27–1.31 s p99; the new path reached
0.60–0.77M/s at 0.89–1.34 s p99. The one 8 MiB comparison was slower with
the new path (0.56 versus 0.74M/s), with similar p99. These are variable
results, not an across-the-board throughput gain.

A two-second open-loop multicast control at 1.30M commands/s offered
used the same 2 MiB cap and 700 Mbps pacing target with both storage
backends. Delivered goodput includes drain time; latency is measured
from scheduled arrival to leader apply:

| Storage | Leader applied goodput | p50 / p99 |
| --- | ---: | ---: |
| File WAL | 1.01–1.28M/s | 8–17 / 34–597 ms |
| In-memory control | 1.16–1.30M/s | 4–5 / 13–248 ms |

All leaders applied the full 2.6M commands. One file-backed follower
was still at 0.96M and 1.39M applied at the two run deadlines; both
memory-backed followers finished each run. The memory control removes
WAL encoding, writes, and syncs, so the comparison measures the cost of
the file-backed path in this VM, not the physical disk limit.

### Durable bursts with Docker LGTM

Three ARM64 Linux voters on the same Docker Desktop VM processed bursts
of 2,621,440 queued 32-byte commands with file WALs. All runs below used a
20 ms heartbeat, 4 ms WAL group delay, and early replication; WAL group
and replication window sizes were swept together. Commit timing runs from
the last zero leader-tail sample to the first sample showing full commit,
with 100 ms production OTLP exports to Docker LGTM. This measures queued
burst goodput, not scheduled or socket-to-ACK latency.

| Transport / WAL cap / pacing target | Trials | Leader commit (M commands/s) | Last voter commit (s) | Leader encoded egress (MB) |
| --- | ---: | ---: | ---: | ---: |
| Multicast / 2 MiB / 700 Mbps | 2 | 1.25–1.53 | 2.57–2.77 | 142–152 |
| Multicast / 2 MiB / 750 Mbps | 2 | 1.38–1.54 | 2.14–3.13 | 133–182 |
| Multicast / 4 MiB / 700 Mbps | 3 | 0.64–1.38 | 1.96–4.71 | 118–272 |
| Unicast / 2 MiB / 1,500 Mbps aggregate | 2 | 1.01–1.38 | 2.00–2.61 | 221–270 |
| TCP / 2 MiB | 2 | 1.19–1.38 | 1.93–2.28 | 180–182 |

The fastest repeated multicast setting for leader commit was 2 MiB at
750 Mbps (44–49 MB/s of committed payload). TCP had the tightest
all-voter finish across its two trials. In the 750 Mbps multicast runs,
when the leader first showed full commit, the slow follower lacked
626k–1.71M accepted entries, had at most 13k accepted but not durable,
and had applied its durable prefix. Neither follower recorded more than
88 UDP receive-buffer drops in either run. A small number of drops can
coexist with a large replication backlog and substantial replay traffic;
the traces do not attribute every missing range to a kernel drop.

In a follow-up at 2 MiB and 750 Mbps, briefly pausing either follower
made that voter finish last. The first two blackouts lasted 208–225 ms,
including Docker's resume latency. Between resume and leader commit,
the paused voter accepted 0.43–0.60M entries/s; after leader commit it
accepted 1.24–1.26M/s. At leader commit it still lacked 1.31–1.39M
entries, with at most 20k accepted but waiting for local durability
and no durable-but-unapplied backlog. The unpaused control also showed
a replication backlog. In a later repeat, the paused voter overtook the
other follower; the blackout does not determine which voter finishes last.

Eight clean repeats at the same settings crossed follower startup order
and IP assignment, with two trials per combination. Voter 2 finished
last five times and voter 3 three times, always 0.55–1.17 s apart.
Repeating the original layout switched the lagging voter from 3 to 2,
and the two repeats with both startup order and IPs swapped also
switched. The slow follower lacked 0.69–1.59M accepted entries at leader
commit, with at most 13k awaiting durability. In one run voter 3 fell
1.17 s behind voter 2 despite recording only seven UDP receive-buffer
drops; the drop total alone cannot identify which hole drove the lag.

Multicast live batches advance with quorum commit. A follower behind a
hole can retain at most 256 nearby entries and records a gap hint for
farther-ahead entries. It asks the leader for the missing range to
advance its contiguous prefix. In the old periodic-repair build, repair
shared the paced queue with live data. With retry deferral disabled, three
blackout trials filled the roughly 32 MiB queue and dropped 51k–97k frames
there. The leader sent 434–448 MB but committed only 779k–884k of 2.62M commands by the 8 s
deadline. With at most one deferred tick instead of three, both trials
completed, but last-voter finish was mixed compared with stock and leader
egress was higher (194–224 MB versus 179–200 MB in four stock blackout
trials). Those experiments leave the default unchanged and motivate
bounding the bytes of repair work queued alongside live traffic.

For a nearby hole, prioritise the oldest missing range and coalesce overlapping
requests. Keep both reorder and repair queues bounded by bytes. If a voter
falls outside the live window, catch it up at a controlled rate without
changing quorum membership. [NORM](https://www.rfc-editor.org/rfc/rfc5740.html#section-5.2)
bounds the window it will repair; [Aeron Archive](https://github.com/aeron-io/aeron/wiki/Aeron-Archive)
can replay older data and merge back into live. [HovercRaft §6.3](https://marioskogias.github.io/docs/hovercraft.pdf)
limits outstanding requests before multicast rather than relying on drops and
repair for backpressure. A follower that cannot replay faster than the live
stream is growing needs a snapshot or more repair capacity, or the leader must
reduce live admission if an operator requires it to catch up within a bound.

At 800k scheduled 32-byte commands/s, with the same multicast profile and
250 ms OTLP exports, the leader and both followers tracked the offered rate
through 15 s. From seconds 5 to 15 all three applied about 8.0M commands.
The planned 60 s trial ended early when Docker OOM-killed the leader at a
2,200 MiB container limit. A separate 12 s run completed; all voters
applied 9.6M entries within 12.16 s of offer start and neither follower
reported UDP receive-buffer drops. Proposal generation was paced in the
benchmark build; replication, WAL, and application paths were unchanged.

File-backed nodes now keep a hot tail for replication and apply. After
application completes, the core trims older applied entries in batches;
the trim is triggered by 131,072 applied entries or 16 MiB of nominal
replication bytes and retains at most 65,536 applied entries / 8 MiB.
Unapplied work is separate. The WAL stores the full durable history and
uses one seek position per 256 records plus segment starts and a single
bounded read page. Recovery validates the log without retaining the old
commands, and replays a cold application prefix in bounded batches.
`skiff.log.hot.entries` reports the hot tail size. A failed cold read
stops the node rather than emitting a vote or append reply based on it.

The 800k/s run with the WAL-backed hot tail completed all 48M commands
on each voter. The last voter showed full apply 60.22 s after offer
start; Docker reported a sampled peak working set of 120 MiB per voter.
In a repeat with a 204 ms pause at second 20, the leader and healthy
follower applied all 48M. The paused follower ended at 41.28M at the
68 s runtime deadline: memory stayed bounded, but multicast repair
still could not keep pace with live traffic. The largest sampled hot
tail was 196k entries including unapplied work.

At 1.0M scheduled commands/s for 60 s in one clean repeat (2 MiB WAL
group cap, 750 Mbps multicast pacing, 20 ms heartbeat), all three voters
applied all 60M commands. Each applied approximately 1.00M/s over seconds
10–55. The first full-apply samples were at 60.07 s for the leader and
60.12 s for each follower, with 250 ms exports. Each WAL published
3.84 GB of encoded records, and the highest sampled container working
set was 117 MiB. This was a same-host Docker run with healthy voters and
an in-process paced generator; its sample timing is not client ACK latency.

At 1.2M/s with the same profile, the first 60 s offer window scheduled
72M commands. Both followers tracked the leader through roughly second 15.
By second 60 the leader had committed 60.74M and the slow follower had
applied 40.28M. The fixed runtime deadline ended the attempt with 66.41M
committed by the leader and 44.35M applied on the slow follower, so it
cannot be used to measure completed catch-up. Its backlog was almost
entirely missing entries, rather than application or queued WAL work.

The repeat kept all voters online after the offer window until LGTM
confirmed 72M applied on each. The leader had committed 47.85M at second
60 (0.80M/s including startup). It and voter 2 finished at about
98.9 s, and voter 3 finished at 145.6 s. That is about 86 s of drain
after the offer window and 0.49M commands/s through all-voter completion.
The leader sent 6.77 GB of encoded frames across the full run.

At leader completion, voter 3 was missing about 20.84M entries and
had no accepted-but-undurable backlog in the last sample. During the
remaining 46.8 s, the leader handed off 1.62 GB of encoded frames and
voter 3 spent about 4.45 s in checkpoint sync calls. Voter 3 applied
753k/s from seconds 99–120 and 187k/s from seconds 120–145, even after
live traffic stopped. The slower phase therefore cannot be explained
by competing live frames alone. The cold-history load counters on
**WAL and transport** separate page loading and decoding on the Raft
thread from checkpoint syncs on the writer.

With TCP and the same offered rate, durable storage and WAL profile,
all three voters reached full apply at 61.1 s and the leader sent
4.99 GB. Each TCP voter spent about 18 s in checkpoint sync calls:
more than on multicast, despite a much shorter run. This isolates the
large difference to the replication path on this host.

In a 20 s TCP rate sweep with the same all-voter completion rule:

| Offered (M commands/s) | Leader commit, seconds 5–20 (M/s) | Last voter applied full workload (s) | Encoded leader egress, seconds 5–20 (Mbps) |
| ---: | ---: | ---: | ---: |
| 1.40 | 1.40 | 20.15 | 795 |
| 1.60 | 1.60 | 20.25 | 926 |
| 1.80 | 1.65 | 21.69 | 914 |

At 1.80M/s offered the leader was about 2.7M commits behind the schedule
at second 20. Through all-voter completion this trial delivered 1.66M/s.
Encoded bytes are measured before outer network headers. The Docker
network shares a host and does not establish a physical 1 GbE ceiling.

The 60 s TCP repeat at 1.60M/s offered did not sustain the short-run
rate. At second 60 all three voters had applied 85.11M of 96M entries.
They stayed together through completion at 86.4 s, or 1.11M/s including
drain. Mean checkpoint sync grew from 1.6–2.1 ms in the first 20 s to
28–40 ms during the drain, consuming 82–86% of each writer's wall time.
Leader egress also fell from about 860–890 Mbps to 530–560 Mbps. This
long run exposed storage pressure, rather than a single slow TCP voter.
The 1.40M/s 60 s repeat reached 82.08M leader commits during the offer
window, then all voters applied all 84M by 62.14 s (1.35M/s including
drain). It was the highest delivered rate in the one-minute TCP trials.

In a separate instrumented 20 s multicast trial at 1.20M/s, a 213 ms
pause introduced a receive gap on voter 3. After the leader committed
the last entry at 21.06 s, voter 3 had 10.39M entries left, all outside
its accepted prefix, and took a further 10.21 s to finish. During that
tail the leader loaded 42,491 cold WAL pages in 1.18 s, while the
follower spent 1.26 s in checkpoint sync. These are separate clocks
that can overlap. Cold page reads are material, but neither they nor
sync time alone explains the drain.

Set a lag budget from the desired write failover time. The oldest
leader-committed entry the follower has not made durable gives the lag
age. Translate a time-to-heal budget into bytes using measured spare
repair goodput; under continuing load that is the useful repair rate
minus the live rate if the follower is no longer retaining new data.
If spare goodput is zero or negative, the gap cannot close at that load.
In a three-voter cluster, a persistently stale third copy calls for
restoring redundancy while the existing quorum is still healthy.
In the 145.6 s multicast run, voter 3 passed one second of durable lag
at second 6 and five seconds at second 12, measured from the first
samples crossing each log position. These thresholds would have
flagged the trouble well before the end of the offer window.
As an initial operational budget, warn at a sustained one-second
durable lag and act at five seconds if the gap is still growing:
reserve repair service or reduce admission until it shrinks. These
are starting thresholds, not a promise of five-second recovery or
a change to Raft quorum membership.

The multicast bandwidth panel splits original live bytes, targeted
gap repair and periodic replay at UDP handoff. In four Docker trials
at 1.0M commands/s for 10 s with a 450 Mbps pacing target, a single
data datagram was discarded on voter 3 after about 2M entries. All
voters finished by 10.18 s. Live data cost about 331 MB per run, and
periodic replay accounted for 15–30 MB; only about 1–2 kB went to
targeted repair. Raising the reorder cap from 256 to 4,096 entries
with the same byte cap did not improve completion in the two trials
per setting.

In four more Docker trials, the leader was offered 1.20M commands/s
for 12 s at the same 450 Mbps pacing target. One follower was paused
for about 200 ms. The experimental build limited periodic replay to
256 KiB per retry per far-behind follower while the leader had
uncommitted entries. The cap did not apply to a follower within one
replication window of the commit frontier.

| Build (two runs each) | Leader commits at 12 s | Replay sent by 12 s | Leader finished | Last voter finished |
| --- | ---: | ---: | ---: | ---: |
| Baseline | 8.57–8.74M | 197–206 MB | 21.05–21.30 s | 26.29–26.77 s |
| Experimental cap | 11.80–11.83M | 122–129 MB | 14.54–14.55 s | 25.73–25.78 s |

Both builds sent about 475 MB of original live data by completion.
Baseline periodic replay alone sent 558–573 MB; the cap shifted enough
bandwidth back to live replication to finish the leader about 6.5 s
earlier. The paused voter was further behind at that point, and the
all-voter finish improved by only about a second. Keep this cap out of
the default: a replacement needs to spend repair bandwidth on the
oldest missing ranges and reserve enough for durable lag to shrink.
When measured catch-up cannot gain on live writes, reduce admission.
Test with both one lagging voter and a loss that affects the quorum.
The [five-voter multicast recovery design](MULTICAST_RECOVERY.md)
describes the proposed scheduler, replay handoff, and link budgets.

For a completed benchmark, stop offering at the specified duration but
keep all voters alive until each voter has applied the full workload.
Use `skiff.log.apply.index` by voter to gate shutdown, and report the
offered-window rate and the additional all-voter drain time separately.
If the watchdog expires, record an incomplete run with the last reported
frontiers rather than treating a stopped process as a successful finish.

A local proposal hands its persistence write directly to the writer.
The transport and receive loop reuse their receive and append-batch queues,
and quorum selection reuses its match-index buffer. Plain UDP commands
slice their owned frame without a separate allocation or copy for each body.
In an instrumented comparison at 600k/s for 8 s (4.8M commands, batched
generator input), reuse took leader allocator calls from 453k to 416k
and follower calls from about 360k to 180–181k each. Both versions already
used direct proposal submission. These are process-wide allocation and
reallocation calls, including the generator and telemetry, rather than
OS syscalls or a CPU profile. Owning receive buffers, encoding outbound
frames, and preparing apply/effect batches still account for allocations.

No WAL segments were overwritten. Retire segments only after a durable
application snapshot is recoverable. A follower behind the retained log
then needs snapshot installation, as in
[etcd's Raft log retention](https://etcd.io/docs/v3.5/op-guide/maintenance/#raft-log-retention).

### Batching the runtime-to-writer handoff

With 524,288 queued 32-byte commands and the wide sync-first profile,
`wal_batch_submissions` reduced queue items from about 524,000 to 8,200–8,650
per node. The following are ranges from two completed bursts per setting:

| Writer / group delay | One write per queue item | Batched queue items |
| --- | ---: | ---: |
| File / 4 ms | 1.09–1.10M entries/s | 1.03–1.18M entries/s |
| File / zero | 922–969k entries/s | 928–988k entries/s |
| Memory / 4 ms (non-durable) | 1.12–1.24M entries/s | 1.21–1.22M entries/s |
| Memory / zero (non-durable) | 680–690k entries/s | 1.29–1.36M entries/s |

In the zero-delay memory control, batched handoff also reduced follower
completion groups from roughly 47k–49k to 6.4k–6.6k per burst, and leader
admission-to-apply p99 moved from 5.1–6.5 ms to 2.0–4.8 ms. The durable
results vary in direction across the matched runs. Those trials used a
64-write handoff; the current handoff uses encoded bytes.

A local three-node UDP loopback sweep of the previous two-sync WAL with 65,536 queued 1,368-byte proposals
and a fixed 8,192-write queue measured these medians over three runs per profile:

| WAL group cap | Per-peer window | Committed Gbps | Admission-to-commit p99 |
| ---: | ---: | ---: | ---: |
| 512 | 1,024 | 0.229 | 1,811 ms |
| 1,024 | 2,048 | 0.404 | 954 ms |
| 2,048 | 4,096 | 0.552 | 783 ms |
| 4,096 | 8,192 | 0.546 | 610 ms |

The timer started at leader admission, so it excludes proposals still waiting
in the startup input queue. This is a saturated burst on a single filesystem,
not interactive latency or a prediction for separate RK1 disks. The 2,048
profile averaged about 6.4 ms in the leader's data sync and 6.5 ms in its header
sync.

In a paired repeat with the 2,048-entry cap, the single-sync format raised
median throughput from **0.546 to 0.616 Gbps** and reduced admission-to-commit
p50 from **521 to 443 ms** and p99 from **817 to 763 ms**. These were three
Mac loopback runs per format with the same transport and queue settings.

An instrumented three-node run of the single-sync bulk profile compared
receipts off and on (three 65,536-entry bursts per setting, 1,368-byte
commands, 100 ms heartbeat). Median leader data sends above the 131,072 required
unicast deliveries fell from **57,178 to 43,008**. The two followers together
sent a median **2,262 receipts**, while successful durable responses dropped
from **57,448 to 42,625**. No append was rejected and all nodes applied the
full log in all six runs. Median committed goodput was **0.612 vs 0.678 Gbps**,
and admission-to-apply p99 was **761 vs 580 ms**. One enabled run fell to
**0.259 Gbps** and **1,812 ms p99** with more retries than any disabled run.

After adding receipt-based probes for lost durable ACKs, a second Mac loopback
comparison used 196,608 entries per burst and 256 MiB WAL segments so the runs
crossed a rotation. Across three runs per setting, the median number of extra
data sends fell from **196,608 to 136,195** and combined follower durable
responses fell from **171,289 to 120,803**, with **6,714** receipts sent.
Median committed goodput rose from **0.571 to 0.624 Gbps**; admission-to-apply
p99 fell from **2,646 to 2,240 ms**. All nodes applied the full log in all
runs. These are saturated loopback bursts; all three enabled runs sent fewer
extra data packets and had a lower p99 than all three disabled runs. These
comparisons used a temporary switch; receipts are now part of the wire protocol with no
configuration option. Remove `append_receipts` from older TOML configurations.

A three-node Mac UDP loopback comparison sent 65,536 queued 32-byte commands
with sync-first replication, a 4,096-entry window, an 8,192-entry writer queue,
up to 2,048 entries per WAL group with a 1 ms delay, 16 MiB WAL segments, and
requested 4 MiB socket buffers. Every voter applied the entire burst in **2/3**
single-entry v5 runs and **3/3** batched v6 runs within 4.5 seconds. Medians
among completed runs:

| | Single-entry v5 | Batched v6 |
| --- | ---: | ---: |
| Committed entries/s | 73,563 | 153,473 |
| Leader UDP packets sent through final leader apply, including control and retries | 163,540 | 4,289 |
| Leader admission-to-apply p50 / p99 | 220 / 378 ms | 79 / 125 ms |

These are saturated loopback bursts with no client network hop; they do not
measure sustained physical-network goodput or client latency.

A v6 follow-up kept the 65,536-command UDP workload and used 32 MiB WAL
segments. Ranges below cover two completed runs per setting:

| Storage and pipeline | Committed entries/s | Admission-to-apply p99 |
| --- | ---: | ---: |
| Disk; 4,096 window, 8,192 writer credits, 2,048 max group, 1 ms delay | 146k–175k | 100–112 ms |
| Memory writer; same pipeline (**non-durable control**) | 686k–772k | 20–23 ms |
| Disk; 8,192 window, 16,384 writer credits, 8,192 max group, 1 ms delay | 273k | 125–131 ms |
| Same wide disk pipeline, zero group delay | 251k–264k | 113–134 ms |
| Same wide disk pipeline, 1 ms delay and `replicate_before_sync = true` | 259k–304k | 125–134 ms |

The wide sync-first configuration roughly halved follower group counts from
34–37 to 17–18 per burst (excluding the hard-state barrier). Checkpoint syncs
accounted for 57–70% of the followers' measured time inside WAL groups at the
wide setting; that fraction excludes queueing and time between groups.

In a separate sweep with 524,288 queued 32-byte commands, 96 MiB segments,
and the same three-node UDP loopback setup, all voters applied every command:

| Replication window / writer credits / max group | Group delay | Committed entries/s | Payload Gbps | Admission-to-apply p50 / p99 |
| --- | ---: | ---: | ---: | ---: |
| 8,192 / 16,384 / 8,192 | 1 ms | 300k | 0.077 | 555 / 727 ms |
| 16,384 / 32,768 / 16,384 | 1 ms | 592k | 0.152 | 306 / 397 ms |
| 32,768 / 65,536 / 32,768 | 1 ms | 1.09M | 0.279 | 144 / 176 ms |
| 32,768 / 65,536 / 32,768 | 4 ms | 1.17M | 0.301 | 104 / 139 ms |

Each row is one sync-first run. At 1 ms, raising the window from 8,192 to
32,768 reduced follower checkpoints from 130–131 to 36–37 per burst. The 4 ms
profile used the following entry limits before byte budgets were added:

```toml
[performance]
replication_window = 32768
wal_queue_entries = 65536
wal_group_entries = 32768
wal_group_delay_us = 4000
udp_socket_buffer_bytes = 4194304
```

These are bulk settings: they increase the maximum outstanding work, and
the group delay can increase low-load latency. Actual group fill and
socket pressure will vary by workload, transport, and hardware.

Short paced loopback runs with 192 MiB segments used two seconds of scheduled
arrivals from a preallocated command buffer plus drain time. The timer starts
at scheduled arrival inside the leader process and ends at leader apply:

| Configuration | Offered entries/s | Committed entries/s through drain | Scheduled-arrival-to-apply p99 |
| --- | ---: | ---: | ---: |
| 8,192 window, 1 ms delay | 300k | 263k | 343 ms |
| 32,768 window, 4 ms delay | 600k | 590k | 143 ms |
| 32,768 window, 4 ms delay | 900k | 650k | 783 ms |

One additional run offered 1M entries/s with the wide configuration. The
leader had durably written all 2M entries but committed only 1.42M by the
4.3-second node cutoff. A follow-up at the same offered load, with a
6.1-second node cutoff, compared sync-first replication before and after
coalescing cumulative replay ACKs and identical rejections emitted in a
receive turn. With requested 4 MiB UDP buffers, the baseline leader committed
509k of 2M entries; the updated cluster applied all 2M at **983k entries/s**
with **79 ms** scheduled-arrival-to-apply p99. Combined follower sends fell
from 1.93M to 65.7k, and the host-wide UDP socket-buffer drop count increased
by 30.7k in the baseline and by zero in the updated run.

With requested 512 KiB buffers, neither version completed within the cutoff.
Coalescing still reduced combined follower sends from 1.66M to 63.4k; the
leader reached 987k of 2M commits versus 887k before. Each comparison has one
run per setting. These are local measurements with three processes sharing
a filesystem; longer runs on physical nodes are needed to establish
sustained throughput and latency.

A matched v6/v7 comparison used two 524,288-command bursts of 32-byte
commands per wire version, with three UDP unicast voters on Mac loopback.
The durable runs used the wide byte profile, 128 MiB segments, and sync-first
replication. With v7, median leader sends through final apply fell from
**33,723 to 25,457 frames** (~25%) and from **48.1 to 36.8 MB** of encoded
frame bytes (~23%), including control and retries. The median durable rate
stayed around **1.14M entries/s**; the non-durable memory-writer control
rose from **1.13M to 1.28M entries/s**.

A v8 compression check used the same 524,288-command, three-voter Mac
loopback burst. Each row compares one plain run with one LZ4 run; frame counts
and encoded bytes include leader control traffic and retries.

| 32-byte payload / storage | Leader frames, plain → LZ4 | Encoded MB, plain → LZ4 | Throughput, plain → LZ4 |
| --- | ---: | ---: | ---: |
| Sequence, 8 repeated bytes, 16 pseudorandom bytes / durable | 25,862 → 20,805 | 37.4 → 28.4 | 1.13M → 1.09M entries/s |
| Same payload / memory writer | 26,029 → 22,803 | 37.3 → 30.8 | 1.25M → 1.13M entries/s |
| Sequence and 24 repeated bytes / memory writer | 26,535 → 5,819 | 38.1 → 6.5 | 1.24M → 1.31M entries/s |

Pseudorandom commands fell back to ordinary frames and did not benefit from
wire compression. These short runs measure the tradeoff between codec work
and traffic; they did not saturate a physical link or measure the RK1 CPU.

For multicast, set the top-level `bind` to `"0.0.0.0:9000"` and add this
table:

```toml
[transport]
mode = "udp-multicast"
group = "239.192.0.1:9000"
interface = "192.0.2.1"
```

The multicast listener requires the IPv4 wildcard address. The interface is
the node's local unicast IPv4 address, and the listener, group, and all IPv4
unicast peer addresses must use the same nonzero port.

Live appends and the overlapping portions of repair requests use the
configured group. Control and single-requester repairs use the configured
unicast peer addresses. A retry heartbeat probes followers for missing
data or durable acknowledgments, even when no more proposals arrive.

For the Turing Pi 2 private VLAN, see the
[BMC VLAN setup notes](../firmware/turing-pi-2/README.md).

Commands currently have no application semantics. The runtime uses an explicit
contiguous application boundary so completion is honest, but a real state
machine and persisted application progress remain required.

## Correctness Boundary

Implemented:

- durable term and vote transitions before dependent sends;
- elections and role changes in the same state machine as replication;
- durable follower acknowledgements;
- cumulative volatile receipts to suppress retries for one heartbeat tick;
- durable replacement of conflicting uncommitted suffixes;
- current-term quorum commit;
- explicit application completion;
- deterministic transport and memory storage;
- file recovery with corruption and missing-WAL detection.

Not yet implemented:

- persisted commit/application progress and replay;
- snapshots, compaction, and membership changes;
- per-voter cryptographic identity for UDP;
- a defined command state machine.

## Deterministic Verification

The three-node correctness harness uses the production `Node`, runtime effect
interpreter, codec, `SimulatedTransport`, and `MemoryStorage`. It does not use
wall-clock timers or sleeps. Tests explicitly choose when each datagram is
delivered, dropped, duplicated, reordered, or withheld by a partition.

At receive and scenario checkpoints, including after restart, the harness checks:

- `applied <= apply_requested <= commit <= durable <= log tail` on every node;
- runtime application progress equals core application progress;
- storage's recovered log equals the core's durable prefix;
- only one leader ID is ever observed per term, including across restarts;
- any committed prefix agrees with every previously observed commit.

Current scenarios cover clean election and commit, lost-append retransmission,
duplicate and reordered datagrams, minority partition and healing, crash/restart,
hard-state or log-sync failure before dependent network sends, and application
failure. The harness also checks that a healed leader drops its divergent
uncommitted suffix and that replicating a prior-term entry to a quorum cannot
by itself commit it.

Run the local checks with:

```sh
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets --all-features -- -D warnings
```

The next verification work should exercise these Raft properties:

| Property | What to check |
| --- | --- |
| Election safety | With split votes, delayed responses, and crashes around vote persistence, each term elects at most one leader and each voter casts at most one durable vote. |
| Log matching and leader completeness | Logs agreeing at an index and term agree through that index. Every newly elected leader contains all earlier committed entries. Exercise a wider range of partitions, restarts, and delayed replies around conflicting-suffix replacement. |
| Commit and apply | A leader advances commit only through a durable quorum and an entry in its current term. A minority cannot commit, and no two nodes apply different commands at the same index. Check recovery and replay at the state-machine boundary once the application has durable state. |
| Progress after faults | Once a majority can communicate and storage succeeds, the cluster elects a leader, commits new work, and catches up lagging nodes. Exercise this with reproducible event schedules, including lost replies and both three- and four-voter configurations. With four voters, two cannot commit. |
| Crash consistency | With file storage, interrupt writes around WAL publication, term/vote persistence, and suffix replacement. Reopen the files and compare the recovered state to the expected durable prefix before testing the next vote or acknowledgment. |

Use deterministic scenarios to exercise the production event and effect path,
then use the real sockets and disks to test assumptions the simulator cannot
check. The [Turing Pi smoke test](../firmware/turing-pi-2/README.md#verify-on-the-board) checks
network delivery and isolation separately from the consensus properties.

Check the core on a target with no `std`, and build the runtime for Turing Pi RK1
Linux (the second command requires an AArch64 GNU linker when cross-compiling):

```sh
rustup target add aarch64-unknown-none
cargo check --locked -p skiff-core --target aarch64-unknown-none
CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-unknown-linux-gnu-gcc \
  cargo build --locked --release -p skiff-node --target aarch64-unknown-linux-gnu
```

## Deployment profiles

Use `mode = "udp-multicast"` in `[transport]` for multicast on a private
network, `mode = "tcp-tls"` for mutually authenticated point-to-point
replication, or `mode = "tcp"` for the plaintext TCP baseline. All run the same
Raft and payload code. Multicast uses receiver-driven recovery on one socket.
The loopback example defaults to UDP unicast. The former `udp-multicast-tcp`
experiment is available in commit `d091bed`. QUIC is not implemented.

### Encrypted UDP

Add `[transport.dtls]` to either UDP mode. No build flag is needed. This
replaces the old `[transport] key_file` option for a cluster-wide UDP key.
Every voter needs a separate ECDSA P-256 or P-384 certificate and private
key, and a securely provisioned copy of each peer's leaf certificate.
Skiff pins the exact leaf PEM per configured endpoint and requires proof
of key possession on both sides of the DTLS 1.3 handshake.

For multicast, voter 1 might use:

```toml
[transport]
mode = "udp-multicast"
group = "239.192.0.1:9000"
interface = "192.0.2.1"

[transport.dtls]
cert_file = "pki/node-1.pem"
key_file = "pki/node-1.key"
key_distributor = 1
group_key_file = "pki/group.key"

[[peers]]
id = 2
address = "192.0.2.2:9000"
tls_cert_file = "pki/node-2.pem"
```

All voters name the same `key_distributor`. Only that voter has
`group_key_file`, containing 32 raw random bytes (e.g.
`openssl rand -out pki/group.key 32`). It sends the key over authenticated
DTLS. Receivers install it once per process; rotating it requires replacing
the distributor's file and coordinating voter restarts. The distributor role
is independent of Raft leadership. Unicast-only configurations omit both
group key settings and use a concrete bind IP. Paths are relative to the
TOML file; peer endpoints must be reachable without address translation.

Votes, ACKs, heartbeats, gap requests, and directed repair use pairwise
DTLS. Live multicast and shared repairs use one XChaCha20-Poly1305 packet
for the group. The group channel admits only data-bearing append frames:
members can still impersonate each other on that channel, so this is a
crash-fault deployment with trusted voters. Neither encrypted path falls
back to plaintext. The inner frame limit is 1,399 bytes. Use that budget
before migrating a WAL that might contain larger entries.

The multicast cipher uses restart-random nonce prefixes, checked counters,
and a bounded replay window. For multicast, synchronize voter clocks within
one second and avoid backward clock steps across restarts. A newly opened
multicast cipher can discard data during its initial clock-skew allowance;
the normal Raft repair path handles it.

Set `data_dir` in each node's TOML. The CLI always uses disk storage;
term, vote, and log completions follow the disk publication barriers.
Remove the old `storage` key from existing disk configs. The deployed
disk wire and WAL formats are unchanged, and packets using either retired
volatile identity are rejected. The in-memory backend remains available
to the deterministic tests.

## Lean Verification

`./verification/verify.sh` regenerates the Lean translation from the current
Rust checkout, checks the proofs, then runs the workspace tests.

| Relationship to Rust | Modules |
| --- | --- |
| Extracted contracts | [`Recovery`](../verification/Recovery.lean), [`Election`](../verification/Election.lean), [`Progress`](../verification/Progress.lean), [`DtlsAdmission`](../verification/DtlsAdmission.lean) |
| Abstract models | [`WalPublication`](../verification/WalPublication.lean), [`StorageContract`](../verification/StorageContract.lean) |
| Extracted helper and separate model | [`AppendAck`](../verification/AppendAck.lean), [`ReceiptRepair`](../verification/ReceiptRepair.lean) |

[`ProofAudit.lean`](../verification/ProofAudit.lean) imports the public
contracts from a separate module and checks the axiom dependencies of the
main results. It permits the standard Lean axioms and, for the ACK theorem,
the opaque Rust `Bytes` type introduced by extraction.

[`DtlsAdmission.lean`](../verification/DtlsAdmission.lean) checks the extracted
Rust decisions for certificate-gated pairwise data, first installation of a
group key from the configured distributor, and data-only multicast. These
checks assume the DTLS and AEAD libraries correctly report handshake and
packet authentication.
[`StorageContract.lean`](../verification/StorageContract.lean) models the
disk wire identity check and the evidence contributed by the storage adapter.
Given distinct accepted disk ACKs for the same prefix and the disk
publication contract, the model proves that a copy survives fewer disk
losses than there are certified copies. This is a statement about the
evidence at publication, not a proof that a reachable Rust leader constructs
such a certificate or that a later leader preserves it.
The extracted recovery proof checks that every accepted scan step advances
one index, has a valid nondecreasing term, and agrees with the sparse index byte position
without wrapping. The prefix theorem composes those steps for the selected
records. File-storage tests exercise how the Rust scanner selects a
checkpoint and discards the cursor from a torn candidate.
The model also proves that a commit majority and an election majority drawn
from the same fixed membership share a voter.
It requires Charon
(`bea3fcc27f625ee05ffe2a1acd1d761e8d2f32b9`) and Aeneas
(`6aaefc2be07fd1dc53a4074c383c29b33ff369fb`) on `PATH`, or specified via the
`CHARON` and `AENEAS` environment variables. Lake pins the Lean toolchain and
the matching Aeneas library.

The recovery proofs characterize when the Rust validators accept a recovered
entry's index and term or a recovered vote. The vote proof takes the caller's
voter-membership result as input.
The election proof checks the vote freshness comparison used by Rust: compare
the last entry's term first, then the index when the terms match. The public
`Node::recover` and `Node::step` tests also check that the voter persists its
decision before replying. The proof does not model those persistence effects.

The progress proof checks the commit-index calculation called by the Rust
follower. Given an already durable previous commit, the index never moves
backward or past the durable index. If it advances, it stays at or below the
leader's advertised commit and the matched index. Storage durability and the
correctness of those input indexes are outside this proof.

Both immediate and deferred successful append responses go through the same
private Rust gate. The Lean proof covers its actual `Send` effect: the
acknowledged index must be durable and the reply must come from a follower in
the matched term and log revision and be addressed to the matched leader.
The deferred queue stores indexes under the original match context; the
completion guard requires the current revision and an advance within the log.
A separate inductive history shows that recorded matches witness a prefix of
the published log when acknowledged. Replacement and restart discard old
matches. Storage completions are local to one running node instance.

Lean also checks the leader's commit update: it preserves the previous commit
or advances to the bounded candidate, which must be in the current term and
covered by local durability and the reported quorum index. With
`replicate_before_sync = true`, the submitted prefix
can be sent once it is queued for the WAL. `LogSubmitted` advances only the
sendable prefix; `LogDurable` is the storage completion. The corollary
`unsynced_entry_stays_above_commit_candidate` spells out the bound for an
entry that is queued or in flight even if the remote quorum has ACKed it.
The proof takes the quorum index and the candidate's term lookup as inputs;
it does not verify quorum selection, the lookup, or leader completeness.

The history theorem assumes that acceptance established the matching contents
and that storage published the stated prefix. Connecting those assumptions to
the full `Node::step` and `Node::recover` transitions is the next proof
boundary, followed by using the acknowledgments to prove leader quorum
commit. The history models durable suffix replacement by retaining a prefix and
discarding recorded matches. Lean checks that the Rust replacement gate only
permits a cut after commit, with a conflicting term and a fully synced old
revision. The completion transition and crash behavior of the truncation
intent are outside that proof.
Concrete WAL recovery and socket behavior are checked separately.

`MemoryStorage` models a restart that retains its synced prefix in memory;
it cannot survive a process exit. The executable uses `FileStorage`.
`WalPublication.lean` models an append where the new header and record bytes
may reach disk independently. An interrupted checkpoint can expose the
complete validated batch or leave the old prefix; a successful sync publishes
the whole batch. A replacement header cannot publish the obsolete suffix when
the bytes do not match its batch. Rust tests exercise torn headers, partial
records, stale suffix bytes, rotation, and interrupted truncation.

The model assumes previously synced bytes survive and checksums reject damaged
or mismatched bytes. In particular, later media damage to the newest batch can
be indistinguishable from an interrupted sync. The model does not prove the
Rust parser, filesystem behavior, segment rotation, or term/vote persistence.

`AppendReceipt` first appeared in wire version 3. A follower can send
one cumulative receipt after a receive batch when its matched prefix advances
ahead of disk. An in-term receipt within the leader's sent window can suppress
retransmission of that prefix for one retry tick. A duplicate cannot rearm
that hint. When the receipt covers the whole window, the retry tick probes
the received position with an empty append so a follower can resend a lost
durable ACK. A delayed pre-restart receipt can still suppress one tick; without
fresh progress the next retry starts at the durable match. Only a successful
durable Raft ACK advances that match or frees replication credits.
`AppendGap` first appeared in version 4. In v5, it is 34 bytes and receipts
are 26 bytes. Upgrade all voters together; v5 does not accept older wire versions.

[`ReceiptRepair.lean`](../verification/ReceiptRepair.lean) checks the extracted
Rust watermark update and retry cutoff. It also models a broader policy with
explicit receiver incarnations and deadlines, proving that only a durable ACK
advances durability, duplicate receipts cannot extend the deadline, and
expired hints cannot suppress repair. The Rust policy uses the next retry tick
instead of a wall-clock deadline. These checks do not prove end-to-end
delivery under loss.

`Node::step` and `Node::recover` remain the public boundary. Aeneas translates
private functions, and Lean's history stays outside runtime state. The
append-response gate uses scalar fields, and the deferred path filters its
existing queue in place. For changes to a consensus hot path, compare the
affected transitions in release builds against the previous implementation.
Measure on RK1 before drawing conclusions about board throughput.
