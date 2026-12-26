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
private network. Use DTLS or TCP TLS when peers need authentication; endpoint
checks and CRCs in plaintext mode do not authenticate them.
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

The runtime polls the socket and WAL completions continuously by default.
For low latency, give the reactor and WAL writer room to run on separate CPUs.
Set `busy_poll = false` in `[performance]` to sleep between idle turns.
Send pacing, Raft timers, WAL batching, and durability rules remain in effect.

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

Historical profiles and measurements are in the [architecture notes at the
benchmark baseline](https://github.com/bungogood/skiff/blob/6855a1e183f7da3427d428c3bcb1e4f756b828c7/docs/RUST_ARCHITECTURE.md#where-32-byte-command-latency-goes).
For current procedures, see the [benchmark runner](../examples/benchmarks/).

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

The default CLI counts applied commands. The [KV example](../README.md#run-it)
uses the same runtime to apply committed commands to an in-memory state machine.
Persisted application progress and restart semantics are still open.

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
- a production client interface and durable application state.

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
