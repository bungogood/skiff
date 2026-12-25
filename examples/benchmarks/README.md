# Durable capacity benchmarks

## Start with saturation

The feeder keeps a bounded, prepacked corpus ready and offers the next
block as the leader admits work. By default there is no rate limit.
Skiff still uses its normal Raft and WAL byte credits.
This measures the ceiling of the chosen deployment and its settings.

```sh
cargo build --locked --release -p skiff-node
python3 examples/benchmarks/saturate.py target/release/skiff-node \
    /path/on/test-disk/skiff-saturation-256 --seconds 30 --command-bytes 256
```

The runner starts three real disk voters over loopback TCP. It keeps
configs, logs, WALs and `summary.json` in a new directory. Allow at least
3 GiB for the initial preallocated segments, plus room for WAL growth.
Pass the same `[performance]` TOML fragment
with `--performance` for repeated runs. The summary reports the slowest
voter's final-third user bytes/s and all-voter goodput including drain.
It requires exact final command and byte totals on all three voters.
Drain timings come from 250 ms progress samples. This is a prepacked
opaque payload, no-op application control; command generation,
compression and application handlers are outside the timed path.

The default corpus is pseudorandom. Use `--benchmark-corpus repeated-half`
to measure compressible commands separately: each command repeats its first
half, but its full width still counts toward the raw user-byte offer.

For a private multicast deployment, set `run_duration_ms` on all three
fresh disk configs to leave room for election and drain. Start followers
with `--benchmark-progress`; give the intended leader
`--saturate-seconds 30 --command-bytes 256`. Collect each node's local
output and verify its clean final totals against the leader's
`bench_offer_end` target. Use synchronized clocks for cross-host windows.

## Fixed byte offers

For a matched loopback TCP run, use the same runner with an explicit rate:

```sh
python3 examples/benchmarks/saturate.py target/release/skiff-node \
    /path/on/test-disk/skiff-fixed-256 --seconds 30 --command-bytes 256 \
    --offer-bytes-per-second 12000000
```

The rate must be a multiple of the command width. Each fresh cluster
must apply exactly `rate × seconds` raw user bytes on every voter. If
Raft backpressure delays admission, the feeder catches up at the first
opportunity, and `observed_offer_close_lag_seconds` reports how far the
feeder ran past the scheduled end. `observed_drain_seconds` includes
that lag and ends at the slowest voter's full-apply sample. An overloaded
trial may need a longer `run_duration_ms`; when running custom configs,
leave time for election, the scheduled offer, and drain. Add the same
`--offer-bytes-per-second` option to the intended leader for DTLS or TLS
trials. See the [Chicago runbook](../../docs/benchmarks/chicago.md) for the
on-box comparison and counters.

`find_capacity.py` drives a fixed-rate benchmark runner from a single
command. Offers and results use raw user bytes per second. The controller
converts each offer to whole commands per second for the fixed-width runner.
It starts at the requested offer, raises the rate until the
slowest voter falls behind, narrows the observed range, and retests its
highest clean rate. Each trial starts a fresh cluster through the
supplied runner. It does not change Raft behavior or the production
admission policy.

The runner command receives `{label}`, `{rate}`, and `{seconds}`. For
each trial it must create `*-{label}-{rate}ps-*-drain` under `--artifacts`.
Write `summary.json` with `rate` in commands/s, `seconds`, `target` in commands, `command_bytes`,
`voters`, `apply_targets` (completion timestamps keyed by voter),
`finish_s` (elapsed to the last voter), `applied_at_end` (the slowest
voter's command count), and `final_third_fraction`. Use this contract
for payload blocks, where one Raft index can represent multiple user
commands.

Supply a runner that implements this contract. Its summary format differs
from the loopback runner above. Keep the same storage and pacing for every
trial:

```sh
python3 examples/benchmarks/find_capacity.py \
    --artifacts /path/to/runs --command-bytes 256 \
    --min 102400000 --start 153600000 --max 230400000 --step 6400000 \
    --seconds 60 --confirm-seconds 180 \
    -- python3 /path/to/runner.py /path/to/skiff-node '{label}' \
    --rate '{rate}' --seconds '{seconds}' --voters 3 --command-bytes 256
```

A clean trial applies at least 98% of offered user bytes by the end of
the window, applies at least 98% of the final third's offer during that
third, and fully drains within two seconds. A watchdog or missing voter
ends the search as incomplete. The JSONL records preserve individual
results and identify conflicting results rather than assuming the
machine has a fixed threshold. Use `--confirm-seconds` to reserve a
longer window for confirming the best candidate. If it fails, the
search treats that offer as overloaded and can try lower rates within
the remaining trial budget. The output distinguishes the confirmed
offer from user bytes applied per second including drain, and records
the final-third apply rate for each trial. For durable claims, use real
voters and real storage; the controller cannot infer durability from
a runner's binary.

## Historical component controls

The three component probes are archived in Git at
[`d091bed0728709278bf0d7887baa210d72b03ff6`](https://github.com/bungogood/skiff/tree/d091bed0728709278bf0d7887baa210d72b03ff6).
From the current repository root, create a separate checkout so the
probes use the matching libraries, toolchain, and `Cargo.lock`:

```sh
git worktree add --detach ../skiff-historical-experiments d091bed0728709278bf0d7887baa210d72b03ff6
cd ../skiff-historical-experiments
```

Run the commands below from that checkout, sequentially on the same
host so they do not compete for CPU or storage. Pass a directory on
the filesystem under test to the WAL probes; `.` below means the
checkout directory. These controls reproduce historical workloads.
For current durable goodput, use the fixed-offer search above with
real voters and disk storage.

| Component | Control | What it establishes |
| --- | --- | --- |
| Command generation, append codec, follower core and no-op apply | `cargo run --locked --release -p skiff-transport --example pipeline_probe -- 5` | Single-process rate for each stage on a shared 256-byte input pattern; follower durability is synthetic |
| Synced WAL and post-sync decode | `cargo run --locked --release -p skiff-storage --example wal_block_probe -- . opaque 256 216 30`; repeat with `reencode` | Three writers with identical stored bytes, without Raft or sockets |
| UDP multicast and TCP transport | `cargo run --locked --release -p skiff-transport --example multicast_recovery -- clean compare 300000 saturated` | Isolated loopback transport and simulated receiver progress, without the Raft codec, storage, or a real application |

### Combine one boundary at a time

1. `pipeline_probe` also measures `decode + follower` and
   `encode + decode + follower` for plain and LZ4 frames. These
   pass real encoded frames through the real follower in-process.
   They use the same corpus, 256-entry synthetic sync notifications,
   and final applied-index check as the follower-only case.
2. The socket rows feed the same prebuilt frames through real
   loopback UDP sockets, with either one unicast receiver or
   two multicast receivers. The same thread services each
   receiver before sending the next bounded batch. Count commands
   once after all receivers have applied them. This compares
   fanout work without allowing either receiver to build backlog;
   it does not model concurrent receivers or their repair
   behavior. Keep the isolated transport test as a control.
3. The concurrent multicast row gives each receiver its own
   follower thread. A sender barrier after each 16 datagrams
   bounds the backlog. Pass an existing directory as the
   optional second argument to add real LZ4 WAL to the one-
   and two-follower paths. Both use the same prebuilt frames
   and sweep 64 KiB, 256 KiB, and 1 MiB of logical WAL
   records per sync without changing packet boundaries.
   The group closes at the target or the end of input.
   They report the median of
   five short trials and time append and sync separately.
   They exclude WAL creation and reopen each WAL to check
   the durable frontier. The two writers can sync concurrently,
   but each blocks its own follower thread during sync. The
   live runtime instead has asynchronous WAL workers and
   adaptive grouping. Compare those separately from the
   cost of real sync.
4. Compare the resulting full cluster with normal repair and with
   loss or a paused receiver, holding the sender budget fixed.
   Track live and repair bytes separately. A saturated transport
   control and durable capacity search answer different questions.

## Pressure-aware WAL grouping

WAL grouping and client admission are two separate controls. The
live WAL writer uses encoded WAL byte caps and a collection timeout.
Its timeout starts when the writer begins a
group, not when the oldest append was queued.

For a pressure-aware comparison, start with a short timeout and
drain records already available up to the byte cap. At light load,
flush the partial group at the age deadline. Keep barriers and revisions
ordered. Measure the age of
the oldest queued append from its submission timestamp, including
any wait before the collector starts the group. An expired deadline
stops intentional collection wait; it does not interrupt an active
sync. Track queue age separately from disk service and from time spent
waiting for the runtime to poll completed writes. Growing age with an
idle disk can justify reducing the collection wait, while growing age
with a busy disk is a reason to backpressure admission. Raising credits
or the timeout alone cannot resolve the latter.

Test the fixed byte and timeout profiles at equal offers before
adding feedback. Then use a controlled ramp up and down and compare
sync rate, achieved group bytes, slowest apply, drain, and p95/p99
request age. An adaptive profile should improve durable goodput
or latency versus the best fixed profile without unbounded queues.

## Client backpressure

The core already returns `ProposalError::Retry` when it cannot admit a
proposal, including when its uncommitted-byte budget is exhausted. The
runtime also has WAL capacity checks. Today the CLI runtime retains a
rejected proposal for a later pass. A client endpoint needs a bounded
request or byte queue and a way to return overload before admitting more
requests. It should distinguish overload from a leader redirect and
from an ambiguous outcome after acceptance. An explicit pre-admission
rejection can be retried with bounded, jittered backoff; any retry after
ambiguous acceptance needs a stable request ID and deduplication if
commands are not idempotent.

Begin with a fixed queue and a retryable overload response; measure
offered, admitted, rejected, committed, and completed requests plus
queue age. An adaptive limit can be evaluated later using queue delay
and commit progress. The benchmark judges capacity by the last voter
to apply, but normal client success can follow the service's existing
quorum durability and application contract. A slow follower must not
silently change what client success means.

## Hardware profile

On the target Linux hosts, first run repeated, interleaved release A/B
trials without profilers. Match width, payload mix, MTU, pacing, disk sync
settings and telemetry. Record the slowest voter's steady bytes/s, drain
and CPU per user GiB. Repeat with a slow voter or induced loss; report
repair separately. Use NIC/socket counters for link traffic and losses,
encoded WAL record bytes for software work, and device counters for disk
traffic.

Profile a separate matched run with `perf stat` and `perf record` across
runtime and WAL worker threads on leader and followers. Run allocation
profiling separately to distinguish allocation rate, allocated bytes
and retained capacity. Split startup, live load and drain/repair.

| Inspect first | Decision the profile should support |
| --- | --- |
| WAL parcels, record assembly and CRC | Recycle parcels or remove a copy if user-space allocation/copy time matters after separating group wait and device sync. |
| Frame encoding and receive ownership | Check batch occupancy and fixed-to-variable promotion, TCP receive allocation/zeroing and UDP slabs pinned by shared slices. |
| TCP per-peer effect construction and sort | Measure before changing order; the current order lets peers share frame encoding. |
| SP1 packing and cold WAL history | Profile separately with real ingress or forced catch-up. |

CRC32C already uses hardware instructions on supported targets, and the
LZ4 encoder already compares machine words. Verify the selected CRC path
on the test machine. Test custom SIMD only for a measured hot loop and
compare it against copy removal using actual frame and record sizes and
end-to-end durable goodput.
