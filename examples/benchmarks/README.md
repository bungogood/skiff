# Durable capacity search

`find_capacity.py` drives a fixed-rate benchmark runner from a single
command. It starts at the requested offer, raises the rate until the
slowest voter falls behind, narrows the observed range, and retests its
highest clean rate. Each trial starts a fresh cluster through the
supplied runner. It does not change Raft behavior or the production
admission policy.

The runner command receives `{label}`, `{rate}`, and `{seconds}`. For
each trial it must create `*-{label}-{rate}ps-*-drain` under `--artifacts`.
For the original runner, write `run.json`, `metrics.json`, and the leader's `1.log`. The run
record supplies `count`, `command_bytes`, `offer_seconds`, and `voters`.
The metrics file must contain the Prometheus range series
`skiff_log_apply_index`, keyed by voter `instance`, and `1.log` must
include `bench_offer_start_unix_ns=<unix nanoseconds>`.

Runners that measure user-command apply directly can instead write
`summary.json` with `rate`, `seconds`, `target`, `command_bytes`,
`voters`, `apply_targets` (completion timestamps keyed by voter),
`finish_s` (elapsed to the last voter), `applied_at_end` (the slowest
voter's command count), and `final_third_fraction`. Use this contract
for payload blocks, where one Raft index can represent multiple user
commands.

For example, supply the existing fixed-offer runner with its binary
and transport options, keeping the same storage and pacing for every
trial:

```sh
python3 examples/benchmarks/find_capacity.py \
    --artifacts /path/to/runs --min 400000 --start 600000 --max 900000 \
    --seconds 60 --confirm-seconds 180 \
    -- python3 /path/to/runner.py /path/to/skiff-node '{label}' \
    --rate '{rate}' --seconds '{seconds}' --voters 3 --command-bytes 256
```

A clean trial applies at least 98% of offered commands by the end of
the window, applies at least 98% of the final third's offer during that
third, and fully drains within two seconds. A watchdog or missing voter
ends the search as incomplete. The JSONL records preserve individual
results and identify conflicting results rather than assuming the
machine has a fixed threshold. Use `--confirm-seconds` to reserve a
longer window for confirming the best candidate. If it fails, the
search treats that offer as overloaded and can try lower rates within
the remaining trial budget. The output distinguishes the confirmed
offer from commands applied per second including drain, and records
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
