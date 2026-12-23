# Five-voter multicast recovery design

The target is one leader transmission per live range, even with four
followers, plus bounded, useful repair. A paused follower should be able
to regain a durable prefix under continuing load. A shared loss that
blocks the quorum must recover without waiting for more proposals.

## Evidence and link budget

In the 450 Mbps Docker pause tests, a roughly 200 ms pause on one of
three voters led to 558–573 MB of periodic replay for 475 MB of original
data. A replay cap cut leader completion from about 21 s to 14.5 s but
reduced all-voter completion by only about a second. From seconds 4–12,
the capped leader committed 0.95–0.98M commands/s while the paused
voter advanced durably at only 0.07–0.08M/s. That voter made about
0.96M/s of durable progress after the leader finished. See the
[benchmarks](RUST_ARCHITECTURE.md#durable-bursts-with-docker-lgtm).

The heartbeat retry starts from each peer's durable match, or a newer
receipt for one retry. It can replay a window when the data is already
received but not synced, or when a durable ACK was lost. Exact-gap
repair and periodic retry do not share pending ranges. Periodic retry
can also look up the same WAL entries for multiple peers before
deduplicating them. See [`emit_appends` and `multicast_repairs`](../crates/skiff-core/src/node/replication.rs).

At 1.4M commands/s and the measured multicast encoding cost of roughly
33 bytes/command, one copy costs about 370 Mbps of encoded data. Four
copies at the same encoding cost would take about 1.48 Gbps. This
normalizes the comparison to the same encoding; it is not a TCP wire
measurement. The switch still has four follower egress copies, each
follower still ingests one copy, and full redundancy still requires WAL
writes on all five voters. Budget headers, control, repair, and shared
uplinks separately. A second port or VLAN on the same physical link
does not create bandwidth.

As an illustration at 1.0M commands/s, with 40 commands per frame and
tagged IPv4 Ethernet, clean multicast needs about 278 Mbps forward
traffic at the leader versus about 1.13 Gbps for four equal-encoding
TCP streams. At 1.2M/s, multicast live traffic alone uses about
334 Mbps of a 450 Mbps pacing budget. If the follower discards new
live data and must replay it all at the same packing cost, the
remaining 116 Mbps cannot close the gap. This is a budget model,
not a physical throughput result. On 10 GbE, 10M commands/s would
already require 640 MB/s of WAL records on each voter.

## Protocol and backpressure

Borrow TCP's stream-level loss recovery, receiver flow control, and
per-peer isolation. The runtime drives nonblocking per-peer TCP
connections and queues; it does not start a sender thread per peer.
Skiff's current TCP transport still discards new
frames when a peer's FIFO is full or reconnecting, and `try_send` can
count those frames as consumed. Its write pump also depends on send
or receive polling. Use independent bounded I/O progress and explicit
per-destination outcomes in the TCP baseline so one blocked peer
cannot stall a shared ordered queue. Its handoff metric is not wire
egress.

1. **Live and small holes.** Keep the commit-relative live window. Advertise
   a term-scoped live frontier and a repair-window floor independently of
   commit. Define the live frontier as a contiguous handoff to the local
   transport; any local drop that prevents it advancing must remain eligible
   for regeneration. That frontier lets receivers detect a missing final
   packet even when the leader has gone idle. After a short reorder grace,
   each follower reports its oldest missing range. Ask for status first
   when a timeout could mean a WAL stall or a lost ACK. Scope volatile
   status to the term and receiver incarnation and let it expire. Merge
   overlaps across receive turns **before** WAL lookup or frame construction.
   Track the requesting voters and handoff deadlines on each pending range;
   handoff alone does not clear demand. Retry on a bounded timer if progress
   does not arrive. Retain a small probe for unknown prefixes and keep
   durable ACKs per voter.
2. **Bulk catch-up and merge.** Start replay at the verified matching
   prefix, using committed WAL history below the live window. A distant
   follower can suspend live data processing while retaining control.
   Near the tip, capture a fixed current-term boundary after live reception
   is enabled and overlap a bounded live tail with replay. Retire replay
   once the follower has durably matched the current leader through that
   boundary; on overflow or another gap, resume from the verified prefix.
   The quorum can also be blocked by a **current,
   uncommitted** gap; the live repair path must cover that range.
   If the needed prefix is no longer available, snapshot installation
   and suffix replay are the fallback once implemented.
3. **Bound each resource independently.** Use byte limits for admitted but
   uncommitted work, WAL and receive capacity, ready-to-send frames,
   and background replay work. A full queue defers recoverable data; it
   does not silently consume repair credit. Reserve service for control
   and quorum-blocking gaps, then schedule live data and lagging-voter
   replay with bounded bursts and a guaranteed repair share. Use one
    parent pacing budget per bottleneck link. Protect receive-side control
    from WAL data gating too, preserving Raft's persistence barriers.
    Treat transport handoff, socket writes, volatile receive credit, and
    durable Raft flight credit as distinct.
4. **Close a measured gap.** Measure leader commit minus follower durable
   prefix, its rate of change, and telemetry age. For comparable units,
   `net drain = useful follower durable progress − leader commit growth`.
   To drain a gap `G` in `T`, require `net drain >= G/T`. If a reserved
   repair share does not achieve that, reduce new admissions or use an
   independent repair link. Back off bulk replay for a receiver that
   is not making progress. In five voters, distinguish the two followers
   required to commit with the leader from additional caught-up copies
   needed for write availability after failure. Three near-tip copies
   suffice for the current quorum; four leave three near-tip copies
   following any one voter loss. That is a redundancy target, not an
   election-time guarantee. A transport lag signal does not change
   membership or quorum rules.

## Execution and rollout

Start with short, byte-bounded in-loop repair turns and real handoff
accounting, using the existing wire protocol. Keep a finite fallback
until deterministic tests show that both historical and uncommitted
quorum-blocking gaps recover. Add the status/fence wire changes with
an explicit compatibility plan. Try logical replay-to-live handoff
before changing multicast subscriptions.

If cold reads delay loop progress, move committed-history reads to a
bounded worker with a separate reader and a checked WAL view. An index
entry can exist before sync; cap reads at the core's committed durable
prefix. Keep lock-held reads short and keep locks out of encoding and
I/O queues. The Raft thread owns prefix validation, term transitions,
and durable progress. Fence jobs, results, and unsent frames by term,
log revision, and pending transition barriers. Encode off-thread only
if profiling warrants it. Start with one scheduler and a separate
repair socket; use an independent budget only when the repair path
has independent capacity.

Use one multicast send for shared holes. A targeted catch-up path for
one follower can be a repair multicast group with scoped membership or
an explicitly separate UDP-unicast repair profile. Benchmark the
all-multicast, all-unicast, and TCP modes with matching live and repair
data modes; report a mixed mode separately. FEC is a later equal-wire-rate
experiment for recurring isolated loss. It does not fix WAL stalls or
long outages.

## Acceptance tests

### Local five-voter baseline

Docker Desktop, five voters with file WALs, 2 MiB WAL groups, 20 ms
heartbeats, and the same early-replication benchmark build for both
transports. The in-process generator offered 800k 32-byte commands/s
for 10 s. Multicast used a 450 Mbps pacing target; TCP was unpaced.
Completion is the first full-apply OTLP sample for each voter (250 ms
export cadence). Leader bytes are encoded transport handoff, excluding
outer headers; TCP handoff is not a measurement of socket or wire bytes.

| Transport and fault | Leader full apply | All five full apply | Leader handoff | Periodic multicast replay |
| --- | ---: | ---: | ---: | ---: |
| TCP, clean | 10.05 s | 10.23 s | 1,088 MB | — |
| TCP, voter 5 paused 204 ms | 10.04 s | 10.22 s | 1,098 MB | — |
| Multicast, clean | 10.04 s | 10.23 s | 276 MB | 11 MB |
| Multicast, one voter paused 200–211 ms (three runs, voters 3 and 5) | 12.05–12.30 s | 15.36–15.71 s | 547–555 MB | 282–290 MB |

All five applied 8M entries in every run. Clean multicast used about
one-quarter of TCP's encoded leader handoff with comparable completion
time. The pause had little effect on TCP completion. In each paused
multicast run, the impaired voter's durable gap grew by roughly
270–300k entries/s from half a second after resume to the end of
offering. At leader completion it had roughly 3M entries left.
All paused multicast runs sent about 264 MB of live data and less
than 1 MB of targeted repair, while periodic replay exceeded live
bytes. This is a baseline for under-load recovery, not a link
ceiling or a client latency result.

The deterministic runtime test drops the same final live datagram
for one through four of the followers, then drops the first
multicast repair. The leader commits without repair only when two
or more followers received the original. The next repair tick
restores all five without another proposal. This tests quorum
correctness and idle progress separately from the process pause.

### Replay scheduler experiments

Repeated the paused-voter benchmark at 800k commands/s, five voters,
and a 450 Mbps pacing target. Times are from offer start; a range
shows the two repeats unless otherwise noted.

| Build | Leader full apply | All five full apply | Periodic multicast replay |
| --- | ---: | ---: | ---: |
| Original scheduler (three runs) | 12.05–12.30 s | 15.36–15.71 s | 282–290 MB |
| Merge ranges before materializing entries | 11.30–12.06 s | 15.09–15.18 s | 284–293 MB |
| Merge ranges and alternate live/replay paced batches | 23.55–32.06 s | 25.23–33.50 s | 676–974 MB |
| Alternate batches and wait for previous replay handoff before generating more | 11.80–15.30 s | 20.08–21.07 s | 425–442 MB |

Range merging avoids building the same entry effect multiple times
within one retry, but does not deduplicate across retries. In these
paused runs it did not lower cold WAL page counts or stop the durable
gap from growing. The alternate-batch prototype used the same link
budget and gave replay half the paced batches when both queues were
ready. It sent much more replay and made both leader and final-voter
completion worse. A service reservation needs demand tracking and a
limit on replay already waiting to send. Waiting for userspace replay
to drain before generating another batch reduced the overhead relative
to alternation alone, but it still sent more replay than the original
scheduler and did not restore all voters sooner. Neither queue
prototype is enabled.

At 800k/s, the forward-link model puts live data at about 222 Mbps.
The remaining 228 Mbps can carry at most about 820k/s of replay
before control, losses, and receiver limits. If the recovering voter
discards all concurrent live data, that leaves very little headroom
for the durable gap to close. Compare scheduler changes both at this
stress point and with enough headroom to distinguish a scheduling
failure from the replay bandwidth limit.

As a headroom check, the range-union build ran once each at 600 and
750 Mbps with the same 800k/s offer. All five applied by 15.87 s
and 14.89 s, respectively. Both sent about 414 MB of periodic
replay, versus 284–293 MB at 450 Mbps. The paused voter's durable gap
still grew during the offer at both higher rates. At 750 Mbps each
unpaused follower reported roughly 4.8k–9.7k UDP receive-buffer errors,
versus roughly 200–675 in the two 450 Mbps range-union runs. The
higher pacing target did not fix recovery on this host.

The next scheduler experiment should bound in-flight repair by
term, range, and requesting voters. Retire demand on matching progress,
retry after a deadline, and recheck demand before sending repair that
is still queued. A missing durable ACK first gets a small status probe.
Compare at the same rate and pacing, with the acceptance criterion
that the impaired voter's durable gap closes while the generator
is still offering and the healthy quorum stays near its clean rate.

### Dedicated transmit worker experiment

The benchmark build compares the same UDP socket send path called
directly and from a dedicated leader transmit thread. The worker owns
duplicated handles to the same sockets and takes at most three reusable
32-frame batches total, including the active batch. A full handoff
queue returns `WouldBlock`; suffixes of short socket sends remain with
the worker. The Raft runtime still chooses repair ranges, encodes data,
and paces submission. Followers are unchanged. This tests removing
socket work from the Raft thread; it does not test moving pacing,
WAL reads, or retransmission decisions to the worker.

The worker reports actual socket bytes and time separately from
runtime handoff so queue acceptance cannot be mistaken for kernel
acceptance. Pacing at handoff permits some reshaping within the small
worker queue, so this is a bounded benchmark prototype, not the
production transport.

Five voters ran in a four-vCPU Docker VM at the same 800k/s offer
and 450 Mbps pacing target as the earlier baseline. The pause
trials alternated direct, worker, worker, direct, followed by a clean
run of each. Every voter applied all 8M entries.

| Sender and fault | Leader full apply | All five full apply | Periodic replay | Leader UDP send-call wall time |
| --- | ---: | ---: | ---: | ---: |
| Direct, clean | 10.05 s | 10.27 s | 12 MB | 2.46 s |
| Worker, clean | 10.04 s | 10.23 s | 15 MB | 2.90 s |
| Direct, one voter paused 205–209 ms | 11.80–12.04 s | 14.71–14.92 s | 286–292 MB | 4.08–4.75 s |
| Worker, one voter paused 190–244 ms | 13.05–13.82 s | 15.83–18.43 s | 325–327 MB | 5.12–5.19 s |

No leader socket send returned `WouldBlock`. The worker handoff
returned it 485–960 times in the pause trials; that is a count of
attempts, not time stalled. All handoff bytes reached the socket in
the completed runs. Send-call wall time includes syscall work and
descheduling; it is not a measurement of time waiting for socket
buffer space. Both worker runs left the durable gap growing during
the offer, and sent more replay than the direct runs. Keep the
worker out of the default transport. These measurements apply to
this shared VM; they do not test a pinned worker on a separate CPU
on physical Linux.

### Test matrix

- Deterministic: drop an interior or final live packet, a gap request,
  a repair packet, and a durable ACK. Include duplicate requests across
  receive turns, queue-full and partial-send cases, and term changes
  during replay. Assert quorum durability before success.
- Five-voter Docker: compare healthy load, a single paused follower,
  the same loss on two, three, and four followers, a WAL stall, and leader
  loss during catch-up. With the leader healthy, losing the same frame on
  three followers is the first case that cannot commit on initial delivery
  alone. Stop offering on schedule and wait for all five
  apply frontiers in completed runs. Measure socket-to-durable-ACK
  p99 with a real client separately from in-process offered load.
- Physical 1 GbE and 10 GbE: record leader NIC egress and switch/follower
  counters alongside encoded live/repair bytes, repair queue age, accepted
  and durable lag, and WAL sync time. Require one-copy healthy live
  egress, a shrinking durable gap under admitted load, and bounded
  commit latency when enough voters are healthy. Record all-voter
  drain and write availability after failure separately.

Precedents: [NORM selective repair and suppression](https://www.rfc-editor.org/rfc/rfc5740.html#section-5.3),
[PGM transmit windows and repair](https://www.rfc-editor.org/rfc/rfc3208.html#section-5),
and [Aeron Archive replay merge](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/client/ReplayMerge.java).
