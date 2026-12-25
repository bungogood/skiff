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

For UDP unicast, start with the transport behaviors QUIC validates in
userspace: [receiver-advertised byte limits](https://www.rfc-editor.org/rfc/rfc9000.html#section-4),
[selective ACK ranges and loss detection](https://www.rfc-editor.org/rfc/rfc9002.html#section-6.1),
and a [probe timeout](https://www.rfc-editor.org/rfc/rfc9002.html#section-6.2)
that does not declare every outstanding packet lost. Apply the ideas to
Skiff's log ranges rather than making Raft interpret transport ACKs as
durability. Each peer needs a bounded record of outstanding attempts,
including which ranges the receiver has kept, which still need service,
and how far the receiver can accept more. Refresh volatile state within
the current term and receiver incarnation; a reset or expired hint
must leave a finite path to retransmission. The sender should still be
able to advance healthy peers when one peer has no receive credit.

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

### Packet captures and runtime scheduling

Capture only the benchmark port at both the leader and the impaired
follower's virtual interfaces. A separate container in each node's
network namespace keeps the capture running when the voter process
is paused. Limit the snapshot to the transport and Skiff headers;
parse append ranges offline and count repeated entry indexes per
destination. Separate interface arrival, UDP receive-buffer drops,
contiguous accepted progress, and durable progress. Use TCP advertised
windows and TCP sequence-space overlap as transport signals, distinct
from Skiff's Raft ACKs.

The initial file-backed capture altered the multicast timing enough to
invalidate it as a performance baseline. The repeat captures write
to VM memory and collect files after all voters apply. On diagnostic
builds, the runtime samples one turn per 128, summarizes every
250 ms, and measures heartbeat work separately. These are sampled wall
times subject to descheduling, not CPU profiles; the high-level
phases include any nested core or transport work they invoke.

The initial clean UDP-unicast capture is sufficient to establish
amplification without visible delivery loss: of 56.80M leader data
entry occurrences, 25.60M were the four intended copies of 6.40M
commands and 31.20M (55%) were repeated indexes at the same
destination. All 325,014 captured leader data datagrams to voter 5
matched its interface capture, and every voter reported zero
UDP receive-buffer drops. This establishes traffic amplification in
the application, independently of a slow follower or multicast.
The initial paused TCP trace shows the opposite receiver behavior:
voter 5 sent 39 zero-window packets on the leader-to-follower
TCP connection over about 202 ms. The kernel made the receiver's
capacity visible to that peer even while the voter process was stopped.

The RAM-backed multicast repeat paired all 301,783 leader append
datagrams with copies at the paused follower's interface, with no
reported capture drops. Of 13.09M transmitted entry occurrences,
6.69M (51%) repeated indexes. Voter 5 still reported 6,531 UDP
receive-buffer errors, and its durable gap grew by roughly 276k
entries/s during the remaining offer. Interface delivery therefore
did not imply socket admission or useful log progress. All five
applied 6.4M by 11.76 s. These are Docker VM interface observations,
not physical wire measurements.

Without interface capture, the lightly sampled clean unicast run
at a 1,000 Mbps pacing target took 24.05 s for full apply. In the
8 s offer it reported a peak sampled outbound queue of 12.09 MB,
about 3.1 ms mean wall time per heartbeat call, and no writer gate
in sampled leader receive turns. The leader's main thread spent
roughly 0.20 s runnable but waiting for CPU in the measured offer
interval. In the packet capture the leader sent about 615 Mbps of
virtual-interface traffic during offering, despite the pacing target.
Between seconds 1 and 8, the median gap between leader data
datagrams was 3.8 µs, but the 99th percentile was 375 µs. This is
bursty pacing, not a steady link clock; the long gaps include
intentional batch spacing as well as application and scheduler delay.
These measurements separate configured pacing, actual traffic, and
useful goodput.

For the measured offer, four copies of just the 32-byte commands
already require 819.2 Mbps. At the observed 615 Mbps, even a perfect
loss-recovery policy could not sustain 800k/s on this unicast run;
it also needs the scheduler to make more of the configured send
budget available. That calculation ignores headers and is a lower
bound on the required rate.

A separate unpaced unicast run applied everywhere by 16.16 s and
handed off 977 MB, versus 1,842 MB in the paced diagnostic run.
It also generated receive-buffer drops; the leader's maximum
heartbeat lateness rose from about 2 ms to 31 ms during offering and
213 ms during drain. Removing pacing trades a deep send queue for
bursts and long runtime turns in this setup.

### UDP-unicast progress probes

The first benchmark-only change used one empty append instead of
bulk replay when a peer showed fresh contiguous receive or durable
progress. With the same 1,000 Mbps pacing and sparse tracing, the
clean run fell from 24.05 s and 1,842 MB to 10.01 s and 845 MB.
It failed the pause test: four voters applied 6.4M entries, but
the paused voter reached only 1.90M at the 150 s drain watchdog.
After the leader finished, the follower advanced about 2,300/s,
with barely any accepted-to-durable backlog. That is consistent
with a 2 KiB exact-repair allowance every 20 ms for 32-byte commands.
The trickle refreshed the probe shortcut often enough to displace
bulk service. A progress check must not treat a stream of small
gap repairs as evidence that the receiver can catch up.

A second benchmark-only variant required at least 512 newly observed
entries since the previous retry and allowed the probe only if the
peer's eligible repair window reached leader commit. Otherwise it
kept normal replay. This threshold was chosen to distinguish steady
progress from small exact repairs in this workload.

| UDP unicast at 1,000 Mbps, 800k/s for 8 s | All five applied 6.4M | Leader encoded handoff |
| --- | ---: | ---: |
| Original, clean (no capture, sparse tracing) | 24.05 s | 1,842 MB |
| Progress-only probe, clean | 10.01 s | 845 MB |
| Progress-only probe, pause | Incomplete at watchdog | 713 MB |
| Progress threshold and window guard, clean | 9.79 s | 845 MB |
| Progress threshold and window guard, 199–208 ms pause (two runs) | 12.79–13.09 s | 962–963 MB |

The initial paused UDP-unicast capture completed in 24.30 s and
handed off 1,839 MB; the captured TCP pause control completed in
8.81 s and handed off 916 MB. The captured and uncaptured timings
are separate controls. The guarded prototype reduced amplification
without stranding the paused voter in either repeat, but did not
beat the TCP pause control. Neither probe variant is enabled in
production; the follow-up is bounded per-peer tracking of actual
repair attempts and receive credit rather than a workload-specific
progress threshold.

## Five-voter, 60-second durable comparison

One ARM64 Docker Desktop VM, five voters, a 2 MiB WAL group profile,
20 ms heartbeats, and 500,000 32-byte entries/s offered for 60 seconds
by the in-process generator. Voter 5 was stopped for about 205 ms
at 24 seconds in each run. TCP carried live and repair data over TCP;
UDP used multicast for both, with point-to-point control and a 450 Mbps
configured pacer. All voters stayed up through final apply. One run
per mode; the selective-repair demo was not integrated into either.

| Metric | TCP | UDP multicast |
| --- | ---: | ---: |
| Leader committed by end of offer (sampled) | 29.91M | 25.74M |
| Leader applied all 30M | 60.07 s | 70.14 s |
| All five applied all 30M | 60.25 s | 79.36 s |
| End-to-end all-voter goodput | 498k entries/s | 378k entries/s |
| Leader encoded transport handoff | 3.98 GB | 2.57 GB |

Multicast saved 36% of leader handoff bytes overall. Of its 2.57 GB,
0.99 GB was live traffic, 8.8 MB was targeted gap repair, and 1.57 GB
was periodic replay. Voters 2 and 3 were already behind before the
pause and finished last, with peak sampled durable gaps of about
5.9M entries. Their accepted and durable frontiers stayed close
even while trailing the leader. Voter 5, which was paused, finished
with the leader. This run demonstrates sustained replay amplification;
it does not isolate the effect of the pause.

Grafana: [TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-16279-01-tcp-2m-0-hb20-minute-pause5-5v-500000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798072545962&to=1798072609212)
and [UDP multicast](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-16404-01-udp-multicast-2m-450-hb20-minute-pause5-5v-500000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798072611715&to=1798072694077).
The times are relative to the generator's offer start. Handoff
counters do not measure NIC wire bytes. The benchmark does not
measure client socket-to-durable-ACK latency or a physical link ceiling.

## Selective repair in Skiff

The UDP multicast transport can A/B receiver-driven recovery with
the existing heartbeat-driven replay policy:

```toml
[performance]
multicast_repair = "selective-directed"
```

`periodic` is the default. `selective` keeps both live data and
repair on multicast. `selective-directed` multicasts live traffic
and the overlapping parts of repair requests, and sends a single
receiver's ranges over UDP unicast on the primary socket. Set the
same mode on every voter in a test cluster.

On the selective path the leader uses a point-to-point probe to
advertise its live frontier. A follower returns the oldest gap up
to the first retained entry, or the observed frontier if no later
body was retained. The leader intersects these requests with the
existing durable flight window and caps each service batch at
4,096 entries or 192 KiB of replication accounting. The existing
Raft predecessor checks and WAL ACK path still apply. A probe can
refresh a lost durable ACK only through the follower's own matched,
durable prefix. The common-prefix search on leadership changes uses
the existing Raft path.

The watermark is the logical live frontier, rather than a socket
receipt. For repairs, each encoded datagram carries its term and
range in the sender queue. Backpressure does not mark a repair as
sent: only the accepted prefix of the UDP batch updates the peer's
attempt. An attempt expires after two retry heartbeat ticks once its
whole range hits the socket, or after eight ticks without further
handoff, so a discarded queue entry cannot suppress repair forever.
The receiver reports its oldest gap and does not advertise a full
bitmap. Production defaults remain at `periodic`.

In the 60-second, 500k/s, five-voter pause workload above, the first
all-multicast selective build committed about 502k/s from five seconds
to one second before the pause, while handing off 134 Mbps of encoded
traffic. After the pause it fell to about 273k/s through offer end.
All five applied 30M entries by 100.94 s. It emitted no periodic
replay, but requested repair took 2.37 GB out of 3.36 GB of leader
handoff. Merely making replay receiver-driven did not improve this
workload: repair for individual lagging receivers still consumed
receive capacity on the healthy ones.
[Grafana run](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-18389-01-udp-multicast-2m-450-hb20-selective-pause5-5v-500000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798073885026&to=1798073988967).

Directing single-receiver repairs, before tracking socket handoffs,
cut that completion time to 92.09 s and leader handoff to 2.76 GB.
Only 52.7 MB of the handoff was shared repair; the other repair
traffic was primarily directed. Followers saw a combined 4,204
UDP receive-buffer errors versus 12,184 with all-multicast selective
repair. Voter 5 was within 13,200 entries of the leader's durable
commit after the pause, and voters 2 and 3 finished last. Leader
non-live handoff rose from 35 MB at 30 s to 729 MB at 60 s. The
long drain was therefore not just the paused follower remaining
behind. This improved the selective prototype; it still trailed
the 79.36 s periodic multicast baseline.
[Grafana run](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-18924-01-udp-multicast-2m-450-hb20-directed-pause5-5v-500000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798074067757&to=1798074162850).

With socket-handoff tracking, the directed prototype finished in
115.19 s and handed off 3.37 GB. It still kept up before the pause
(503k commits/s in the steady pre-pause interval); it sustained
221k commits/s from shortly after resume to offer end. It sent
only 9.9 MB of shared repair, and still handed off about 2.37 GB
beyond live data and shared repair, primarily directed repairs.
Socket-handoff tracking gave the retry deadline the right input,
but this run did not show a performance win. These are single
trials on a shared VM; the last run also had higher WAL sync times
before the pause. The paused result does not justify enabling the
selective policy by default. The next design question is what range
a recovering receiver can use at once: the prototype still
materializes large repair runs from a first-gap report, without the
demo's selective receive bitmap or independent receiver credit.
[Grafana run](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-19778-01-udp-multicast-2m-450-hb20-accepted-pause5-5v-500000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798074356996&to=1798074475182).

### No injected pause, same-build control

Both runs offered 500k/s for 60 seconds and all five voters applied
30M entries. TCP finished in 104.48 s (287k/s all-voter goodput)
with 4.48 GB of leader handoff. Selective-directed multicast finished
in 116.63 s (257k/s) with 4.14 GB of leader handoff, of which 0.99 GB
was live traffic. The pause is therefore not necessary to reproduce
high repair overhead. The TCP control was itself 44 s slower than
the earlier paused TCP run; mean leader WAL sync during the offer
was about 3.75 ms in both clean runs versus 1.39 ms in the earlier
TCP baseline. Compare the transports within the clean pair;
the shared-VM results do not isolate WAL contention from transport cost.
[TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-20270-01-tcp-2m-0-hb20-clean-control-pause0-5v-500000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798074647264&to=1798074754748)
and [selective-directed multicast](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-20300-01-udp-multicast-2m-450-hb20-clean-directed-pause0-5v-500000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798074521237&to=1798074640863).

### Where the long drain occurred

The generator schedules offers on a clock and keeps trying to admit
any backlog after the offer window. At 60 s the clean TCP leader had
admitted 18.805M entries, with 18.801M already durable, committed and
applied. The four followers had applied about 18.77–18.81M as well.
About 11.2M scheduled entries had not yet entered the log. The 44.48 s
tail was dominated by feeding that backlog through the pipeline,
not by applying an already-committed log.

The earlier TCP run admitted 29.912M by 60 s. WAL group sizes were
comparable: typical five-to-ten-second intervals averaged roughly
0.16–0.25 MiB per leader sync in the slow run versus 0.17–0.19 MiB
in the earlier run. During seconds 5–10 in the slow run, observed
mean sync calls took about 15 ms on the leader and sampled followers,
versus about 1.2 ms earlier. Total leader time in WAL sync calls was
41.31 s versus 13.99 s. This locates a shared persistence slowdown;
the sync timing alone cannot distinguish the disk backend, VM
scheduling, or contention during the writeback.

4.48 GB of TCP handoff over 104.48 s averages 42.9 MB/s across
the leader's four destinations. The planned offer itself represents
64 MB/s of command bodies across four copies before framing, so this
run is not a TCP saturation test. A separate raw TCP control on the
same Docker VM sent 512 MiB apiece to four bridge-network receivers
in 0.391 s (about 5.5 GB/s aggregate). It had no framing, application
work, or writes at the receivers. It tests virtual-network headroom,
not durable throughput or the physical NIC.

In a short disk–RAM–disk control at the same 500k/s offer, five
million entries finished on all five voters in 10.12 s, 10.24 s,
and 10.17 s, respectively. The same binary and 384 MiB initial WAL
segment size were used in each test; the smaller segment fits the
test-only tmpfs mount. The two disk runs averaged 1.80 and 1.98 ms
per leader WAL sync; tmpfs was about 1 µs. This short control did
not reproduce the 60-second slowdown. It establishes that the
usual short-run disk cost fits the offer rate, not that long-run
persistence or CPU contention is absent.
[Disk](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-21378-01-tcp-2m-0-hb20-overlay-wal-pause0-5v-500000ps-10s-drain%2Fskiff-node&var-window=5s&from=1798074972867&to=1798074985991),
[RAM](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-21378-02-tcp-2m-0-hb20-ram-wal-pause0-ram-wal-5v-500000ps-10s-drain%2Fskiff-node&var-window=5s&from=1798074989018&to=1798075002257),
and [disk repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-21378-03-tcp-2m-0-hb20-overlay-repeat-pause0-5v-500000ps-10s-drain%2Fskiff-node&var-window=5s&from=1798075004522&to=1798075017690).

Compressing the same five million entries into a five-second,
1M/s offer produced all-voter completion at 5.26 s on disk, 5.31 s
on tmpfs, and 5.22 s back on disk. The disk runs delivered about
950–958k entries/s and 130–131 MB/s of leader handoff through drain.
Removing sync latency still did not speed up this burst. A longer
disk-backed control must reproduce the slow interval before these
measurements can identify what caused it.
[Disk](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-21550-01-tcp-2m-0-hb20-overlay-burst-pause0-5v-1000000ps-5s-drain%2Fskiff-node&var-window=5s&from=1798075033070&to=1798075041335),
[RAM](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-21550-02-tcp-2m-0-hb20-ram-burst-pause0-ram-wal-5v-1000000ps-5s-drain%2Fskiff-node&var-window=5s&from=1798075041936&to=1798075050244),
and [disk repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-speed-21550-03-tcp-2m-0-hb20-overlay-burst-repeat-pause0-5v-1000000ps-5s-drain%2Fskiff-node&var-window=5s&from=1798075050628&to=1798075058851).

### Native Linux storage bypass

Venera is a 16-CPU x86-64 Linux host with 61 GiB RAM and an NVMe
drive. The TCP control puts five independent Skiff processes on
`127.0.0.1`, with a separate listening port for each voter. All
replication traffic stays on-box. The physical Ethernet link
reported 100 Mb/s full duplex, but is not used for the data path;
only SSH management and sparse OTLP export leave the box.

The fake storage regenerates only known benchmark commands for cold
repair reads, using the simulated persisted index as the visibility
fence instead of retaining millions of payloads. It refuses a term
change or suffix replacement and offers no restart durability. The
normal build still opens its disk WAL. Both use OTLP with the same
Grafana instance.

The first fake build completed writes inline. That was a poor disk
control: it removed the asynchronous writer's batching as well as
disk I/O. The 1.5M-entry smoke run handed off 6.03M TCP frames
(roughly one per entry per follower) and 499 MB, and took 14.05 s
for all voters to apply. The 30M-entry run timed out with about 15M
applied. The data path was on loopback, so this run shows the cost of
per-entry completion and framing rather than a router limit. Use a
batched fake that keeps the production writer queue and group
completions to isolate the storage backend.

With the real NVMe WAL, five-voter TCP reached 30M applied on every
voter in **64.20 s** at the 500k/s, 60-second offer. The leader
committed 28.36M by offer end and handed off 6.12 GB over the run.
Mean leader WAL sync was 12.0 ms during the offer, so the more
expensive syncs did not reproduce Docker Desktop's 104.48 s result.
The native run retained early replication and a 2 MiB WAL-group
limit, as in the Docker controls.
[Venera NVMe run](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798075478-tcp-disk-500000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798075478657&to=1798075545854).

Keeping the same writer, queue limits and group delay but swapping
out the disk backend, the batched fake applied all 30M entries
on all five voters in **60.21 s**. It committed 29.90M simulated
entries by offer end and handed off 3.98 GB. Host-wide Linux I/O
pressure (`io full`, fraction of elapsed time) fell from 29.1% to
0.01%; CPU pressure (`cpu some`) was below 0.2% in both runs.
The two runs show that the on-box TCP path kept up with this offer
without disk I/O, and that persistence affected completion time
and retransmission/handoff volume under the tested profile.
This pair does not establish the loopback saturation rate or a
between-host network result.
[Venera batched fake run](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798075559-tcp-fake-batched-500000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798075559604&to=1798075622814).

For multicast on Venera, each voter uses a separate Linux network
namespace. The five namespace interfaces connect through veth pairs
to a private software bridge with no route to the host Ethernet
interface. Unlike loopback-bound TCP, that lets us use Skiff's normal
multicast socket settings, including disabling sender-side multicast
loopback. Only metrics pass out of the lab, through a Unix socket to
the existing SSH telemetry tunnel.

At 1M entries/s offered for 20 seconds with batched fake storage,
both multicast modes applied 20M on every voter by 20.25 s
(about 988k/s including drain), as did the same-topology TCP control.
TCP handed off 2.71 GB, periodic multicast 695.43 MB and
selective-directed multicast 666.71 MB. Periodic multicast sent
29.37 MB of replay; selective-directed sent none. This was a clean
run at a configured 450 Mb/s multicast pacer, with no injected loss
or pause. This is a non-durable, on-box result.
[Periodic](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798075854-udp-periodic-1000000ps-20s-drain%2Fskiff-node&var-window=5s&from=1798075853922&to=1798075877171)
[selective-directed](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798075876-udp-selective-1000000ps-20s-drain%2Fskiff-node&var-window=5s&from=1798075876295&to=1798075899545)
and [TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798075898-tcp-control-1000000ps-20s-drain%2Fskiff-node&var-window=5s&from=1798075898592&to=1798075921842).

The same 20-second experiment with the real NVMe WAL also reached
all-voter apply on all 20M entries in about 20.24 s across modes.
TCP handed off 2.70 GB, periodic multicast 693.42 MB, and
selective-directed multicast 664.91 MB. Mean leader WAL sync was
about 5 ms in each run. These results use early replication and
still require durable quorum acknowledgement for commit. They
establish about 988k entries/s of durable all-voter throughput on
Venera for this duration, not a sustained bandwidth ceiling.
[Periodic](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798075937-udp-disk-periodic-1000000ps-20s-drain%2Fskiff-node&var-window=5s&from=1798075937337&to=1798075960577),
[selective-directed](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798075960-udp-disk-selective-1000000ps-20s-drain%2Fskiff-node&var-window=5s&from=1798075960515&to=1798075983761),
and [TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798075983-tcp-disk-control-1000000ps-20s-drain%2Fskiff-node&var-window=5s&from=1798075983507&to=1798076006752).

### Venera 60-second durable ramp

Five NVMe-backed voters use the same private bridge. UDP uses
`selective-directed` and a configured 450 Mb/s pacer. The offer
rate is stepped up and each run drains to full apply. At 800k/s,
steady leader commit was 800k/s for both modes after startup.
At 1M/s, neither kept up for the minute; both drained fully.
The TCP run was first at that rate.

| Offered/s | Transport | Committed at 60 s | All five applied | All-voter goodput | Leader handoff |
| ---: | --- | ---: | ---: | ---: | ---: |
| 800k | TCP | 47.82M | 60.24 s | 797k/s | 6.46 GB |
| 800k | selective UDP multicast | 47.82M | 60.24 s | 797k/s | 1.59 GB |
| 1M | TCP | 56.36M | 72.59 s | 827k/s | 9.50 GB |
| 1M | selective UDP multicast | 49.81M | 69.06 s | 869k/s | 2.42 GB |
| 1.2M | TCP | 71.73M | 60.24 s | 1.195M/s | 9.76 GB |
| 1.2M | selective UDP multicast | 71.73M | 60.24 s | 1.195M/s | 2.40 GB |
| 1.4M | TCP | 72.96M | 82.95 s | 1.013M/s | 13.22 GB |
| 1.4M | selective UDP multicast | 68.91M | 72.85 s | 1.153M/s | 3.52 GB |

The 1M/s runs hit different I/O regimes. TCP committed about 1M/s
from 10–50 s, then fell to 658k/s at 50–60 s and about 289k/s while
draining. Mean leader WAL sync rose from 5 ms to 9.9 ms and then
52 ms in those intervals. Multicast committed 479–541k/s for the
first 30 s, with mean leader sync around 30–32 ms; it recovered
to roughly 1.19M/s at 40–60 s with 5.2 ms syncs, catching up on
the scheduled offer backlog. Host I/O pressure rose in the slow
intervals. The completion ordering is real for these runs but
does not isolate the transport ceiling or the cause of the NVMe
variability. At 64 WAL bytes per entry per voter, the 800k/s and
1M/s offers represent 256 MB/s and 320 MB/s, respectively, of
aggregate WAL records on Venera's one shared drive, before
filesystem and checkpoint overhead.

Grafana: [800k TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798076108-tcp-ramp-800000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798076108306&to=1798076171546),
[800k UDP multicast](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798076044-udp-ramp-800000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798076044301&to=1798076107546),
[1M TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798076172-tcp-ramp-1000000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798076172235&to=1798076247823),
and [1M UDP multicast](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798076248-udp-ramp-1000000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798076249033&to=1798076321097).

At **1.2M/s** both transports kept up while writing roughly
384 MB/s of WAL records across the five voters. Multicast sent
75% fewer leader bytes. At **1.4M/s** both had substantial
generator backlog at offer end and needed a drain. TCP had more
committed at 60 s, but leader mean WAL sync rose to about 30 ms
during its drain, versus about 5 ms for multicast. Multicast
handoff stayed around 386–390 Mb/s under the 450 Mb/s configured
pacer and spent 349 MB on shared gap repair alone. This makes
the pace cap and repair overhead candidates for the multicast
limit; the comparison does not separate them.

The time series distinguishes the slowdowns: TCP held about
1.40M commits/s at 20–40 s with 5.3 ms mean leader WAL sync,
then fell to 464k/s at 50–60 s while sync rose to 30.9 ms.
Multicast's leader held about 398 Mb/s of encoded handoff from
20 s through the drain, with a nonempty paced queue, no observed
paced-queue drops and mean sync near 5.1 ms. The leader's paced
egress was constraining that multicast run; this was an on-box
software limit, not a measurement of Ethernet bandwidth.

Grafana: [1.2M TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798076393-tcp-ramp-1200000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798076393374&to=1798076456618),
[1.2M UDP multicast](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798076329-udp-ramp-1200000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798076329050&to=1798076392295),
[1.4M TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798076458-tcp-ramp-1400000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798076457996&to=1798076543946),
and [1.4M UDP multicast](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798076545-udp-ramp-1400000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798076545693&to=1798076621538).

#### Raising the multicast pace to 650 Mb/s

| Offered/s | Committed at 60 s | Four voters applied all | All five applied | Leader handoff |
| ---: | ---: | ---: | ---: | ---: |
| 1.4M | 83.67M / 84M | 60.19 s | 90.00 s | 4.84 GB |
| 1.6M | 84.67M / 96M | 78.70 s | 146.02 s | 7.23 GB |

At 1.4M/s, raising the pacer let the leader and three followers
keep up, but voter 3 started falling behind around 20 s and had
accepted 46.50M and persisted 46.49M at offer end. At 1.6M/s it
fell behind earlier and had accepted and persisted about 22.84M
at offer end. In both runs its accepted prefix tracked its durable
prefix, its mean WAL sync stayed around 5.4 ms during the offer,
and runtime receive gating attributed only about 12 ms total to a
storage barrier. Its lag was primarily before admission to its WAL.
These runs didn't capture per-namespace UDP loss, so they don't
distinguish socket drops from transport or receiver scheduling and
repair behavior. Raising the pacer improved quorum progress at
1.4M/s, but did not raise the demonstrated sustained rate for all five.

[1.4M multicast at 650 Mb/s](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798076646-udp-pacer650-1400000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798076646452&to=1798076739453)
and [1.6M multicast at 650 Mb/s](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798076741-udp-pacer650-1600000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798076741324&to=1798076890340).

A repeat at 1.4M/s and 650 Mb/s **did sustain the offer**: the
leader committed 83.68M by 60 s, and all five applied all 84M
by 60.24 s (1.394M/s including drain). The leader handed off
2.79 GB, of which 2.78 GB was live traffic. All five network
namespaces reported zero UDP receive-buffer errors, send-buffer
errors and other UDP input errors. Voter 3 applied its final
entry within one telemetry interval of the other voters. This
raises the best observed all-voter rate; the earlier 90 s run
at the same settings means 1.4M/s is not yet repeatable. The
zero counters in the successful repeat cannot identify the
cause of the earlier stall.
[1.4M repeat with UDP counters](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798076950-udp-pacer650-counters-1400000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798076950119&to=1798077013361).

At 1.6M/s, a separate run with UDP counters applied all 96M on
all five voters in **60.79 s** (1.579M/s through drain). The
leader committed 94.73M by offer end and handed off 3.78 GB.
Mean WAL sync was about 5.6 ms on all five. All five namespaces
reported zero UDP input, receive-buffer, and send-buffer errors,
including in the one-second samples. This run kept up within
the benchmark tolerance, unlike the earlier 146-second result.
It raises the best observed rate, but the cause of the earlier
receive/repair stall remains unproven.
[1.6M repeat with UDP counters](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798077445-udp-pacer650-counters-1600000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798077445280&to=1798077509072).

The immediately following, lower **1.5M/s** offer at the same pace
finished all 90M on all five in **92.36 s**. All five again
reported zero receive-buffer errors, but this time voters fell
behind together. At 60 s the leader had admitted only 43.36M
and committed 43.30M of the scheduled 90M. Mean WAL sync rose
to 19.1–19.4 ms during the offer, with 29% host-wide full I/O
pressure over the run versus about 16% in the successful 1.6M/s
trial. Thus the lower-rate run demonstrated a persistence/admission
stall, distinct from the earlier single-follower receive/repair
stall. Do not interpret the rates as a fixed capacity ordering.
[1.5M repeat with UDP counters](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798077511-udp-pacer650-counters-1500000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798077511590&to=1798077606945).

At **1.8M/s** and the same 650 Mb/s pace, we reproduced a
receive-loss transition with Linux instrumentation. Voter 2 had
**116 UDP receive-buffer drops**, all at 20–30 s; every other
voter reported zero. Voter 2's apply rate went from about 1.56M/s
before the loss to about 340k/s afterward, with no further UDP
receive-buffer errors. At 60 s it had accepted and applied about
46.61M, roughly 41M behind the leader commit, while its accepted
and durable indexes were only about 4,100 entries apart. The other
voters finished in about 74.3 s. All five applied 108M by
**119.66 s**. The leader handed off 6.73 GB, of which 3.56 GB
was live. A brief socket loss coincided with a much longer
repair problem.

NVMe writes averaged about 507–517 MB/s in the first 20 s and
390–395 MB/s after the lag appeared, with 49–53% block-device
busy time and approximately 1.8–1.9 ms per flush across those
intervals. Voter 2's WAL sync averaged 5.47 ms during the offer;
there was no persistence-latency spike corresponding to its fall
behind. `ss -um` showed a receive limit of **425,984 accounting
bytes** on each UDP socket despite requesting 4 MiB. The host
`net.core.rmem_max` is 212,992 bytes, and Linux reports double
the accepted request. Forcing a larger buffer was denied in the
unprivileged lab; no host settings were changed.

A 10-second `perf record` at 49 Hz sampled the leader and voter 2
around 30–40 s (547 userspace cycle samples, no lost samples).
The top sampled symbol was `Runtime::queue_effects` (15.5%);
the WAL history reader accounted for 5.5%, excluding other
history-related work. This sample identifies replay-path CPU costs,
not their causal contribution or kernel hot spots.
[1.8M stress run](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798077616-udp-perf650-1800000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798077616175&to=1798077738834).

The profile is a flat, combined **userspace cycle** sample of the
leader and voter 2, not a wall-time breakdown. Sampling started
after the receive-drop burst, so it shows recovery work, not the
cause of the initial buffer overflow. `queue_effects`
dispatches ordinary Raft effects as well as repair: it handles
persistence submissions, apply, and batching/queueing outbound
frames. Its 15.5% share is therefore not a measurement of the
repair scheduler alone. `accept_next_append` is receiver-side
work; `propose` is leader-side. The old report did not preserve
separate per-process sample counts.

The history telemetry independently shows what changed after
the loss. At 20 s the leader had loaded no cold WAL pages and
already handed off about 217 MB beyond live data. By 40 s it
had loaded 32.5k cold pages, and by the end it had loaded 383k,
spending 7.3 s inside page loads. This is time on the history
read path, not necessarily device wait: the file reads can hit
the kernel page cache and also parse records and clone buffers.
It accounts for part of the long drain. The profile suggests
reducing repair work before materializing append effects and
reading cold history, rather than treating the top symbol as a
standalone optimization target.

### Matched 1.8M/s TCP control

TCP on the same private bridge applied all 108M on all five voters
in **69.64 s** (1.551M/s including drain), versus multicast's
**119.66 s** (903k/s). TCP committed 93.13M by the end of the
60-second offer, versus 87.57M for multicast; at that point
the TCP followers' applied indexes were all near the leader's,
whereas the multicast follower that had dropped packets was
about 41M behind. TCP's leader handed off 14.93 GB, versus
6.73 GB for multicast. TCP hit an admission limit at this offer
too: about 14.85M scheduled entries had not entered the log at
60 s. Its leader mean WAL sync was 5.6 ms both during the offer
and through drain. The disk reported about 505–510 MB/s of
writes and 52–54% busy in the sampled windows; there was no
large sync-latency excursion comparable to earlier TCP stalls.

The matched TCP profile recorded 903 userspace cycle samples at
the same 49 Hz and 30–40 s interval. Leader sorting of per-peer
append effects in `Node::replicate_all` accounted for **22.8%**
of the combined samples (17.3% quicksort, 5.5% insertion sort).
`append_message` was another **8.2%**. The sort groups identical
appends for shared encoding, so removing it outright would give
up that reuse. A candidate optimization is to merge the per-peer
index ranges first and emit each index with its destinations in
order, avoiding the per-entry sort while preserving shared
encoding. The sample shows a CPU cost, not how much throughput
that change would buy.

[Matched TCP control in Grafana](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798078045-tcp-perf-1800000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798078045791&to=1798078118436).

### Recovery hold experiment

`performance.multicast_repair = "selective-recovery"` adds a
live-send hold to selective-directed repair. When the live tip
is at least four replication windows beyond a follower that
recently reported an advancing gap prefix, the leader stops
extending the live stream so repair can use the existing pacer.
The current version records the live tip at the start of the
hold and waits for that follower to reach it, or for four
heartbeat ticks without a newer gap prefix. Repeated requests
without progress do not renew it, so an unresponsive voter
cannot hold the stream indefinitely. A heartbeat can resume the
pending live tail even if the application offers no new commands.

Live handoff already in the queue can still complete. This policy
trades some healthy-voter throughput during catch-up for a chance
to reduce all-voter drain; periodic repair is still the default.
A deterministic test checks both resumption after catch-up and
expiry when the same request is repeated. The matched Venera
experiment uses a deliberate 150 ms pause of voter 3 during the
offer so both policies have a recovery event to service.

The first version, which released the hold once the gap was
smaller than four replication windows, was tested against
selective-directed repair at 1.6M/s offered for 60 s and a
650 Mb/s pacer:

| Policy | All five applied | Max sampled voter 3 durable gap | Leader handoff |
| --- | ---: | ---: | ---: |
| Selective-directed | 164.77 s | 58.22M | 8.65 GB |
| Recovery hold, release at threshold | 125.61 s | 78k | 5.77 GB |

The hold limited follower divergence but did not keep up with
the offer. The NVMe baseline was already slower before the
pause: its 5–14 s mean sync was 39.2 ms and the leader committed
438k/s, versus 5.4 ms and 1.56M/s for the hold run. The 39 s
completion difference therefore cannot be attributed to the
policy alone. The hold run still sent about 416–418 Mb/s at
20–50 s while all voters advanced at 785k/s, roughly twice the
traffic needed for one live copy at that rate. Releasing at the
threshold let new live data run ahead again before the follower
could use it; the fixed handoff point removes that early
release. A separate batched fake-storage comparison isolates
recovery from the changing NVMe state.

[Selective-directed control](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798078342-pause-directed-1600000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798078342584&to=1798078510350)
and [first recovery hold](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798078512-pause-hold-1600000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798078512824&to=1798078641433).

Removing disk I/O while preserving writer batches isolated the
first hold's tradeoff. The 150 ms pause caused about 5,800
receive-buffer drops on voter 3 in both runs. Selective-directed
repair finished in **113.02 s**; healthy voters finished around
68.4 s but voter 3 peaked at a 62.27M-entry durable gap. The
threshold-release hold finished in **100.08 s** and kept the
peak gap near 235k, but all voters slowed together after the
pause: the leader averaged just 845k commits/s for the rest of
the offer. Its 5.55 GB of handoff was an improvement over the
control's 6.61 GB, but still far beyond the 3.17 GB of live data.
Neither run met the rate. The test isolates a repair-policy
problem independently of NVMe latency.

[Threshold hold with fake storage](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798078670-pause-fake-hold-1600000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798078670651&to=1798078773732)
and [selective-directed fake-storage control](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798078773-pause-fake-directed-1600000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798078772946&to=1798078888966).

Using the fixed handoff point with the same fake-storage
workload, all five applied 96M entries in **68.21 s**, with
5,821 pause-induced receive-buffer drops on voter 3. Its
peak sampled durable gap was 94k. Every voter finished within
0.15 s of the others; the remaining 8.21 s drain was chiefly
an offer/admission backlog, not one lagging voter. The leader
handed off 4.52 GB, including 3.17 GB live. After the pause,
the leader averaged 1.36M commits/s and about 562 Mb/s handoff,
so this still did not sustain 1.6M/s.
[Fixed handoff with fake storage](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798078906-pause-fake-fence-1600000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798078906753&to=1798078977965).

The matched TCP comparison used the same 1.6M/s, 60-second
offer and 150 ms voter-3 pause. Each run applied all 96M
entries on every voter. These runs predate the send-frontier
change below.

| Storage | Transport | All five applied | Leader handoff |
| --- | --- | ---: | ---: |
| Batched fake | TCP | 61.76 s | 13.09 GB |
| Batched fake | fixed-handoff multicast | 68.21 s | 4.52 GB |
| NVMe WAL | TCP | 62.44 s | 13.27 GB |
| NVMe WAL | fixed-handoff multicast | 61.58 s | 3.88 GB |

In the NVMe pair, mean WAL sync was about 5.5 ms in both
runs. The paused multicast voter recorded 5,675 UDP
receive-buffer drops, but finished within 0.06 s of the last
voter. The leader averaged 1.576M commits/s after resume,
compared with 1.539M/s for TCP. A single pair is not evidence
that multicast is faster; it does show comparable durable
completion and about 71% fewer leader bytes in this trial.
[Fake TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798079000-pause-fake-tcp-1600000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798079000209&to=1798079064969),
[NVMe multicast](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798079064-pause-disk-fence-1600000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798079064468&to=1798079129046),
and [NVMe TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798079131-pause-disk-tcp-1600000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798079131268&to=1798079196705).

The recovery hold now also uses the live-send frontier known
to the runtime. Probes advance through live batches accepted
by the UDP socket or explicitly discarded by the bounded
outbound queue, not just batches planned by Raft. A probe
cannot declare socket receipt or make an entry durable. The
explicit discard case ensures a dropped final live frame
can still be requested when no later live packet is sent.

In the matched fake-storage pause runs, both versions delivered
about 1.57M/s to the slowest voter before the pause, and voter 3
recorded 5,821 versus 5,829 drops during it. After the pause,
the planned-watermark version stayed near 1.36M/s while
handing off about 562 Mb/s; the resolved-send version mostly
held 1.6M/s at about 425 Mb/s. All five applied by **60.21 s**
instead of **68.21 s**. Total handoff fell from 4.52 GB to
3.19 GB, with essentially the same live volume. The new
watermark improved recovery without preventing the initial
drop burst. This isolates waste from the premature probe in
this pair; it does not identify the trigger in every slow run.
[Resolved-send watermark with fake storage](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798079246-pause-fake-sent-1600000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798079246032&to=1798079309242).

### Multicast live and TCP repair

The hybrid is a separate transport mode:

```toml
[transport]
mode = "udp-multicast-tcp"
group = "239.192.0.101:36500"
interface = "10.83.194.11"
```

Use the same mode on every voter. Live appends still use one
UDP multicast copy; repair bodies go over nonblocking, framed
TCP streams bound to the peer's primary IP and port (a
different socket protocol from UDP). Raft control and durable
ACKs still use UDP unicast. The same total sender pacer charges
the two data paths. The TCP transport applies backpressure on
its bounded queue in this mode; a blocked TCP send can be
bypassed by queued UDP work. A TCP queue handoff is not a
socket receipt, and a failed stream can discard queued frames,
so the Raft repair deadline remains necessary.

For the Venera research runs, keep the same five-voter private
bridge and NVMe WAL. Compare TCP, selective UDP multicast and
multicast-plus-TCP in alternating orders. The fixed-volume
comparison offers 50M and 60M entries at 1.6M/s, with the same
150 ms interruption of voter 3; compare the extra offer time
with the extra time until all voters apply. The load sweep uses
40-second clean runs at 1.4M/s, 1.8M/s and 2M/s, and the
recovery stress run applies the pause at 1.8M/s for a 60-second
offer. Keep incomplete runs in the record. Archive per-voter
frontiers, UDP drops, NVMe counters and sampled userspace
profiles alongside the Grafana job IDs. A long drain is a
failure to sustain the offer even if the complete run
eventually applies every entry.

The first 1.8M/s pause comparison completed all 108M entries on all
five in **168.51 s** for the hybrid, **98.60 s** for selective UDP,
and **145.32 s** for TCP. Leader handoff was 3.58 GB, 3.57 GB,
and 21.82 GB, respectively. Hybrid used 16.7 MB of TCP repair
and brought the paused follower's durable gap below 180k in
about 0.28 s after resume. In both multicast modes the five
finishes were within 0.25 s of one another. The hybrid's
108.51 s drain was not a single-follower recovery tail: only
50.60M entries had committed by the end of the offer and the
leader's mean WAL sync during the drain was 30.2 ms, versus
10.6 ms in the UDP control. NVMe conditions were not matched
well enough to rank repair transports on completion time.

[Hybrid](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798080068-pause-hybrid-1800000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798080068700&to=1798080240214),
[UDP control](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798080243-pause-hybrid-udp-control-1800000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798080243151&to=1798080344753),
and [TCP control](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798080347-pause-hybrid-tcp-control-1800000ps-60s-drain%2Fskiff-node&var-window=5s&from=1798080347626&to=1798080495942).

The follow-up fixed-volume comparison also runs with the
batched fake backend at 1.8M/s and both volumes. Across the
real and fake runs, compare offer-to-admit backlog, worst
follower lag, and all-voter completion together. An
all-voter finish with a large offer-to-admit backlog and no
straggler does not diagnose wire recovery.

#### Durable volume and rate campaign

All 24 runs reached the target on five real voters. The following
are seconds from first offer until the last voter applied. Both
volume runs used a 1.6M/s offer, one 150 ms follower pause, and
the same 2 MiB WAL group ceiling. Scheduled offer times were
31.25 and 37.50 s.

| Transport | Repeat 1, 50M → 60M | Repeat 2, 50M → 60M | Extra drain, repeats 1 / 2 |
| --- | ---: | ---: | ---: |
| TCP | 45.60 → 108.66 | 110.61 → 86.67 | +56.81 / −30.19 |
| Selective UDP multicast | 79.35 → 85.85 | 68.20 → 65.84 | +0.25 / −8.60 |
| Multicast + TCP repair | 55.44 → 98.99 | 69.19 → 105.11 | +37.29 / +29.66 |

The extra drain is the change in completion time minus 6.25 s
of extra offer. The hybrid cliff is real in these samples, but
its five finishes were within 0.25 s of each other in all four
runs. Leader admission at offer end was 40.66M → 21.40M in
the first repeat (within 0.07M of commit in both). Mean leader
WAL sync rose from 12.27 to 21.52 ms and from 16.21 to
23.63 ms in the two respective repeats. TCP itself exhibited
both a major cliff and a reversal. A fixed record-count
threshold or repair-transport ranking would not explain these
results.

| Offered rate and duration | TCP (s) | Selective UDP (s) | Hybrid (s) |
| --- | ---: | ---: | ---: |
| 1.4M/s × 40 s, clean | 90.35 | 85.58 | 79.95 |
| 1.8M/s × 40 s, clean | 90.85 | 84.05 | 144.47 |
| 2M/s × 40 s, clean | 93.50 | 151.47 | 88.90 |
| 1.8M/s × 60 s, paused | 129.86 | 146.22 | 150.47 |

This sweep used the harness's **450 Mb/s** multicast sender
budget. At about 33 encoded bytes per entry, that caps ideal
one-copy live traffic at about 1.70M/s before control and
repair, so the upper steps are overload trials and cannot
establish a steady-state ceiling. TCP used its ordinary
transport without the multicast pacer. No step was sustainable
on this set of durable runs. In the 60 s pause trial the leader
admitted/committed 56.16/56.13M for TCP, 40.98/40.92M for
UDP and 41.18/41.12M for hybrid. The slowest voters had applied
56.13M, 40.88M and 41.08M, respectively. Leader handoff was
20.78 GB, 3.57 GB and 3.58 GB; the paused voter recorded
5,073 UDP receive-buffer drops in UDP and 5,158 in hybrid.

Across all 24 runs, admission and the slowest voter’s apply
at offer end were at most 276k entries apart, and the largest
spread between first and last finish was 0.45 s. The clean
1.8M/s hybrid trial had **zero UDP buffer drops** and admitted
only 13.38M of 72M by 40 s; mean leader WAL sync was
27.99 ms. Across trials, mean leader WAL sync and all-voter
goodput were strongly associated (Pearson −0.95). This
localizes the long drains to the admission/durability path in
this campaign; it does not identify the underlying NVMe or
filesystem behavior. Whole-device counters corroborate the
stall: the zero-drop 72M hybrid trial wrote 162 MB/s at
9.17 ms average block-write latency, while the 72M UDP trial
wrote 277 MB/s at 3.85 ms. Their kernel flush requests averaged
4.35 and 2.22 ms, respectively, and neither recorded material
device reads. These are whole-device counters for separate
runs, so the difference cannot be attributed to the transport
or to a specific flash behavior. The TCP userspace `perf`
samples again found append-effect sorting (27% of cycles at the 2M/s step
when combining quicksort and small-sort moves). That is an
optimization target for CPU-limited runs, not an explanation
for the synchronized durable slowdown.

Venera artifacts: `/var/tmp/skiff-venera-QKMdDu/campaign-1798080501.jsonl`
indexes all the run directories, per-voter metrics, and selected
`perf` reports. Grafana: [volume cliff, TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798080886-paper-volume-60m-tcp-r1-1600000ps-38s-drain%2Fskiff-node&from=1798080886000&to=1798080999000),
[clean hybrid, zero drops](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798081982-paper-rate-72m-hybrid-r1-1800000ps-40s-drain%2Fskiff-node&from=1798081982000&to=1798082131000),
and [recent runs](http://127.0.0.1:3000/d/skiff-recent-runs).

Both **non-durable** batched fake-storage repeats at 1.8M/s
completed on all five voters. Median 50M → 60M completion was
32.30 → 38.68 s for TCP, 33.28 → 39.73 s for selective UDP,
and 33.48 → 39.91 s for the hybrid. The additional 10M entries
added only 0.74–0.95 s beyond the 5.56 s extra offer time
in every paired comparison. At 60M the leader handed off
8.18 GB for TCP and about 2.00 GB for either multicast mode.
Both multicast modes finished despite roughly 5,100 UDP
receive-buffer drops at the paused voter per trial. All modes
still drained past the offer (about
4.5–6.6 s), so the control does not establish sustainable
1.8M/s goodput. The multicast modes still had the 450 Mb/s
pacer, and target rate differs from the durable volume sweep.
The result shows that the much larger durable cliffs are not
required by the wire protocol at these volumes. It does not
give a numerical estimate of the effect of substituting the
backend at the same load.

Venera artifacts: `/var/tmp/skiff-venera-QKMdDu/campaign-1798082924.jsonl`.
Grafana: [50M UDP repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798083314-paper-fake-density-50m-udp-r2-1800000ps-28s-drain%2Fskiff-node&from=1798083314000&to=1798083350000)
and [60M UDP repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798083194-paper-fake-density-60m-udp-r2-1800000ps-34s-drain%2Fskiff-node&from=1798083194000&to=1798083236000).

#### Bigger windows and a longer interruption

The follow-up used an explicit **650 Mb/s** budget in both
multicast modes. At 60M entries, 1.6M/s and a 150 ms pause,
it tested the baseline (32,768-entry replication window and
65,536-entry WAL queue), then 4× the replication and WAL
queue/admission limits, then the same 4× limits with an
8 MiB group ceiling and 12 ms collection delay instead of
2 MiB and 4 ms. Every trial finished on all five voters.

| Profile | Selective UDP finish (s), repeats 1 / 2 | Hybrid finish (s), repeats 1 / 2 | UDP leader GB, min–max | Hybrid leader GB, min–max |
| --- | ---: | ---: | ---: | ---: |
| Baseline | 46.44 / 84.86 | 72.75 / 49.75 | 2.00–2.02 | 1.98–2.00 |
| Larger credit | 131.08 / 127.31 | 88.70 / 137.02 | 5.63–7.32 | 3.60–4.12 |
| Larger credit and groups | 117.21 / 112.41 | 119.86 / 143.66 | 5.23–5.49 | 5.58–6.06 |

All profiles handed off about **1.98 GB of live data**. Hybrid
TCP repair alone grew from 0.8–15.9 MB on baseline to
1.62–2.14 GB with larger credit, then 3.60–4.08 GB with
larger credit and groups. The excess UDP handoff includes
directed repair and control, which were not split by the binary
used for these trials. Actual mean leader WAL groups were
1.11–1.19 MiB on baseline and just 0.82–1.51 MiB under the
8 MiB ceiling. The changes increased repair amplification
without reliably increasing batches. This A/B does not
distinguish sender replication window from WAL queue or
admission credit, which rose together. Keep the smaller
profile as the control and vary those limits independently.

For the longer interruption, one voter stopped for 3 s after
10 s of a 30 s, 48M-entry offer (1.6M/s). With the
**non-durable** batched fake backend, both UDP and hybrid
reduced a 4.71–4.77M-entry simulated persistence gap
to below 300k in about 3.5 s after resume, then
finished all four runs in 30.20 s at 1.75 GB of leader
handoff. The hybrid used 158–163 MB of that for TCP repair.
The paused receiver saw about 119k–120k UDP buffer drops
in each run.

On real WAL the hybrid completed in 68.18 and 72.84 s;
selective UDP completed in 93.69 and 68.15 s. Only
7.12–10.85M of 48M were admitted by offer end for the hybrid
and 19.72–24.28M for UDP. The pause also occurred under very
different leader rates: the sampled peak paused-voter gap
was about 0.67–0.70M in three runs and 4.85M in the second
UDP run. These durable pairs do not isolate repair rate:
each cluster finished within 0.21 s across voters and
wall-clock completion mainly reflected WAL/admission rate.
The controlled large-gap test found no meaningful recovery
advantage for TCP at this rate and budget.

Run indexes under `/var/tmp/skiff-venera-QKMdDu/`:
`campaign-1798083385.jsonl` (credit and groups),
`campaign-1798084665.jsonl` (non-durable long pause), and
`campaign-1798084793.jsonl` (durable long pause).
Grafana: [large-credit hybrid](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798083985-paper-wal-groups-60m-hybrid-r2-1600000ps-38s-drain%2Fskiff-node&from=1798083985000&to=1798084134000)
and [controlled long pause](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798084697-paper-bulk-48m-hybrid-r1-1600000ps-30s-drain%2Fskiff-node&from=1798084697000&to=1798084729000).

#### Separating credit from the durable service rate

In a **non-durable** matched control (1.6M/s × 30 s,
150 ms pause), both multicast modes finished in 30.20 s
with baseline credit, 4× WAL queue/admission credit alone,
or 4× WAL queue/admission and replication credit together.
Leader handoff stayed within 1.60–1.64 GB in all six runs.
Wider credit alone did not reproduce the multi-GB repair
amplification observed with real WAL. This control did
not inject storage stalls and cannot identify which limit
triggers amplification during a stall.

The next clean durable trials deliberately backed off the
rate, retained baseline credit, and offered for 60 s. Every
trial completed, but none sustained the offered load on this
device state. Values at offer end are millions of entries.

| Offer/s | Transport | Admitted | Committed | Slowest applied | All applied (s) | Leader GB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 500k | TCP | 21.44 | 21.38 | 21.36 | 66.39 | 7.65 |
| 500k | Selective UDP | 21.89 | 21.85 | 21.85 | 75.70 | 0.99 |
| 500k | Hybrid | 25.14 | 25.08 | 25.01 | 73.51 | 0.99 |
| 800k | TCP | 36.45 | 36.43 | 36.11 | 67.55 | 9.95 |
| 800k | Selective UDP | 36.23 | 36.17 | 36.17 | 93.70 | 1.59 |
| 800k | Hybrid | 40.14 | 40.07 | 40.07 | 75.00 | 1.59 |

For example, the 500k/s UDP leader applied roughly 488k/s
and 500k/s in the first two 10 s windows at 4.7 ms mean
WAL sync. At 30–40 s and 40–50 s it fell to 186k/s and
152k/s while mean sync grew to 107 and 123 ms. Whole-device
write throughput for those windows fell to 61 and 49 MB/s
from 165–172 MB/s initially, and mean block-write latency
rose from about 1 ms to 35–44 ms. Both UDP
runs saw zero receive-buffer drops. All six trials had at
least one 10 s window with leader sync averaging 100 ms or
more. Faster earlier runs on this host remain valid evidence
of what it can do in a better service state. Neither those
peaks nor this degraded set establish a hardware-independent
sustainable rate.

Run indexes under `/var/tmp/skiff-venera-QKMdDu/`:
`campaign-1798085176.jsonl` (non-durable credit control) and
`campaign-1798085370.jsonl` (durable low-rate trials).
Grafana: [500k/s, zero drops](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798085440-paper-durable-floor-30m-udp-r1-500000ps-60s-drain%2Fskiff-node&from=1798085440000&to=1798085518000).

#### A working lower rate and a storage-only reproduction

At **250k/s for 60 s**, all three modes applied the full 15M
on all five real voters by 60.24 s. TCP and selective UDP
temporarily accumulated 1.27M and 0.95M unapplied offered
entries, respectively, then cleared that backlog during the
offer. The hybrid's sampled backlog peaked at 25k in this
particular run. Leader handoff was 3.09 GB for TCP and
0.50 GB for each multicast mode. Neither multicast run
recorded UDP socket drops. This is a demonstrated working
point, not a repeated capacity estimate or a durable
head-to-head ranking.

The storage-only control used five paced processes on the
same ext4/NVMe volume, with no Skiff or network traffic.
Each process appended 256 KiB to its own growing file at
32 MB/s and overwrote one of two 4 KiB header slots before
each `fdatasync`. The five streams offered 9.60 GB of body
writes in 60 s, about the nominal WAL payload at 500k
entries/s across five voters. This omits Raft, WAL record
encoding, segment rotation, and history reads.

| Storage-only repeat | Last completed flush (s) | Body MB/s, 40–50 s / 50–60 s | p99 `fdatasync` (ms) | Max `fdatasync` (ms) |
| --- | ---: | ---: | ---: | ---: |
| 1 | 60.01 | 159.9 / 160.0 | 7.7 | 13.4 |
| 2 | 69.08 | 53.9 / 74.8 | 48.4 | 99.1 |

The second disk-only run serviced just 7.69 of 9.60 GB by
the end of the offer. It reproduced the late throughput
collapse without a transport, although it did not match
the worst Skiff trial's magnitude. The shared filesystem and
device path can therefore produce a nonlinear drain on its
own. The data does not distinguish writeback, filesystem
journaling, device cache behavior, or background device work.
For a transport comparison, report the real-WAL result
alongside an isolated recovery control and characterize the
storage service regime before claiming a transport limit.

Venera artifacts under `/var/tmp/skiff-venera-QKMdDu/`:
`campaign-1798085908.jsonl`, `device-control-1798086159.json`,
`device-control-1798086230.json`, and `skiff-wal-device-control.py`.
Grafana: [250k/s selective UDP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798085908-paper-low-durable-15m-udp-r1-250000ps-60s-drain%2Fskiff-node&from=1798085908000&to=1798085971000).

#### LZ4 append compression

Set `append_compression = "lz4"` under `[performance]` to
compress replication packets. The WAL stays uncompressed.
These clean runs offered the same synthetic 32-byte commands
(four rotated copies of an increasing counter); the byte
savings are specific to that payload.

With five real voters, every run applied all 48M entries
offered at 1.6M/s over 30 s. The two multicast modes used
the same 650 Mb/s sender budget with compression off and on.

| Transport | Repeat | Leader handoff GB, off → LZ4 | All applied seconds, off → LZ4 | Committed at 30 s (M), off → LZ4 |
| --- | ---: | ---: | ---: | ---: |
| Selective UDP | 1 | 1.589 → 0.827 | 30.26 → 30.24 | 47.65 → 47.64 |
| Selective UDP | 2 | 1.589 → 0.842 | 30.23 → 41.23 | 47.61 → 45.86 |
| TCP | 1 | 6.628 → 3.420 | 31.21 → 30.23 | 46.17 → 47.63 |
| TCP | 2 | 9.027 → 5.090 | 54.85 → 73.85 | 26.53 → 25.17 |
| Hybrid | 1 | 1.589 → 0.827 | 30.25 → 58.29 | 47.63 → 21.67 |

Wire handoff fell **44–48%** across the durable pairs.
Completion did not consistently improve. When multicast
slowed with LZ4, all voters still finished within 0.22 s
of one another. Leader mean WAL sync was 9.23 versus
5.50 ms in the second selective UDP pair, and 16.88
versus 5.57 ms in the hybrid pair (LZ4 versus off).
Those runs do not isolate the cost of compression from
the storage slowdown.

In the **non-durable** batched-storage control, selective
UDP offered 36M entries at 1.8M/s over 20 s under the
same **450 Mb/s** budget. Both repeats applied all entries
in **20.25 s with LZ4**, versus **23.80–23.95 s off**.
Leader handoff fell from **1.19 GB to 0.62 GB**, and the
slowest voter had applied about 35.62M at offer end
versus 29.99–30.23M off. LZ4 had zero UDP receive-buffer
drops; the controls had zero and eight. The LZ4 encoder
accounted for 22–23% of sampled userspace cycles across
the leader and sampled follower in those runs. This
shows LZ4 can improve completion under a binding sender
budget, even with that CPU cost.

Run indexes under `/var/tmp/skiff-venera-QKMdDu/`:
`campaign-1798103098.jsonl` (non-durable control and `perf`)
and `campaign-1798103195.jsonl` (durable comparison).
Grafana: [450 Mb/s, off](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798103098-paper-lz4-fake-off-36m-udp-r1-1800000ps-20s-drain%2Fskiff-node&from=1798103098000&to=1798103124000),
[450 Mb/s, LZ4](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798103124-paper-lz4-fake-lz4-36m-udp-r1-1800000ps-20s-drain%2Fskiff-node&from=1798103124000&to=1798103147000),
and [durable UDP with LZ4](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798103229-paper-lz4-disk-lz4-48m-udp-r1-1600000ps-30s-drain%2Fskiff-node&from=1798103229000&to=1798103263000).

#### Three-voter LZ4 replication

Three real voters on the same private bridge ran TCP and
selective UDP multicast with LZ4 append compression and
uncompressed NVMe WALs. The multicast budget was 650 Mb/s.
Every run fully applied on all three voters. User MB/s
counts each 32-byte command once and includes the drain.

| Offered entries/s | Transport | All applied (s) | Admitted / committed / slowest applied at offer end (M) | User MB/s | Leader GB |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1.6M × 30 s | TCP | 30.19 | 47.65 / 47.63 / 47.63 | 50.87 | 1.69 |
| 1.6M × 30 s | Selective UDP | 30.21 | 47.67 / 47.65 / 47.65 | 50.84 | 0.83 |
| 2.0M × 60 s | TCP | 80.94 | 85.79 / 85.73 / 85.69 | 47.44 | 5.43 |
| 2.0M × 60 s | Selective UDP | 60.20 | 119.60 / 119.58 / 119.58 | 63.78 | 2.07 |
| 2.4M × 60 s | TCP | 117.62 | 98.32 / 98.29 / 98.29 | 39.18 | 6.75 |
| 2.4M × 60 s | Selective UDP | 80.36 | 125.11 / 125.04 / 125.04 | 57.34 | 2.48 |

The 2.0M/s UDP run was the fastest demonstrated 60 s
all-voter point in this campaign: **63.78 MB/s of user
data**, 120M entries, zero UDP receive-buffer drops, and
1.998–2.000M/s for the slowest voter in each 10 s window
after startup. It was a single run. At the 2.4M/s offer,
the same mode serviced about 2.01–2.11M/s during the
offer, but the queue of unadmitted work grew and took
20.36 s to drain. The leader's mean WAL sync went from
4.78 to 6.93 ms, and the two followers totaled 323 UDP
receive-buffer drops. All three finished within 0.16 s
of each other. TCP had slower WAL sync in these higher
steps as well, so completion ratios are observations on
this host, not isolated transport speedups.

Run index: `/var/tmp/skiff-venera-QKMdDu/campaign-1798103923.jsonl`.
Grafana: [2.0M/s UDP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798104074-paper-three-voter-120m-udp-r2-2000000ps-60s-drain%2Fskiff-node&from=1798104074000&to=1798104138000),
[2.0M/s TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798103989-paper-three-voter-120m-tcp-r2-2000000ps-60s-drain%2Fskiff-node&from=1798103989000&to=1798104074000).

#### 128-byte commands and WAL block compression

For three voters, an uncompressed WAL stores 64 bytes per
32-byte command and 160 bytes per 128-byte command. At 2M/s
with 32-byte commands, the offer is 64 MB/s of user data
and 384 MB/s of aggregate WAL records. With 128-byte
commands, compare 500k/s for the same 64 MB/s of user data
and 800k/s for the same 384 MB/s of WAL records. User
goodput counts each command once and includes the drain.

All nine three-voter trials finished. The WAL was
uncompressed and the transport used LZ4. The UDP pacer
was 650 Mb/s. Actual user goodput varied with the storage
service state even at the same nominal WAL load.

| Command bytes | Offered entries/s | Transport | WAL preparation | All applied (s) | User MB/s | Leader GB |
| ---: | ---: | --- | --- | ---: | ---: | ---: |
| 32 | 2.0M | Selective UDP | Inline | 60.22 | 63.77 | 2.07 |
| 128 | 500k | Selective UDP | Inline | 87.47 | 43.90 | 1.74 |
| 128 | 500k | TCP | Inline | 60.20 | 63.79 | 3.49 |
| 128 | 800k | Selective UDP | Inline | 87.62 / 100.21 | 70.12 / 61.31 | 2.75 / 2.75 |
| 128 | 800k | Selective UDP | Ahead | 69.86 / 139.37 | 87.95 / 44.08 | 2.76 / 2.75 |
| 128 | 800k | TCP | Inline | 126.62 | 48.52 | 7.98 |
| 128 | 1.0M | Selective UDP | Inline | 128.97 | 59.55 | 3.46 |

The best 128-byte run applied **6.144 GB in 69.86 s**
(87.95 MB/s), with 40.66M of 48M entries applied by all
voters at offer end. That is higher completion goodput
than the 32-byte run, but did not sustain the 102.4 MB/s
offer. Preparing the next group ahead of sync improved
one repeat and regressed the other. Mean WAL sync during
the offer ranged from 7.19 to 32.70 ms with preparation
ahead (7.47–10.03 ms inline), and no UDP buffers dropped
datagrams in any of the four paired runs. These samples
do not establish a consistent win for preparation ahead.

The wire LZ4 encoder represented 56% and 49% of sampled
userspace cycles at the 800k/s and 1M/s inline UDP steps
respectively (leader and one follower sampled). That
identifies a CPU cost worth isolating separately from
WAL sync. The 128-byte results are for the counter-derived
payload and do not guarantee comparable packet packing or
goodput on arbitrary larger commands.

Run index: `/var/tmp/skiff-venera-QKMdDu/campaign-1798104709.jsonl`.
Grafana: [fastest 128-byte run](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798105021-paper-wide-prepare-48m-udp-r1-800000ps-60s-drain%2Fskiff-node&from=1798105021000&to=1798105095000),
[slow repeat with the same configuration](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798105095-paper-wide-prepare-48m-udp-r2-800000ps-60s-drain%2Fskiff-node&from=1798105095000&to=1798105239000).

The storage-only `wal_block_probe` takes a bounded corpus
from the current WAL encoder (including record headers,
checksums, and padding). Three independent writers cycle
through it, group up to about 1 MiB of original records per
`fdatasync`, and compare plain writes with LZ4 over 256-record
blocks. The probe reports bytes submitted to writes
including checkpoint rewrites, process CPU, `fdatasync`
latency, and warm sequential replay that verifies the bytes.
It uses growing test files; it does not implement the
production segmented format or exercise Raft recovery.

On Venera, from a directory on the NVMe under test:

```sh
cargo run --release -p skiff-storage --example wal_block_probe -- . off 128 128 60
cargo run --release -p skiff-storage --example wal_block_probe -- . lz4 128 128 60
```

The last three arguments are command bytes, offered original
MB/s **per writer**, and offer duration in seconds. The
sample commands are counter-derived and compressible; repeat
with representative payloads before choosing a default.

At 128 MB/s per writer, each run offered 23.04 GB of
original WAL records over 60 s. The probe used growing
files; the live WAL uses 1 GiB preallocated segments
and starts preparing the next one at 75% capacity.

| Command | Mode | Bytes written (GB) | Last sync (s) | Write CPU (s) | p99 sync (ms) | Warm replay (s) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 32 B | Off | 23.04 | 108.19 | 13.96 | 83.73 | 1.92 |
| 32 B | LZ4 | 10.88 | 60.01 | 25.53 | 8.89 | 6.76 |
| 128 B | Off | 23.04 | 78.61 / 67.16 | 13.63 / 13.73 | 83.87 / 71.79 | 1.80 / 1.79 |
| 128 B | LZ4 | 9.39 | 60.01 / 60.01 | 24.20 / 23.94 | 7.93 / 8.29 | 6.62 / 6.57 |

For 128-byte commands, LZ4 reduced submitted write bytes
by 59%; whole-device counters likewise fell from 23.55 GB
to 9.99 GB. Both compressed runs kept up with the offer,
while the plain writers drained for 7–19 s. Compression
cost roughly 10 additional CPU-seconds across the writers
and made verified warm replay about 3.7× slower. Replay in
this probe checks the recovered bytes against a known corpus;
it does not measure full node restart or cold history reads.
The results support testing a bounded, indexed block format
in the live WAL with crash recovery and suffix replacement
coverage. They do not establish a new durable throughput
ceiling or recovery-time budget for Raft.

Raw probe log: `/var/tmp/skiff-venera-QKMdDu/wal-block-1798105607.log`.

#### Live WAL LZ4

`wal_compression = "lz4"` under `[performance]` enables the
version 3 block-capable WAL for new writes. It is independent
of `append_compression`, which controls replication frames.
The default is `"off"`. The current binary reads both WAL
versions; enabling compression on an existing version 2 WAL
starts a new segment. Turning it off stops writing compressed
blocks but does not convert existing segments. Older binaries
cannot open a directory that contains a version 3 segment.

The writer groups existing encoded records into blocks up to
256 records and 256 KiB, without crossing a sparse history index
boundary. If the LZ4 envelope would not save bytes, it writes
the original records. Checkpoint batch checksums and durable ACKs
still cover the same logical entries; there is no new sync on
the normal append path. Recovery and indexed history validate
the block before decompressing. A suffix cut inside a block
stages a copy of the segment's retained prefix and publishes it
under the crash-recoverable truncation intent. This rare path
can copy up to a segment; the normal append path does not copy it.

The live A/B holds three voters, workload, wire LZ4, sender
budget, and window settings fixed. It records applied progress,
bytes in the durable segment prefixes (excluding preallocation),
whole-device writes, CPU, and warm WAL open time. These bytes are
distinct from the queue's conservative uncompressed WAL budget.

All ten measured trials on Venera applied the full target
on all three voters and reopened the leader's WAL. The
table pairs runs by repeat; order was reversed in the
second repeat. All offers lasted 60 s.

| Command / offer | Run | All applied (s), off → LZ4 | User MB/s, off → LZ4 | Whole-device writes (GB), off → LZ4 |
| --- | --- | ---: | ---: | ---: |
| 128 B / 800k/s | 1 | 85.45 → 75.81 | 71.90 → 81.05 | 23.44 → 10.10 |
| 128 B / 800k/s | 2 | 124.72 → 65.95 | 49.26 → 93.16 | 23.48 → 10.11 |
| 256 B / 450k/s | 1 | 91.71 → 89.96 | 75.37 → 76.83 | 23.77 → 9.84 |
| 256 B / 450k/s | 2 | 116.12 → 91.78 | 59.53 → 75.31 | 23.77 → 9.85 |
| 256 B / 450k/s | 3 s voter pause | 113.62 → 65.86 | 60.84 → 104.96 | 23.77 → 9.86 |

The compressed WALs held **9.64 GB** instead of **23.04 GB**
for 128-byte commands and **9.39 GB** instead of **23.33 GB**
for 256-byte commands across all three voters. Each voter
used three committed segments instead of eight. Whole-device
writes dropped **57–59%**. Across the four clean pairs,
aggregate process CPU through target application rose **19–26%**;
warm leader WAL open rose from **3.39–3.49 to 3.89–3.92 s**
for 128-byte entries and from **2.80–2.86 to 3.66–3.67 s**
for 256-byte entries. The restart metric includes rebuilding
the WAL's sparse index and stabilizing its last checkpoint;
it is not time to rejoin the cluster.

Completion improved in all five pairs, but no trial fully
sustained its stated offer for the whole minute. In the pause
pair, the compressed run had admitted more work during the
pause: its sampled peak gap was 1.14M entries versus 217k
without compression. The gaps took about 4.0 and 1.5 s
respectively to settle below 100k. The total completion win
in that pair does not demonstrate quicker catch-up for an
equal gap. Results are for the compressible synthetic
payload on one shared NVMe; keep the setting opt-in while
validating representative payloads and cold history reads.

Run index: `/var/tmp/skiff-venera-QKMdDu/campaign-1798108568.jsonl`.
Grafana: [128-byte off](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798109272-paper-live-wal-128-off-48m-udp-r2-800000ps-60s-drain%2Fskiff-node&from=1798109272000&to=1798109410000),
[128-byte LZ4](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798109194-paper-live-wal-128-lz4-48m-udp-r2-800000ps-60s-drain%2Fskiff-node&from=1798109194000&to=1798109272000),
and [256-byte LZ4 pause](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798109535-paper-live-wal-256-lz4-pause-27m-udp-r1-450000ps-60s-drain%2Fskiff-node&from=1798109535000&to=1798109610000).

##### One-minute capacity bracket

Three voters repeated clean, 60 s offers of 256-byte
commands with LZ4 on the wire and in the WAL. All five
trials completed; only two held the offered rate through
the minute.

| Offer | All applied (s) | User MB/s including drain | Entries still outside admission at 60 s |
| ---: | ---: | ---: | ---: |
| 350k/s (89.6 MB/s) | 79.35 / 109.72 | 67.75 / 49.00 | 2.25M / 14.03M |
| 400k/s (102.4 MB/s) | 64.77 / 60.20 | 94.86 / 102.06 | 2.16M / 82k |
| 425k/s (108.8 MB/s) | 60.20 | 108.43 | 85k |

425k/s is the best demonstrated one-minute point, with
zero UDP buffer drops, about 365 Mb/s leader handoff against
the 1,200 Mb/s pacer, and 3.9 ms mean WAL sync throughout.
The slowest voter sustained 424.7–425.2k/s in each 10 s
window after startup. The lower-rate repeats show why
this is not a dependable ceiling: one 350k/s trial had a
late 25 ms sync window with zero UDP drops; the other
reached 108 ms mean sync in a 10 s window. All final voter
finishes were within 0.21 s. The reliability limit for
this SSD state remains below the best observed rate.

Run index: `/var/tmp/skiff-venera-QKMdDu/campaign-1798109981.jsonl`.
Grafana: [425k/s, steady](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798110144-paper-live-wal-256-lz4-capacity-25m-udp-r3-425000ps-60s-drain%2Fskiff-node&from=1798110144000&to=1798110215000)
and [350k/s, slow repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798110285-paper-live-wal-256-lz4-capacity-21m-udp-r5-350000ps-60s-drain%2Fskiff-node&from=1798110285000&to=1798110400000).

##### Reusing encoded bytes

The current live path decompresses replication packets
before Raft accepts their entries, then encodes the entries
again for the WAL. Both operations can consume CPU even when
the consumer only needs the committed index. The ordinary
append path does not read the WAL back.

The storage-only probe has two further modes:

```sh
cargo run --release -p skiff-storage --example wal_block_probe -- . reencode 256 180 60
cargo run --release -p skiff-storage --example wal_block_probe -- . opaque 256 180 60
```

Both charge one producer for encoding every group and write
the same bytes with three `fdatasync` writers. In `reencode`,
each writer decodes and re-encodes before writing, then hands
the decoded bytes to a consumer. In `opaque`, each writer
persists the shared encoded buffer directly; a different
thread decodes and verifies it after sync. Queues are bounded
to two groups each. Compare verified user bytes, sync and
consumer finish times, and total CPU. The slowest consumer's
verified progress is the useful throughput measure; the
sync-only counter does not include content validation.

This is a data-path control without Raft, network traffic,
and user state-machine work. It tests whether moving
decompression off the writer and avoiding duplicate encoding
is worth integrating. For a live design, keep Raft envelope
fields separate from the immutable block header (index
range, entry terms, command lengths, codec and checksum).
Require block validation and the synced WAL checkpoint
before durable acknowledgment, and state-machine completion
before advancing apply. Compare the real implementation with
identical input, including both representative compressible
bytes and a low-compressibility control.

Venera's three-writer control used 256-byte commands and
60 s offers. The baseline and opaque modes wrote identical
byte counts within each pair. CPU includes the producer,
writers, and consumers.

| Nominal WAL MB/s per writer | User offer MB/s | Verified finish (s), re-encode → opaque | Total CPU-s, re-encode → opaque | p99 sync (ms), re-encode → opaque |
| ---: | ---: | ---: | ---: | ---: |
| 128 | 113.8 | 94.77 → 60.00 | 35.26 → 18.68 | 44.79 → 7.61 |
| 180 | 160.0 | 63.20 → 116.75 | 46.53 → 27.17 | 6.03 → 41.42 |
| 230 | 204.4 | 80.81 → 132.27 | 62.22 → 34.21 | 6.00 → 40.85 |
| 180, repeat | 160.0 | 63.35 → 73.17 | 47.30 → 25.93 | 6.03 → 46.25 |

Opaque handoff used **42–47% less CPU**. The slowest
consumer's verified progress at offer end equaled the
slowest writer's synced progress in each trial; final
verification finished within 1 ms of the last sync.
However, three opaque trials took longer in wall time,
coinciding with much higher sync latency. This establishes
CPU headroom and shows that the separate consumer can keep
up for this synthetic workload. It does not demonstrate
higher durable throughput in Raft or explain whether drive
state alone, or the changed timing of writes, accounts for
the sync-latency difference.

Raw probe log: `/var/tmp/skiff-venera-QKMdDu/opaque-probe-1798110991.log`.

##### 1 KiB commands and payload sensitivity

Five on-box runs used three real voters on Venera's private bridge,
selective UDP repair, a 2 Gb/s sender pacer, and LZ4 enabled independently
on wire and WAL. Each 60 s offer cycled a 16 MiB corpus. The structured
corpus used repeated rotated counters; the random corpus used seeded
pseudorandom bytes. Both are synthetic endpoints for compressibility.
User MB/s counts each command once at the slowest voter's apply frontier.

| Corpus | Offer (MB/s) | Admitted / committed / slowest applied at 60 s (M) | Slowest applied over offer (MB/s) | Finish (s) | Goodput including drain (MB/s) | Leader handoff (GB) | Whole-device writes (GB) | UDP receive-buffer drops |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Structured | 102.4 | 4.109 / 4.107 / 4.102 | 70.0 | 93.11 | 66.0 | 1.58 | 4.03 | 533 |
| Random | 102.4 | 2.037 / 2.034 / 2.027 | 34.6 | 171.88 | 35.7 | 18.29 | 19.78 | 39,588 |
| Random | 153.6 | 1.615 / 1.612 / 1.581 | 27.0 | Incomplete | — | 14.78 | 17.53 | 41,173 |
| Structured | 153.6 | 4.250 / 4.248 / 4.190 | 71.5 | 144.98 | 63.6 | 3.26 | 6.03 | 1,210 |
| Structured | 204.8 | 4.306 / 4.303 / 4.191 | 71.5 | 168.48 | 72.9 | 4.63 | 8.04 | 2,212 |

The structured offers all applied 4.10–4.19M commands by 60 s.
Higher offers mostly accumulated backlog before admission: the gap
between leader admission and slowest apply accounted for at most 115k
commands at 60 s. None of these runs matched the earlier 108.4 MB/s
one-minute result with 256-byte commands.

At the matched 102.4 MB/s offer, random commands used 6.25 GB of WAL per
voter versus 1.19 GB for structured commands, and 97.4 versus 43.1 total
voter CPU-s through apply. Leader handoff grew 11.6×, more than the 5.3×
increase in WAL size, while receive drops rose. The handoff includes
retransmissions and control frames. Mean sync latency across individual
voters was 4.1–4.3 ms in the random run and 7.2–8.7 ms in the structured
run, so worse mean sync latency alone cannot explain the random result.
The random run at 153.6 MB/s stopped with only 5.34M of 9M commands
applied at the slowest voter; its byte and drop counters cover a partial
run. These results motivate measuring random payloads, repair bytes, and
per-voter storage service separately on the rented private network.

Raw campaign: `venera:/var/tmp/skiff-venera-QKMdDu/campaign-1798111687.jsonl`.
Grafana: [matched structured](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798111687-paper-payload-1024-structured-6m-udp-r1-100000ps-60s-drain%2Fskiff-node&from=1798111687000&to=1798111781500),
[matched random](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798111787-paper-payload-1024-random-6m-udp-r1-100000ps-60s-drain%2Fskiff-node&from=1798111787000&to=1798111959900).

##### Chicago single-host capacity check

One Vultr Chicago bare-metal EPYC 4245P hosted three real
voters on an isolated virtual bridge. All WALs were on one
Samsung `MZQL2960HCJR-00A07` NVMe and ext4. These are on-box
results; the physical 25 Gb/s NIC did not carry replication
traffic. The 60 s offers used synthetic 256-byte commands,
selective-recovery multicast, wire and WAL LZ4, and a
1.2 Gb/s sender pacer, matching Venera's capacity bracket.

| Offer (k commands/s) | Slowest applied at 60 s | Finish (s) | Durable goodput incl. drain (MB/s) | UDP receive-buffer drops | Mean sync across voters (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 425 | 99.75% | 60.16 | 108.51 | 0 | 0.34–0.41 |
| 500 | 99.55% | 60.25 | 127.46 | 38 | 0.37–0.40 |
| 600 | 99.47% | 60.28 | 152.88 | 110 | 0.40–0.45 |
| 750 | 84.00% | 73.75 | 156.19 | 651 | 0.44–0.46 |
| 670 | 94.50% | 63.69 | 161.58 | 52 | 0.44–0.47 |
| 600, repeat | 99.63% | 60.22 | 153.04 | 46 | 0.39–0.46 |
| 640, after power cycle | 97.21% | 62.21 | 158.02 | 143 | 0.23 |

Both 600k/s runs kept up in the final 20 s and applied all
36M commands within 0.3 s of the offer's end. At the two
higher offers, the slowest voter applied about 38M commands
in 60 s in each case. Most of the backlog was before
admission: at 750k/s the leader had admitted 37.87M and
committed 37.86M, and the slowest voter had applied 37.80M.
That run averaged 558 Mb/s of leader handoff including drain,
below the configured pacer rate, while mean sync remained
under 0.5 ms. Neither average rules out transient stalls;
the data locate the backlog but do not identify the limiting
stage. In the two 600k/s runs, total voter CPU was 79 CPU-s
and whole-device writes were 17.4 GB.

The configured 2,752,512-byte uncommitted budget allows
10,347 of these 266-byte replication charges (256-byte
command plus 10 bytes). In the final 30 s, the leader had
at least 10,000 uncommitted entries in 63 of 120 samples
at 670k/s and 61 of 120 at 750k/s. The two 600k/s runs
hit that threshold in 11 and 4 samples. Median leader
outbound queue size rose from 17–20 KB to 312–314 KB.
The admission gate limits new proposals when quorum commit
lags; hitting it does not identify the stage delaying
commit. A credit-only comparison can separate a window
too small for this pipeline from a processing limit that
would simply accumulate more queued work.

At 640k commands/s on the same Chicago host, framed TCP
and selective-recovery UDP multicast both applied all 38.4M
commands. TCP finished in 65.22 s (150.73 MB/s); UDP
finished in 60.98 s (161.21 MB/s). The slowest voter had
applied 35.99M for TCP and 38.02M for UDP at 60 s. Leader
transport handoff was 9.04 GB for TCP and 4.27 GB for
multicast. These are application handoff bytes, before
kernel headers and TCP retransmission. UDP had a
1.2 Gb/s pacer; framed TCP used its normal queue and
socket backpressure.

A 10 s `perf` sample included user and kernel cycles
in the leader, one follower, and their storage threads.
The leader's wire LZ4 encoder accounted for 23.7% of
sampled cycles in TCP and 22.3% in multicast. WAL LZ4
encoding on the two sampled workers accounted for
13.6% and 23.1%, respectively. The per-group WAL
time averaged about 1.15 ms and sync about 0.24 ms in
both modes. The main leader thread accumulated about
5.1 CPU-s in TCP and 4.0 CPU-s in UDP over nearby 10 s
thread-counter windows. This identifies encoding as a
large CPU cost on the commit path; the sampled threads
were not pinned at one full CPU, so these samples alone
do not prove encoder saturation.

Profiles and raw telemetry are in the remote run
directories. Grafana: [TCP](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798115192-local-profile-tcp-640000ps-60s-drain%2Fskiff-node&from=1798115192000&to=1798115260000)
and [UDP multicast](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798115279-local-profile-udp-multicast-640000ps-60s-drain%2Fskiff-node&from=1798115279000&to=1798115342000).

At 670k/s (171.52 MB/s offered), doubling the leader's
uncommitted-byte budget let its measured maximum outstanding
entries rise from 10,347 to 20,695. It did not improve
goodput in this sequence:

| Uncommitted budget | Replication window | Slowest applied at 60 s | Finish (s) | Goodput incl. drain (MB/s) |
| --- | --- | ---: | ---: | ---: |
| Baseline | Baseline | 99.84% | 60.21 | 170.93 |
| Doubled | Baseline | 97.57% | 61.56 | 167.17 |
| Doubled | Doubled | 96.41% | 62.38 | 164.98 |

The standard settings kept up in one run, versus 161.58 MB/s
in the earlier run at the same offer. The three credit
variants ran once each in the listed order. They do not
establish that doubling credit reduces throughput, but show
that raising the admission cap does not reliably remove the
slowdown. Mean WAL sync remained 0.24–0.25 ms. Wire and WAL
encoding accounted for about 40–44% of sampled cycles across
the leader and one follower in these profiles.

At a 750k/s offer and a 2 Gb/s pacer, alternating wire LZ4
on and off with WAL LZ4 fixed produced a different regime.
All four trials fully applied 45M commands:

| Wire LZ4 | Finish (s) | Goodput incl. drain (MB/s) | Live handoff (GB) | Gap and directed repair handoff (GB) |
| --- | ---: | ---: | ---: | ---: |
| On | 145.13 | 79.38 | 4.95 | 8.74 |
| Off | 180.90 | 63.68 | 11.92 | 20.03 |
| Off | 192.74 | 59.77 | 11.92 | 22.99 |
| On | 137.31 | 83.90 | 4.95 | 7.58 |

Removing wire LZ4 lowered CPU use during the sampled
window but increased live and repair bytes, and neither
uncompressed run beat the compressed runs. The third trial
overlapped the first standalone CPU probe for about 30 s,
so the second trial is the clean uncompressed comparison.
The earlier compressed 750k/s run with a 1.2 Gb/s pacer
handed off the same 4.95 GB live, plus only 0.20 GB directed
repair, and delivered 156.19 MB/s. Different runs do not
isolate pacer causality, but the 2 Gb/s runs establish that
amplified repair, rather than a higher mean sync time, can
coincide with an on-box throughput collapse. Their mean
sync time was 0.12–0.17 ms. Receive-buffer drop counters
were small compared with the number of repair packets and
cannot explain the amplification on their own.

The follower can discard a frame's entries even after UDP
delivers it. The reorder buffer only keeps entries up to
`min(replication_window, 256)` ahead of the contiguous
tail. Entries beyond that range still advance the highest
index observed. One hole can therefore trigger both a
large range of discarded live data and a broad repair
request, without a corresponding receive-buffer error.
This is a candidate explanation for the measured repair
amplification, not proof of what caused the first hole.

First compare 1.2 and 2 Gb/s with the same binary, logical
offer, WAL and wire settings, and sender queue limits.
Then separate the sender's 32-frame pacing quantum from
the configured byte rate and from heartbeat retry deferral.
For the first divergent range, correlate sender handoff
with follower socket dequeue and classify the entries as
contiguous, retained ahead, discarded past the horizon,
or duplicate. Count useful first repairs separately from
duplicate or late repairs. These counters can use bounded
labels; use a small triggered trace for indexes and
timestamps instead of encoding indexes as metric labels.

A matched 1.2 → 2.0 → 2.0 → 1.2 Gb/s sequence reproduced
the repair amplification with the same 4 ms WAL group
wait, LZ4 settings, and 750k/s offer:

| Pacer (Gb/s) | Slowest applied at 60 s | Goodput incl. drain (MB/s) | Live handoff (GB) | Gap + directed repair (GB) |
| ---: | ---: | ---: | ---: | ---: |
| 1.2 | 95.83% | 182.71 | 4.951 | 0.059 |
| 2.0 | 54.39% | 89.05 | 4.947 | 7.063 |
| 2.0 | 50.12% | 85.13 | 4.948 | 7.693 |
| 1.2 | 96.50% | 185.18 | 4.950 | 0.019 |

All four runs reached full apply. The configured pacing
rate affects not only packet spacing but also whether
backlogged sends defer retry/heartbeat work. The sequence
isolates the configured rate, not which of those mechanisms
caused the first hole.

For first-gap diagnostics, set `SKIFF_TRACE_FIRST_GAPS=1`
on the voters. Each process logs at most eight `AppendGap`
events, with the range, peer, direction, and wall-clock
timestamp. The leader includes its latest live socket
handoff and any discontinuity it has seen in that stream.
On Linux, each report also includes the network namespace's
cumulative UDP `RcvbufErrors` at observation time. This is
most useful with one voter per network namespace; the
counter cannot identify which specific datagram was dropped.
Verify actual socket limits with `ss -u -a -n -m`: Linux
can silently clamp a requested UDP buffer. In the earlier
Chicago pacing run, a 4 MiB request yielded a 425,984-byte
receive limit including kernel accounting.

Rechecking the instrumented runs against the namespace UDP
samples, the first increase in each affected follower's
`RcvbufErrors` bracketed its first observed reorder discards:

| Profile | Follower | First kernel drop sample interval (offer seconds) | Drops in interval | First sampled reorder discards (offer seconds) |
| --- | ---: | ---: | ---: | ---: |
| 4 ms / 1.2 Gb/s | 2 | 46.31–47.88 | 7 | 47.71 |
| 4 ms / 1.2 Gb/s | 3 | 43.16–44.71 | 49 | 43.46 |
| 1 ms / 2.0 Gb/s | 2 | 14.20–15.77 | 8 | 15.52 |
| 1 ms / 2.0 Gb/s | 3 | 54.24–55.81 | 60 | 55.42 |

The 1 ms / 1.2 Gb/s control saw neither kernel buffer
drops nor reorder discards. The independent sampling
intervals cannot order events inside a window, but these
four onsets make socket receive overflow a concrete
candidate for the initial loss. The two 1.2 Gb/s runs in
the matched pacer sequence also had a drop episode, yet
recovered with little repair traffic. The initial loss
and the much larger repair amplification are separate
effects to measure.

The first range trace at 4 ms / 2 Gb/s caught both
followers requesting entries 622,005–622,535, 0.832 s
into the offer. Both namespace counters already showed
29 UDP receive-buffer drops. The leader had handed off
through entry 624,263 with no live-stream discontinuity
recorded. This places the first observed gap after sender
handoff and coincident with receive-queue overflow; the
kernel counter alone does not map drops to entry indexes.

The matched follower receive-buffer experiment kept the
2 Gb/s pacer, 4 ms WAL wait, three real voters, and 750k/s
256-byte offer. Only the followers' receive buffers changed;
the leader, send buffers, and host-wide limit stayed fixed.

| Follower socket limit | Follower kernel drops | Repair handoff (GB) | Durable goodput (MB/s) | Drain (s) |
| ---: | ---: | ---: | ---: | ---: |
| 416 KiB | 1,051 | 8.345 | 80.36 | 83.35 |
| 8 MiB | 0 | 0 | 161.91 | 11.15 |
| 8 MiB | 0 | 0 | 188.39 | 1.15 |
| 416 KiB | 1,457 | 7.140 | 86.72 | 72.84 |

All runs applied 45M commands at every voter. The two
enlarged-buffer runs had no gap reports. Removing socket
overflow removed repair in these trials, but did not make
the 4 ms WAL profile reliably keep up with the full offer.
The experimental runner used `SO_RCVBUFFORCE` only on
follower sockets in their isolated namespaces. Raw artifacts:
`/var/tmp/skiff-chicago-DSSSYl/skiff-chicago-*-local-gapbuf-*`.

With the larger follower buffers and a fixed 1.2 Gb/s
pacer, the next WAL sweep offered 750k commands/s for
60 s and applied all 45M at every voter. No run recorded
UDP buffer drops or repair handoff.

| Collection wait and writer | Logical KiB/group (voter range) | WAL body KiB/sync (voter range) | Leader syncs | Durable MB/s |
| --- | ---: | ---: | ---: | ---: |
| 1 ms serial | 314–316 | 128–129 | 40,283 | 191.41 |
| 2.5 ms serial | 726–729 | 296–297 | 17,356 | 191.55 |
| 2.5 ms prepare-ahead | 586–599 | 239–244 | 21,595 | 191.51 |
| 4 ms prepare-ahead | 915–942 | 373–384 | 13,831 | 190.85 |
| 4 ms serial | 1,112–1,210 | 453–493 | 10,461 | 186.59 |
| 1 ms serial repeat | 314–316 | 128–129 | 40,321 | 191.20 |

The 2.5 ms serial setting more than doubled bytes per
sync and cut the leader's sync count by 57% while still
keeping up at this offer. Total voter CPU rose from about
97 to 101 CPU-s. The offer was 192 MB/s, so these runs do
not show whether the bigger groups raise sustainable
throughput. Raw artifacts:
`/var/tmp/skiff-chicago-DSSSYl/skiff-chicago-*-local-fill-*-750000ps-60s-drain`.

At 950k commands/s (243.2 MB/s offered), the same
loss-free setup separated the group settings. All three
voters applied all 57M commands in every run.

| Collection wait and writer | WAL body KiB/sync (voter range) | Goodput incl. drain (MB/s) | Final 20 s apply / offer | Raft admission deferrals |
| --- | ---: | ---: | ---: | ---: |
| 1 ms serial | 179–181 | 242.34 | 100.17% | 0 |
| 2.5 ms serial | 328–348 | 206.36 | 81.28% | 145,037 |
| 2.5 ms prepare-ahead | 279–294 | 215.30 | 82.65% | 111,832 |
| 4 ms prepare-ahead | 385–485 | 192.60 | 77.40% | 155,160 |
| 1 ms serial repeat | 176–177 | 238.96 | 96.27% | 14,457 |

The 1 ms setting reached 242 MB/s once, but the repeat
built backlog. Waiting 2.5 ms nearly doubled bytes per
sync while lowering goodput about 15% against the first
1 ms run. At 2.5 ms serial, the leader had a median
5,863 durable but uncommitted entries versus 973 at
1 ms. It had at least 10,000 uncommitted entries in 44
of 200 snapshots, versus none in the first 1 ms run.
No UDP buffer drops or repair handoff were observed.
The longer waits put pressure on quorum feedback even
without packet loss. Raw artifacts:
`/var/tmp/skiff-chicago-DSSSYl/skiff-chicago-*-local-fill-high-*`.

A follow-up at the same offer doubled only the leader's
uncommitted byte limit at 2.5 ms. It left the replication
window and WAL limits fixed. Both runs reached roughly
20,695 outstanding entries, versus 10,347 with the
original limit. Median outstanding entries rose from
8,747 to about 19,240. The extra backlog did not feed
larger groups or improve goodput: 204.90–205.59 MB/s,
versus 205.93 MB/s at the original limit. At 1.5 ms with
the original limit, WAL body groups grew to 241–243 KiB,
but goodput still dropped to 229.95 MB/s relative to
the 1 ms runs. All four runs reached full apply with
zero UDP socket drops. Raw artifacts:
`/var/tmp/skiff-chicago-DSSSYl/skiff-chicago-*-local-fill-credit-*`.

The extra commands waited in the leader's log. During
offer seconds 10–60 the median distance between admission
and local durability stayed at roughly 3,000–3,100
entries. The median distance between local durability
and commit rose from 5,842 to 15,966–16,092 entries.
The unchanged live multicast window holds at most 5,173
of these 266-byte replication records beyond commit.
Subtracting that window from the leader's durable lead
gives a median lower bound of 10,793–10,919 locally
durable entries still beyond live send eligibility in
the doubled-credit trials, versus 669 at the original
credit. An entry can be durable locally and still be
waiting for the multicast window to open.

At a fixed 1 ms wait and 1.05M commands/s offer, batched
submissions to the WAL writer reduced total voter CPU
from 136.2–136.4 to 128.2–128.8 CPU-s. They did not
change the achieved 178–183 KiB of WAL body per sync
or the approximately 240 MB/s durable goodput. Every
run took about 7.2 s to drain, and served only about
80% of the final 20 s offer. No run recorded loss or
repair handoff. The leader waited about 1 µs on average
for the first record of a group; in the final 20 s its
durable frontier still led its fastest follower durable
ACK by a median 8,043–8,148 entries. The cheaper channel
handoff did not relieve that constraint. Raw artifacts:
`/var/tmp/skiff-chicago-DSSSYl/skiff-chicago-*-local-fill-feed-*`.

Two trials from the next sequence finished before Chicago
was decommissioned. They kept the 1 ms WAL wait, batched
submissions, the same 1.05M/s offer and admission cap,
and changed only the leader's live replication byte limit.
The larger window allowed about 10,347 entries ahead of
commit instead of 5,173.

| Leader live window | Durable MB/s incl. drain | Drain (s) | Final 20 s apply / offer | Logical KiB/group (voter range) |
| --- | ---: | ---: | ---: | ---: |
| 1× | ~239.8 | ~7.2 | ~80% | 433–446 |
| 2× | ~260.9 | ~1.8 | ~95% | 487–492 |

Both trials applied all 63M commands with no reported
socket drops and no repair handoff. The mean age of the
oldest frame at each leader handoff increased from 1.90
to 3.51 ms. This suggests the original replication limit
left useful headroom, but the wider window also shifted
more work into the sender queue and did not fully keep up.
Timings are approximate: the original artifacts were on
the decommissioned host, and offer start was reconstructed
from early proposal telemetry in retained Prometheus data.
The last two trials of the alternating sequence did not run.

Grafana: [original window](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798125457-local-fill-live-1-1-1050000ps-60s-drain%2Fskiff-node&from=1798125457000&to=1798125530000),
[doubled window](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798125556-local-fill-live-2-2-1050000ps-60s-drain%2Fskiff-node&from=1798125556000&to=1798125623000).

For an on-box, single-term diagnostic, set
`SKIFF_TRACE_PIPELINE=1` and join `pipeline_trace` lines
from the three voter logs on the sampled `index` (one
per million entries, up to 128 per stage and peer).
The leader records live selection, outbound queue entry, socket handoff,
and processed durable ACKs by follower. Each follower
records admission to its contiguous in-memory log and
completion of the WAL group. This measures frontier
crossings, not exact packet timestamps. Use runs without
gaps for one-to-one stage comparisons; use the first-gap
trace for evidence about missing ranges.

The replacement Chicago host completed the full
1× → 2× → 2× → 1× sequence at the same 1.05M/s offer,
1 ms WAL wait, and 1.2 Gb/s pacer. All three voters
applied 63M commands in each run, with zero UDP receive
drops and zero repair handoff. The replacement had the
same CPU model and ext4 on NVMe; compare within this
sequence rather than treating absolute rates across hosts
as matched.

| Leader window | Durable MB/s | Drain (s) | Final 20 s apply / offer | WAL body KiB/sync (voter range) | Mean oldest frame at handoff (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1× | 204.35 | 18.92 | 73.26% | 163–176 | 3.57 |
| 2× | 253.75 | 3.56 | 90.59% | 220–224 | 5.79 |
| 2× | 254.42 | 3.39 | 90.69% | 221–224 | 5.75 |
| 1× | 205.17 | 18.61 | 73.02% | 163–176 | 3.57 |

Doubling the live window increased durable goodput by
about 24% and grew the WAL groups at the same collection
delay. It did not sustain the full 268.8 MB/s offer.
The extra time frames spent waiting for handoff makes
the sender queue the next boundary to inspect.

Grafana: [1×](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798143773-local-live-repeat-1-1-1050000ps-60s-drain%2Fskiff-node&from=1798143773000&to=1798143858000),
[2×](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798143878-local-live-repeat-2-2-1050000ps-60s-drain%2Fskiff-node&from=1798143878000&to=1798143946000).

The traced follow-up reproduced 205.3 vs 254.0 MB/s.
All 63 sampled indexes joined across both followers in
both runs. Median stage times (range across followers):

| Stage | 1× window (ms) | 2× window (ms) |
| --- | ---: | ---: |
| Live selection to socket handoff | 3.51 | 7.00 |
| Handoff to follower log admission | 0.32–0.40 | 0.38–0.44 |
| Follower admission to WAL completion | 1.82–1.88 | 2.02–2.08 |
| Follower WAL completion to leader processing durable ACK | 0.23–0.30 | 0.14–0.16 |

The wider window delivered more work, but the largest
remaining delay was before socket handoff. That stage
includes encoding and time in the paced outbound queue;
the trace alone does not separate those costs.

With the doubled window fixed, a 1.2 → 1.6 → 1.6 → 1.2
Gb/s pacer sequence held the 1.05M/s offer and the 1 ms
WAL wait. Each run reached full apply with zero UDP
receive-buffer drops or repair traffic. Leader live
handoff remained about 7.03 GB in each run.

| Pacer | Durable MB/s | Drain (s) | Final 20 s apply / offer | Median selection to handoff (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1.2 Gb/s | 253.52 | 3.62 | 90.89% | 6.89 |
| 1.6 Gb/s | 268.50 | 0.07 | 99.69% | 0.13 |
| 1.6 Gb/s | 268.12 | 0.15 | 99.75% | 0.12 |
| 1.2 Gb/s | 260.80 | 1.84 | 94.92% | 0.91 |

Total voter CPU stayed within 128.6–129.6 CPU-s. At
1.6 Gb/s the sender reached the 268.8 MB/s offer in
both trials. The result is tied to the wider window
and larger follower socket limits; it does not reverse
the earlier overflow result with smaller socket limits.

Grafana: [1.2 Gb/s](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798144406-local-live-pace-1-1200-1050000ps-60s-drain%2Fskiff-node&from=1798144406000&to=1798144475000),
[1.6 Gb/s](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798144497-local-live-pace-2-1600-1050000ps-60s-drain%2Fskiff-node&from=1798144497000&to=1798144559000).

The separate `perf` runs added a timestamp at outbound
queue entry. Both rates took about 21–22 µs median and
27 µs at the sampled 95th percentile to prepare the
frame. From queue entry to socket handoff, median /
95th-percentile wait was 0.540 / 8.013 ms at 1.2 Gb/s and
0.103 / 0.303 ms at 1.6 Gb/s. The main change was the
queue tail, even in the faster of the observed 1.2 Gb/s
profiles. Durable goodput was 260.70 vs 267.79 MB/s.

In 10 s task profiles of the leader and one follower,
including their workers, `perf stat` counted 17.5% vs
17.1% kernel cycles. Separate symbol samples attributed
about 24% to leader wire LZ4 and about 25% to WAL LZ4 on
the tracked workers at either rate. Compression is a
large CPU cost, but frame preparation did not explain
the change in sender delay.

At the higher 1.2M/s offer (307.2 MB/s), the first
1.6, 1.8 and 2.0 Gb/s runs completed at 302.54, 306.44
and 306.42 MB/s respectively, with zero reported socket
drops and all voters applying 72M commands. A Grafana
query timed out during the second 2.0 Gb/s trial. The
three resumed controls completed with zero socket drops
or repair traffic:

| Pacer | Durable MB/s, first / repeat | Final 20 s apply / offer, first / repeat |
| ---: | ---: | ---: |
| 1.6 Gb/s | 302.54 / 303.28 | 98.27% / 97.56% |
| 1.8 Gb/s | 306.44 / 306.36 | 100.01% / 100.11% |
| 2.0 Gb/s | 306.42 / 306.03 | 100.30% / 101.05% |

Both 1.8 and 2.0 Gb/s kept up at this offer. The higher
configured byte rate did not improve durable goodput
once the sender kept up.

The next codec comparison preserves wire and WAL LZ4
and their formats. It reuses the wire packetizer's
output, command offsets, and LZ4 table across batches.
The WAL writer keeps separate reusable LZ4 tables for
small and large blocks, preserving the encoder's
original table selection. This removes repeated setup
and scratch allocations; the wire and WAL still encode
their own blocks.

### Venera: shared opaque payloads on the live path

The first live pass used three real voters on Venera's
isolated bridge, 256-byte counter-derived commands, a
1.2 Gb/s pacer, and a 1 ms WAL collection wait. The
benchmark-only feeder generated and compressed commands
inside the timed run, in bounded batches of up to 256.
The follower no-op application counted logical commands
from the durable block headers, without decompression.

| Offer (MB/s) | Durable MB/s incl. drain | Drain | Final third apply / offer | Follower UDP buffer drops | Leader repair handoff |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 (5 s check) | 63.87 | 0.01 s | — | 0 | — |
| 192 | 110.05 | 44.68 s | 30.26% | 4,869 | 7.17 MB |
| 256 | 255.91 | 0.02 s | 100.17% | 0 | 0 |
| 256, repeat | 241.27 | 3.66 s | 81.71% | 263 | 183.79 MB |

All runs finished at the intended apply count on every
voter. Both 256 MB/s trials wrote 6.94 GB of WAL body
per voter and took 54–56 CPU-s across the three voters.
The clean trial demonstrates one full minute at 256 MB/s;
the repeat does not confirm sustained capacity. Linux
granted each socket only 416 KiB despite requesting 4 MiB.
The rootless lab could not override that cap. The 192
MB/s run lost substantial goodput with relatively little
repair handoff, so packet overflow alone does not explain
its entire drain. There is no matched old-code control
on this host for this benchmark.

Raw results:
`venera:/var/tmp/skiff-venera-QKMdDu/opaque-live-rate-y4rwdT/`.
Grafana: [clean 256 MB/s run](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798150875-opaque-live-1000000ps-60s%2Fskiff-node&from=1798150875000&to=1798150940000),
[256 MB/s repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-venera-1798150938-opaque-live-1000000ps-60s%2Fskiff-node&from=1798150938000&to=1798151007000).

With those same 416 KiB sockets, a benchmark-only
1 ms → 100 µs → 100 µs → 1 ms follower idle-wait
sequence gave 174.57 → 255.94 → 255.92 → 255.95
MB/s at the 256 MB/s offer. All four trials had zero
UDP receive-buffer drops and reached full apply.
Both 100 µs trials kept up, but so did one 1 ms
control. The shorter wait raised total voter CPU to
56.7–57.0 CPU-s versus 54.1 in the clean 1 ms control.
The 174.57 MB/s result shows that overflow is not
necessary for a sustained slowdown on Venera.

After raising the host `rmem_max` to 4 MiB, `ss`
verified an 8 MiB effective receive limit on the two
followers while the leader stayed at 416 KiB. At the
256 MB/s offer the 416 KiB control completed at
98.86 MB/s with 7,235 follower socket drops. The first
8 MiB trial had no observed socket drops through
118 s and no recorded repair handoff, but hit the
runner's deadline at 28.76M of 60M commands. Its
observed WAL checkpoint sync averaged about 67 ms
across all three voters over a late 40 s window,
versus about 5 ms in the earlier clean run. During
the stall the sampled median leader outbound queue was
empty and its durable and committed frontiers usually
coincided. This trial shows a shared storage stall with
the network out of the way. It is incomplete and does
not provide a durable goodput number.

The next 8 MiB trial did finish all 60M commands, with
zero socket drops, but took 305.85 s (50.22 MB/s including
drain). During the offer, the whole NVMe device wrote about
55–59 MB/s in sampled windows, average NVMe write completion
was 23–24 ms, and `io.full` pressure accumulated for about
48% of those windows. This locates a host storage slowdown
without network loss. It does not distinguish SSD firmware
or media behavior from filesystem and competing host I/O.
The final small-buffer control completed at 57.77 MB/s
with 12,162 follower drops. Both final trials applied
only about 16% of the final-third offer. Their shared
storage slowdown prevents ranking durable throughput
by buffer size, even though the larger buffers clearly
removed the observed socket loss.

### Chicago: shared opaque payloads on the live path

An identical benchmark binary on one Chicago bare-metal
host used three voters on an isolated bridge and kept
the 1 ms WAL wait. The followers had 8 MiB receive
limits and the leader stayed at 416 KiB. All four trials
applied their full target on every voter with zero
UDP receive-buffer drops.

| Offer (MB/s) | Pacer (Gb/s) | Durable MB/s, first / repeat | Drain (s), first / repeat | Total voter CPU-s |
| ---: | ---: | ---: | ---: | ---: |
| 256.0 | 1.2 | 254.83 / 254.84 | 0.276 / 0.272 | 42.3 / 42.3 |
| 332.8 | 1.8 | 332.73 / 332.74 | 0.012 / 0.010 | 54.2 / 54.1 |

The first 256 MB/s trial averaged 0.21–0.23 ms WAL
checkpoint sync in its final 40 s, versus about 70 ms
in Venera's slow 8 MiB trial at the same offer. The
332.8 MB/s offer was fully served twice and therefore
does not measure the ceiling. The previous Chicago
wire-plus-WAL codec used about 160 CPU-s at this
offer, but those runs used a different host and feeder.
Treat the large CPU difference as an indication until
the old codec is measured on the same replacement host.

Interleaving the previous codec and shared blocks on
that same host at the 332.8 MB/s offer confirmed the CPU
gap. The old path used 158.26–158.29 CPU-s and delivered
331.37–332.07 MB/s; the shared-block run used 54.07 CPU-s
and delivered 332.79 MB/s. That is about 66% less voter
CPU for comparable throughput, with WAL body volume
falling from 9.27 to 9.10 GB per voter. Both feeders
generated the same synthetic command pattern inside the
timed run, using their respective entry formats.

At 1.6M commands/s with a 2.0 Gb/s pacer, the shared
path sustained 409.40–409.44 MB/s in two one-minute
trials. All voters applied 96M commands in each run
with zero UDP receive-buffer drops, 24–30 ms drain,
and about 67.2 CPU-s total. This still served the full
offer and does not locate the ceiling.

A fixed 2.4 Gb/s pace capacity search confirmed
1.7M commands/s (435.17 MB/s) twice. All 102M commands
applied on each voter in about 60.005 s. At 1.8M/s
(460.8 MB/s offered), the cluster delivered 442.66 MB/s
including 2.46 s of drain and applied 95.85% of the
final-third offer. All trials completed with zero UDP
receive-buffer drops.

During the final 20 s of the overloaded run, the
leader's median outbound queue was 2.28 MB and mean
oldest-frame age at socket handoff was 10.87 ms, versus
0.12 MB and 0.59 ms at the confirmed rate. Mean WAL
syncs, at 0.25–0.27 ms, were no longer than at the
confirmed rate. The leader handed off about 209 MB/s
of live bytes over that overloaded window. These
observations point at sender queue service rather than
the SSD. This does not distinguish the byte pacer itself
from runtime wakeup or burst scheduling.

Capacity archive: `capacity-1798153053168351039.jsonl`.

At the same 1.8M/s offer, the matched 2.4 → 3.0 → 3.0
→ 2.4 Gb/s pace comparison delivered 445.77, 460.77,
460.77 and 446.41 MB/s. Both 3.0 Gb/s runs drained
within 5 ms. In the first pair, mean oldest-frame age
fell from 10.86 to 0.05 ms and the median outbound
queue fell from 2.26 MB to zero. Neither rate dropped
UDP packets.

The 3.0 Gb/s capacity search confirmed 2.3M commands/s:
587.50–587.62 MB/s, each applying 138M commands at all
three voters with about 0.12–0.13 s of drain. At 2.4M/s
(614.4 MB/s offered), goodput reached 596.78 MB/s
including drain, with only 96.12% of the final third
applied. No UDP drops, leader admission deferrals, or
standing sender queue were observed in that final third.
Mean WAL sync reached about 0.51–0.52 ms, while the
oldest packet waited about 0.05 ms for handoff. The
next boundary to profile is how quickly the leader
generates, packs, and submits new entries.

Capacity archive: `capacity-1798153710014730599.jsonl`.

A matched ingress comparison used 64 KiB → 256 KiB →
256 KiB → 64 KiB of user data per generation turn at the
614.4 MB/s offer. These were 256 and 1,024 commands,
respectively, because this trial used fixed 256-byte
commands. The sizes refer to raw ingress, not compressed
packets or the number of bytes synced by the WAL.

| Ingress bytes | Durable MB/s, first / repeat | Drain (s), first / repeat | Mean oldest queued frame at handoff |
| ---: | ---: | ---: | ---: |
| 64 KiB | 591.04 / 590.78 | 2.37 / 2.40 | 0.05 ms |
| 256 KiB | 391.68 / 391.62 | 34.12 / 34.13 | 12.94–12.95 ms |

All four trials fully applied without reported socket
drops or repair handoff. At 64 KiB the leader's main
thread used 61.5 CPU-s over about 62.4 s, with no Raft
admission deferrals and an empty median outbound queue.
At 256 KiB the same thread used about 64.6 CPU-s over
94.1 s; the median send queue held about 2.4 MB and
the leader recorded about 103k admission deferrals in
the sampled 39 s. The larger input bursts put the
sender back into its slower queued regime. In both
profiles leader LZ4 encode was the single largest
sampled symbol (34–39% of sampled cycles). Results
from fixed-width commands do not establish the best
ingress byte budget for other command sizes.

The byte-based feeder used a 500 µs age target and
offered 460.8 MB/s for one minute in all six trials.
The 128-byte case supplied twice as many commands as
the 256-byte and mixed-size cases. All trials reached
their target at all three voters with zero receive-
buffer drops.

| User command sizes | 64 KiB ingress (MB/s) | 256 KiB ingress (MB/s) | 256 KiB drain (s) |
| --- | ---: | ---: | ---: |
| 128 B | 460.77 | 386.69 | 11.50 |
| 256 B | 460.77 | 399.74 | 9.17 |
| Mixed 128/256/384 B | 460.77 | 389.57 | 10.97 |

The smaller byte budget kept up for all three shapes;
the larger budget built backlog in each. Each shape
and budget had one trial. This was the relative pacer,
before the bounded catch-up experiment.

At 614.4 MB/s offered with 256 KiB of raw ingress per turn,
the `catch-up` pacer improved 393.48–393.92 MB/s to
454.19–455.85 MB/s at the same 3.0 Gb/s setting. All
four trials finished and reported zero socket drops.
Mean oldest-frame age fell from 12.85–12.88 ms to
10.51–10.54 ms. Mean backlogged send lateness was
about 0.10–0.12 ms, and live handoff increased from
about 186 to 216 MB/s in the sampled window. Recovering
a bounded part of late wakeups helped but did not make
the larger ingress burst keep up.

Waking early and spinning for up to 50 µs before a
backlogged send raised the same catch-up profile from
455.59–455.62 to 470.83–470.90 MB/s. In the first
pair, mean send lateness fell from 117 to 88 µs and
oldest-frame age fell from 10.54 to 10.08 ms. Total
voter CPU rose from about 101.3 to 103.8 CPU-s. All
trials completed without UDP receive-buffer drops.
This is a modest benefit under backlog; the offer
still exceeded the sender's sustained service rate.

At the same offer, a benchmark-only worker encoded
64 KiB of original command bytes at a time and handed
each encoded batch to the leader over a one-batch
channel. With relative pacing, inline packing delivered
594.68–594.76 MB/s. Offloading delivered 515.53–515.61
MB/s, with drain rising from about 2.0 to 11.5 s.
All four runs reached full apply with no socket drops.

Offloading freed leader runtime CPU (about 31.6 CPU-s
versus 61.1) but moved the wait into the send queue.
Its median occupancy rose from zero to 2.15–2.16 MB;
mean oldest-frame age at handoff rose from 0.05 to
8.90–8.92 ms. The worker was able to feed bursts faster
than the relatively scheduled sender could drain them.
The 640 MB/s follow-up was gated on two clean worker
runs and was not started.

With 64 KiB ingress, the packing worker and bounded
catch-up together served a fresh 640 MB/s offer at
3.0 → 4.0 → 4.0 → 3.0 Gb/s. All four trials delivered
639.95–639.96 MB/s (5.12 Gb/s of original command
bytes), applied 150M commands at each of three real
voters, and drained in under 5 ms. There were no
receive-buffer drops or recorded repair handoff.

The 4.0 Gb/s pace reduced mean oldest-frame age
from about 0.10 to 0.05 ms without improving goodput
at this offer. The sender's median queue was empty
at both settings, and its live handoff was about
306 MB/s (2.45 Gb/s before packet overhead). The
profile used UDP multicast on Chicago's isolated
bridge, with no CPU affinity or busy-spin changes.
This is a confirmed offered rate, not the capacity
ceiling.

At the same 640 MB/s offer and 4.0 Gb/s pace, a six-run
affinity test alternated unpinned controls, pinned
threads, and pinned threads with up to 50 µs of pacing
spin. The leader runtime, encoder and WAL writer were
put on separate physical cores; follower runtimes
had separate cores and their WAL workers shared the
last core's two hardware threads. All six runs applied
the full offer without drops and drained in about 3–4
ms. Total voter CPU was 106.9–107.0 CPU-s unpinned,
104.6–104.8 pinned, and 104.3 with pinning and the
bounded spin. There was no goodput difference at this
offer, so this does not measure an affinity-dependent
capacity ceiling.

At the 4.0 Gb/s catch-up setting, an unpinned capacity
search with the packing worker confirmed a 793.6 MB/s
offer twice. Both trials applied 186M synthetic
256-byte commands per voter at 789.90–790.68 MB/s
including drain (6.32 Gb/s). Drain was 222–281 ms and
the slowest voter applied 98.8–99.1% of the final
third's offer during that window. The next offer,
819.2 MB/s, delivered 807.87 MB/s including drain but
fell to 96.2% in the final third, failing the capacity
criterion. All six trials finished without UDP drops.

At the overloaded 819.2 MB/s and 896 MB/s offers,
median sender queue depth was zero, mean handoff age
was about 70 µs, and no repair handoff was recorded
in the sampled window. Mean WAL sync climbed from
about 1.08 ms in the confirmed repeat to 1.25–1.37 ms
under overload. The shared ext4/NVMe device wrote
roughly 1.18 GB/s in the confirmed repeats and
1.20–1.21 GB/s in the overloaded trials. This points
to saturation on the shared storage path; it does not
establish the drive's standalone write limit.

Grafana: [793.6 MB/s repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798157188-opaque-capacity-1798156865602044394-6-3100000ps-60s-drain%2Fskiff-node&from=1798157188000&to=1798157250000),
[819.2 MB/s overload](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798157124-opaque-capacity-1798156865602044394-5-3200000ps-60s-drain%2Fskiff-node&from=1798157124000&to=1798157187000).

At 844.8 MB/s offered, changing only the WAL group
collection timeout in a 1.0 → 1.5 → 1.5 → 1.0 ms
comparison made larger groups but reduced goodput.
All four trials reached 198M commands applied per
voter, with identical WAL body byte totals and zero
UDP drops. WAL measurements below are per voter
over the final 37 s of the offer.

| WAL wait | Goodput including drain (MB/s) | Drain (s) | Mean group (KiB) | Mean sync (ms) | Groups/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1.0 ms | 817.60–817.61 | 2.00 | 1,065–1,088 | 1.34–1.38 | 354–362 |
| 1.5 ms | 673.69–674.23 | 15.18–15.24 | 1,315–1,321 | 2.19–2.22 | 238–239 |

Final-third apply fell from 92.7% to 78.0–78.1% of
the offer. Saving about one third of syncs per second
did not offset the longer collection and sync times.
Grafana: [1.0 ms](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798157436-opaque-disk-wal-1-1000-3300000ps-60s-drain%2Fskiff-node&from=1798157436000&to=1798157500000),
[1.5 ms](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798157501-opaque-disk-wal-2-1500-3300000ps-60s-drain%2Fskiff-node&from=1798157501000&to=1798157578000).

At the same 844.8 MB/s offer, a 1.0 → 0.5 → 0.5 →
1.0 ms comparison improved drain-inclusive goodput
from 816.33–817.23 MB/s to 822.43–822.95 MB/s.
Drain fell from 2.02–2.09 s to 1.59–1.63 s, but
final-third apply remained below 94% of the offer.
All four trials completed with zero UDP drops and
identical WAL body byte totals. The smaller timeout
modestly improved overloaded goodput, without
demonstrating clean capacity at this offer.
Grafana: [0.5 ms](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798157831-opaque-disk-wal-short-2-500-3300000ps-60s-drain%2Fskiff-node&from=1798157831000&to=1798157896000).

Earlier Grafana runs: [256 MB/s](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798152218-opaque-live-1000000ps-60s-sock-8192KiB-pace1200%2Fskiff-node&from=1798152218000&to=1798152280000),
[332.8 MB/s](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798152343-opaque-live-1300000ps-60s-sock-8192KiB-pace1800%2Fskiff-node&from=1798152343000&to=1798152405000).

### Chicago: equal byte rates with 64- and 512-byte commands

Two isolated minute-long runs per size and offer used
the packing worker, 64 KiB raw ingress, 4.0 Gb/s
catch-up pacing, and 1.0 ms WAL collection. Both sizes
delivered 639.96 MB/s with about 3.3–3.4 ms of drain
at the 640 MB/s offer. At 793.6 MB/s offered:

| Command size | Offered commands/s | Goodput including drain (MB/s) | Drain (ms) | Leader CPU-s | WAL body GB/voter | UDP datagrams received/voter (followers, millions) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | 12.4M | 791.96–792.83 | 58–124 | 102.12–103.40 | 24.02 | 18.20 |
| 256 B (earlier control) | 3.1M | 789.90–790.68 | 222–281 | 95.08–95.97 | 22.64 | 18.42–18.43 |
| 512 B | 1.55M | 793.53–793.55 | 4–5 | 93.91–94.24 | 22.03 | 18.94 |

All trials reached full apply at all three voters with
zero UDP drops. The 64-byte runs carried eight times
as many commands as the 512-byte runs at the same
user-byte offer, with about 9% more WAL body bytes
and fewer UDP datagrams. These are synthetic,
compressible commands; the packet and WAL ratios
depend on their encoding.

Grafana: [64-byte repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798158432-opaque-command-width-1798158056-64-793600000-7-12400000ps-60s-drain%2Fskiff-node&from=1798158432000&to=1798158494000),
[512-byte repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798158495-opaque-command-width-1798158056-512-793600000-8-1550000ps-60s-drain%2Fskiff-node&from=1798158495000&to=1798158557000).

At the next offer, 819.2 MB/s, 512-byte commands
kept up twice at 819.12–819.14 MB/s (6.55 Gb/s).
Each voter applied 96M commands and drain was
4–6 ms. The 64-byte runs completed 768M commands
per voter but fell behind, delivering 787.30–789.71
MB/s including 2.24–2.43 s of drain. Neither size
dropped UDP packets. Each 64-byte run wrote 24.80
GB of WAL body per voter versus 22.76 GB for
512-byte commands, and used 106.6–106.7 leader
CPU-s versus 96.7–97.1.

Grafana: [64-byte overload](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798158739-opaque-command-width-followup-64-819200000-2-12800000ps-60s-drain%2Fskiff-node&from=1798158739000&to=1798158803000),
[512-byte confirmed](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798158804-opaque-command-width-followup-512-819200000-2-1600000ps-60s-drain%2Fskiff-node&from=1798158804000&to=1798158866000).

The 512-byte capacity search confirmed an 844.8 MB/s
offer twice: 836.75–839.98 MB/s including drain
(6.69–6.72 Gb/s), with 0.34–0.58 s of drain and
98.9–99.6% of the offer applied during the final
third. At 870.4 MB/s offered, final-third apply fell
to 96.4% and drain grew to 1.72 s. All five trials
reached full apply with no UDP drops. In the sampled
844.8–947.2 MB/s trials, the median sender queue
remained empty, mean leader handoff age was about
80 µs, and the shared NVMe wrote 1.21 GB/s.

Grafana: [844.8 MB/s repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798159177-opaque-command-width-512-capacity-1798158913755635317-5-1650000ps-60s-drain%2Fskiff-node&from=1798159177000&to=1798159240000),
[870.4 MB/s overload](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798159113-opaque-command-width-512-capacity-1798158913755635317-4-1700000ps-60s-drain%2Fskiff-node&from=1798159113000&to=1798159177000).

A matched 1.0 → 0.5 → 0.5 → 1.0 ms WAL
collection comparison at the 870.4 MB/s offer
improved drain-inclusive goodput from 845.68–846.45
to 849.01–850.34 MB/s, and shortened drain from
1.70–1.75 to 1.42–1.51 s. Final-third apply rose
from 96.3–96.4% to 96.8–97.0%, below the 98%
criterion. All four trials applied 102M commands
per voter with identical WAL body byte totals and
zero UDP drops. The 844.8 MB/s offer remains the
highest confirmed rate in this campaign.
Grafana: [0.5 ms at 870.4 MB/s](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798159435-opaque-command-width-512-wal870-3-500-1700000ps-60s-drain%2Fskiff-node&from=1798159435000&to=1798159499000).

### Chicago: 128-byte command capacity

The same 64 KiB ingress, 4.0 Gb/s catch-up pace and
1.0 ms WAL collection profile confirmed 6.2M
128-byte commands/s offered (793.6 MB/s) twice.
Each voter applied 372M commands, with no UDP drops
and 0.51–0.52 s of drain. Through the slowest voter,
drain-inclusive goodput was 6.147–6.148M commands/s
(786.82–786.93 MB/s). A 6.4M commands/s offer fell
behind, applying 96.2% of the final third's offer
during that window and draining in 1.61 s.

Each confirmed run wrote 23.42 GB of WAL body per
voter. The shared NVMe wrote about 1.23 GB/s while
the leader handed off about 405 MB/s of live
multicast data before packet overhead. The median
sender queue was empty even at 6.4M commands/s.
Grafana: [6.2M commands/s repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798160052-opaque-command-width-128-capacity-1798159780600296835-5-6200000ps-60s-drain%2Fskiff-node&from=1798160052000&to=1798160115000).

The longer confirmation search found no passing
three-minute offer in its 5.8–6.6M commands/s bracket.
The 6.2M and 5.8M offers each passed a 60 s probe
but fell behind in 180 s, draining in 12.23 s and
4.29 s respectively. Both finished on all three
voters with zero UDP drops.

In the 5.8M offer, sampled leader apply fell from
742 to 710 MB/s between the first and last minute
while live multicast rose from 372 to 409 MB/s and
device writes rose from 1.13 to 1.24 GB/s. The
median sender queue stayed empty. The counter-derived
offer did not keep a constant ratio of encoded to
user bytes over time, so a one-minute result does
not establish a longer-window capacity. Grafana:
[5.8M commands/s, 180 s](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798161487-opaque-command-width-128-long-capacity-1798160969747615698-7-5800000ps-180s-drain%2Fskiff-node&from=1798161487000&to=1798161673000).

### Chicago: independent synced file writes

A storage-only 1 → 3 → 3 → 1 writer comparison used
the same ext4 filesystem on `nvme1n1`. Each writer
appended 1 MiB to its own regular file and called
`fdatasync` after each write for 60 s. It did not
run the WAL, Raft, or network path.

| Writers | Aggregate file GB/s | Block-device GB/s | Per-writer `fdatasync` p99 (ms) |
| --- | ---: | ---: | ---: |
| 1 | 1.464–1.468 | 1.498–1.502 | 0.84–0.85 |
| 3 | 1.474–1.475 | 1.510–1.511 | 2.83 |

Three writers each averaged about 491–492 MB/s of
synced file data. They shared nearly the same
aggregate bandwidth as one writer, with higher sync
tail latency. The live 128-byte run's 1.23 GB/s
block-device rate was about 81% of this control's
three-writer device rate. The remaining gap is not
attributed by this comparison: fixed-size appends do
not reproduce the WAL's batching, checkpoints, or
coordination with durable Raft progress.

In the overloaded 128-byte run at 6.4M commands/s,
the leader completed about 349 WAL groups/s. In the
sampled window, each group spent 1.04 ms in collection
and 1.83 ms in persistence, of which 1.45 ms was
sync. The serial collector could not start collecting
the next group during persistence. The observed
2.87 ms combined cycle matches the measured group
rate. Completion pickup averaged another 56 µs.
The median outbound queue was empty, and the leader
recorded about 130 Raft admission retries in 37 s.
That points to the WAL cycle before durable quorum,
with little evidence of admission retries or sender
backlog as the primary limit in this run.

At 6.8M 128-byte commands/s offered (870.4 MB/s),
alternating serial → prepare-ahead → prepare-ahead
→ serial WAL writes improved goodput from
802.51–804.73 to 810.14–810.20 MB/s. Drain fell
from 4.90–5.08 to 4.46 s. All four runs reached 408M
commands applied per voter with identical WAL body
byte totals and zero UDP drops.

The leader kept about 1.04 ms of collection time,
but overlap produced ~440 KiB groups instead of
1,107–1,139 KiB. It completed about 897 groups/s
instead of 344–355, with mean sync falling from
1.41–1.49 ms to 0.32–0.33 ms. Despite shorter sync
latency, the extra groups carried fewer bytes each,
and throughput rose less than 1%. Neither profile
kept up with the offer. Grafana:
[prepare-ahead](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798160804-opaque-command-width-128-wal-overlap-3-true-6800000ps-60s-drain%2Fskiff-node&from=1798160804000&to=1798160870000).

### Chicago: 32-byte command capacity

The length-prefixed block profile confirmed a 21.6M
commands/s offer (691.2 MB/s) with 60 s and 180 s
runs on the isolated bridge. The three-minute run
applied 3.888B commands per voter without UDP drops,
draining in 0.985 s. Through the last voter, it
delivered 21.48M commands/s including drain
(687.44 MB/s), with 98.9% of the final minute's
offer applied during that minute. The one-minute
22.4M commands/s offer fell behind and drained in
2.46 s.

The WAL body stayed at about 17.05 bytes per user
command in both passing runs. This workload uses
synthetic rotated counters, not a replay of ITCH
feed messages. Grafana:
[21.6M commands/s, 180 s](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798162061-opaque-command-width-32-capacity-1798161731178674519-6-21600000ps-180s-drain%2Fskiff-node&from=1798162061000&to=1798162245000).

A benchmark-only fixed-width block removed the
2-byte length from each command. At the same
22.4M commands/s offer, an alternating prefixed
→ fixed → fixed → prefixed comparison gave:

| Framing | Goodput including drain (MB/s) | Drain | WAL body GB per voter | Follower UDP datagrams per run |
| --- | ---: | ---: | ---: | ---: |
| Per-command length | 677.29–679.14 | 3.33–3.50 s | 22.90 | 17.12M |
| Fixed width | 716.73 | 5.5–5.8 ms | 23.06 | 21.04M |

All four runs applied 1.344B commands per voter
without UDP drops. Fixed width kept up twice even
though it generated 23% more datagrams and 0.7%
more WAL body bytes. The median sender queue was
empty in both profiles; mean leader sync increased
from ~0.72 to ~1.26 ms. The leader process spent
nearly the same total CPU on both paths, but the
fixed path finished sooner and used more runtime CPU.
The measurements are consistent with shifting work
away from packing, not with a smaller encoded WAL.
Grafana: [fixed width](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798162479-opaque-fixed32-3-true-22400000ps-60s-drain%2Fskiff-node&from=1798162479000&to=1798162541000),
[length-prefixed](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798162541-opaque-fixed32-4-false-22400000ps-60s-drain%2Fskiff-node&from=1798162541000&to=1798162606000).

The fixed-width capacity search confirmed 22.4M
commands/s over 180 s. Each voter applied 4.032B
commands with no UDP drops; drain was 6 ms and
goodput through the last voter was 22.399M
commands/s (716.78 MB/s), 4.3% above the prefixed
three-minute result. At 23.2M commands/s offered,
98.6% of the final third's offer was applied during
that window, but only 97.2% of the total offer was
applied by 60 s, missing the capacity criterion.
Grafana: [fixed-width 180 s confirmation](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798162924-opaque-fixed32-capacity-1798162659674383558-5-22400000ps-180s-drain%2Fskiff-node&from=1798162924000&to=1798163106000).

### Chicago: scratch reuse comparison

At 1.3M/s (332.8 MB/s offered), the alternating codec
comparison kept the pacer at 1.8 Gb/s. All four runs
applied 78M commands per voter with zero socket drops and
no repair traffic:

| Codec | Durable MB/s | Drain (s) | All voters' CPU-s |
| --- | ---: | ---: | ---: |
| Control | 331.44 | 0.25 | 160.41 |
| Scratch reuse | 331.72 | 0.20 | 160.19 |
| Scratch reuse | 331.56 | 0.22 | 160.64 |
| Control | 331.63 | 0.21 | 160.37 |

Reuse was indistinguishable from the control at this
offer. The sender took about 22–23 µs to prepare each
sampled frame, and wire plus WAL LZ4 still accounted
for roughly half the sampled task cycles. The larger
target is reducing how often the same command payload is
compressed, rather than just reusing encoder memory.

The automatic capacity search at a 1.2 Gb/s pacer confirmed
575k/s in two 60 s trials (146.94 and 147.07 MB/s including
drain). It classified 600k/s as overloaded in this campaign:
the slowest voter applied 98.23% by 60 s, but applied only
95.65% of the final 20 s offer during that window. This
disagrees with the two earlier clean 600k/s trials. The
controller reports the tested bracket and preserves the
individual conditions rather than treating it as an
architectural ceiling. Results:
`skiff-voter-1:/var/tmp/skiff-chicago-DSSSYl/capacity-1798116377446789218.jsonl`.

The immediately following storage-only control offered
216 MB/s of original WAL per writer for 30 s (approximately
192 MB/s of user bytes). Both three-writer modes persisted
6.827 GB aggregate and verified 5.759 GB of user data in
29.998 s. Re-encoding used 26.67 CPU-s; sharing the encoded
payload and decoding after sync used 13.05 CPU-s (51% less).
Raw sync p99 was 0.446 and 0.471 ms, respectively. This
establishes a working storage stage at that offer, including
payload verification; it does not include Raft, sockets,
or an application state machine.

Separate Chicago CPU controls on prebuilt 256-byte inputs
measured 780 MB/s for LZ4 wire encoding, 3.16 GB/s for LZ4
wire decoding, and 4.88 GB/s for the follower core with
synthetic durability and no-op apply. Command generation
alone reached 4.29 GB/s. These rates describe each stage
in isolation. They do not include the leader's Raft work,
application computation, or contention between stages.

The first combined probe used the same corpus and synthetic
WAL completions. LZ4 decode plus follower processing reached
1,973 MB/s in-process and 1,419 MB/s with loopback UDP and
prebuilt frames. Running encode, decode, and follower
processing together on one thread reached 554 MB/s.
The corresponding plain rates were 2,637, 1,030, and
1,654 MB/s. The socket rows do not charge the sender for
encoding; the in-process encode/decode rows do not use a
socket. They are separate branches of the component
ladder, not interchangeable ceilings.

With prebuilt frames and mock storage on Chicago, the
one-thread UDP fanout probe reached 1,460 MB/s of LZ4
user data with one unicast follower and 797 MB/s with two
multicast followers. Plain frames reached 1,049 and
636 MB/s. The sender transmitted each multicast frame
once and both receivers had to apply the complete stream.
This measures the added receive and follower work without
concurrent scheduling, accumulated backlog, or gap repair.

Replacing mock sync with the real LZ4 WAL in the
single-follower, prebuilt-frame UDP path reduced the
measured rate from 1,472 to 333 MB/s. Each timed WAL
trial had 16,384 entries and 64 serial syncs; the reported
result is the median of five trials. Each WAL reopened at
the expected durable index. This is one synchronous
follower over a short corpus, without quorum or repair.

With one thread per multicast follower, prebuilt LZ4
frames and mock syncs reached 1,222 MB/s through both
followers. Giving each follower a real LZ4 WAL brought
the same path to 270 MB/s, versus 341 MB/s for the
single-follower real-WAL row in the same run. The
sender waits after every 16 datagrams so buffering and
recovery cannot hide receiver work. The real-WAL rows
are five short trials with 256-entry sync groups. Each
follower reached the apply target and its WAL reopened
at the matching durable index. The leader's live
encoding, own WAL, quorum feedback, and repair were
outside this timed path.

Varying only the number of entries per sync in that
probe left the packet boundaries and total user payload
unchanged. Larger groups amortized sync cost:

| Entries per sync | Syncs per follower | One follower (MB/s) | Two followers (MB/s) | Two-follower append mean per group (ms) | Two-follower sync mean per group (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 256 | 64 | 340.5 | 267.3 | 0.060 | 0.104–0.108 |
| 1,024 | 16 | 484.3 | 407.4 | 0.245–0.246 | 0.141–0.153 |
| 4,096 | 4 | 545.6 | 470.9 | 0.953–0.959 | 0.340–0.368 |

For each of the two followers, total measured append time
stayed near 3.8–3.9 ms, while time inside sync dropped
from 6.7–6.9 ms to 1.4–1.5 ms. These are synchronous
short-trial costs, not a prescription to raise production
group sizes. The live 640k/s runs already averaged roughly
3,300–3,400 entries per sync and include a third writer.
The earlier raw disk control used independent 4 MiB writes
with no WAL encoding, Raft, or network batch coordination.

The fixed live byte/timeout sweep then used three real
voters at 750k commands/s for 60 s, with 256-byte commands,
wire and WAL LZ4, and the 1.2 Gb/s multicast pacer. The
collection wait was more important than the nominal cap:

| WAL byte cap | Collection wait | Mean logical group (KiB, voter range) | Slowest applied at 60 s | Goodput incl. drain (MB/s) | Total CPU-s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2 MiB | 4 ms | 1,057–1,226 | 92.07% | 175.67 | 102.0 |
| 2 MiB | 0 ms | 25 | 99.59% | 191.52 | 114.7 |
| 2 MiB | 1 ms | 317–322 | 99.75% | 191.34 | 96.9 |
| 512 KiB | 1 ms | 317–321 | 99.64% | 191.42 | 96.5 |
| 2 MiB | 1 ms, repeat | 320–323 | 99.75% | 191.28 | 96.9 |
| 2 MiB | 4 ms, repeat | 1,094–1,236 | 95.22% | 182.18 | 101.0 |

Both 1 ms / 2 MiB trials applied all 45M commands by about
60.23 s. Greedy groups reached similar goodput at about
18% more CPU. The 512 KiB cap hit a similar achieved group
size to the 2 MiB cap at 1 ms, so the cap was not the
dominant limit at this offer. This is why the isolated
writer benefits from large groups under serial sync, while
the integrated Raft pipeline can run faster with smaller
groups: quorum progress and admission depend on how soon
a group becomes durable, not just sustained file write
throughput. The sweep isolates the fixed tuning change; it
does not establish the best delay at other offers or on
other storage.

A finer Chicago sweep kept the 2 MiB group cap and the
same 750k/s offer:

| Collection wait | Durable goodput (MB/s) | CPU-s across voters | Kernel share of profiled task cycles |
| ---: | ---: | ---: | ---: |
| 1 ms | 191.58 | 96.8 | 18.59% |
| 0.5 ms | 191.24 | 107.5 | 20.87% |
| 2 ms | 189.75 | 99.7 | 18.65% |
| 1 ms, repeat | 191.36 | 96.4 | 18.59% |

`perf stat` counted user and kernel cycles in the leader
and one follower, including their worker threads, for
10 s during the offer. It does not account for kernel
work on other threads. Separate full symbol samples
in the 1 ms runs attributed 21–22% to leader wire
encoding and 22–23% to WAL compression on the sampled
workers. Kernel samples included socket buffer cloning
and release, locking, and bridge or veth processing.
The whole kernel share includes storage and scheduling
work that a different network backend would not remove.

The group metric uses pre-compression record charges. In the
first 1 ms run, each voter committed about 5.30 GB of WAL
body across 39,282–39,885 syncs. That is about 1,128–1,146
commands or 130–132 KiB of physical WAL body per sync, excluding
the checkpoint and filesystem overhead. The raw 4 MiB disk
control had a much larger request size and no quorum feedback.
A 1 ms delay at 750k/s would accumulate about 750 new commands
in an empty queue; the writer first drains queued appends and
checks elapsed time when it runs out of ready work, so its
achieved average can exceed that count. The limit is a wait
budget, not a fixed group size or a disk requirement.

The automatic search with the 1 ms profile confirmed
750k/s in two trials (190.24 and 191.46 MB/s through the
last voter). The 800k/s and 850k/s rates each met the
one-minute criterion once and missed it once. The best
clean 850k/s trial delivered 216.73 MB/s and finished in
60.24 s. At 900k/s the cluster delivered 219.32 MB/s
including 3.03 s of drain, but applied only 94.95% by
60 s and kept up with only 88.87% of the final 20 s
offer. These are variable service points above the
confirmed rate, not a second repeatable capacity point.
Raw results:
`skiff-voter-1:/var/tmp/skiff-chicago-DSSSYl/capacity-1798121120273199298.jsonl`.

To diagnose why a group underfills, use
`skiff.wal.collection.duration` by close reason and
`skiff.wal.input_wait.duration` for the wait before the
first append. Compare `skiff.wal.handoff.duration` for
collector-to-disk handoff, `skiff.wal.group.duration` for
append plus sync, and `skiff.wal.completion_pickup.duration`
for time until the runtime sees the completion. The input
wait measures how long the collector was idle before
starting a group; it is not the age of an already queued
append.

Correlate `skiff.proposals.deferred` by reason with the
leader's recorded `skiff.log.peer.durable_match_index`
for each peer and its actual local durable frontier. A
runtime that sees no WAL credit pressure but repeatedly
defers at the Raft gate is waiting elsewhere in the
commit path. `skiff.log.receive.beyond_reorder_horizon`
counts entries discarded after socket receipt, improving
the distinction between a growing reorder gap and socket
receive-buffer loss.

In the instrumented 750k/s runs at 1.2 Gb/s, the 1 ms
profile delivered 191.18 MB/s and the 4 ms profile
180.10 MB/s. Between offer seconds 20 and 60:

| Leader indicator | 1 ms | 4 ms |
| --- | ---: | ---: |
| Mean wait for the first record in a group | 0.008 ms | 0.522 ms |
| Mean collection time for timeout-closed groups | 1.045 ms | 4.044 ms |
| Mean checkpoint sync | 0.129 ms | 0.271 ms |
| Mean sync completion to runtime pickup | 0.041 ms | 0.094 ms |
| Proposal deferrals at the Raft gate | 0 | 35,576 |
| Proposal deferrals at a WAL admission gate | 0 | 0 |
| Median leader durable lead over fastest peer's acknowledged durable index | 709 entries | 2,295 entries |

Almost every group closed on the input deadline rather
than a byte or entry cap. The 4 ms follower counters also
recorded 559k entries discarded beyond the reorder horizon
after socket receipt, versus zero in the 1 ms run. These
observations place the 4 ms admission throttle before the
writer, on the quorum feedback path: the leader frequently
had a durable prefix that its peers had not acknowledged.
The per-voter exported snapshots are not synchronized
packet traces, so they do not establish what initiated
each gap or the exact time from follower sync to ACK.

At the same 1 ms wait with a 2 Gb/s pacer, goodput was
173.44 MB/s and 95.28% had applied at offer end. The
leader averaged 0.095 ms waiting for the first record,
versus 0.008 ms at 1.2 Gb/s, and recorded 9,178 Raft
deferrals and no WAL admission deferrals. Mean checkpoint
sync stayed about 0.127 ms. Followers discarded 2.54M
entries beyond their reorder horizon during offer seconds
20–60, and the leader handed off 798 MB of repair over
the full run. A shorter WAL wait mitigated the earlier
2 Gb/s collapse, but did not eliminate the receive-side
reorder and feedback bottleneck. Socket receive-buffer
drops were 91 across both followers in the complete run.

Grafana: [1 ms](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798120302-local-group-short-750000ps-60s-drain%2Fskiff-node&from=1798120302000&to=1798120365000),
[1 ms repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798120468-local-group-short-repeat-750000ps-60s-drain%2Fskiff-node&from=1798120468000&to=1798120531000),
and [4 ms repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798120552-local-group-baseline-repeat-750000ps-60s-drain%2Fskiff-node&from=1798120552000&to=1798120618000).

The transport-only loopback example delivered 300,000
1 KiB packets to all four receivers. Selective multicast
took 13.13 s and handed off 307 MB of data; TCP took
52.70 s and handed off 1.23 GB, with no application-level
repairs in either run. Both used roughly 23.3 MB/s of
sender handoff, near the example's fixed allowance of 24
packets per 1 ms tick. This is a fanout control at a
bounded sender budget, not a raw local network limit.

At the 750k/s offer, real-voter TCP delivered 123.53 MB/s
and finished in 93.25 s. The last voter had applied 29.66M
of 45M commands at 60 s. Leader handoff was 12.40 GB; mean
WAL sync was 0.26–0.27 ms. The leader's wire encoder was
33.3% of sampled cycles and its main thread used 6.86 CPU-s
over the thread-counter window. This TCP trial had no
application pacer. The earlier 1.2 Gb/s paced multicast
run at the same offer reached 156.19 MB/s, whereas the
2 Gb/s multicast runs spent substantially more on repair
and finished slower than TCP.

An independent `iperf3` socket control between two
namespaces on the same virtual bridge received 141 Gb/s
with one TCP stream and 515 Gb/s with four. These are
in-memory Linux paths with socket offloads, not NIC rates.
UDP unicast received approximately 2, 5, and 10 Gb/s
at the corresponding offers with 1422-byte payloads and
0.014–0.026% loss. This rules out raw local socket
bandwidth as an explanation on its own; it does not
benchmark Skiff's frame distribution, multicast repair,
or the private physical network. Raw socket artifacts:
`skiff-voter-1:/var/tmp/skiff-chicago-DSSSYl/raw-sockets-1798117137/`.

Raw artifacts: `skiff-voter-1:/var/tmp/skiff-chicago-DSSSYl/scale-1798113471.jsonl`.
Grafana: [600k/s](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798113547-local-scale-600000ps-60s-drain%2Fskiff-node&from=1798113547000&to=1798113608300),
[750k/s](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798113625-local-scale-750000ps-60s-drain%2Fskiff-node&from=1798113625000&to=1798113700200),
[670k/s](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798113719-local-scale-670000ps-60s-drain%2Fskiff-node&from=1798113719000&to=1798113784900),
and [600k/s repeat](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798113802-local-scale-repeat-600000ps-60s-drain%2Fskiff-node&from=1798113802000&to=1798113863000).

After the Raft sweep, DPDK 23.11.7 `testpmd` opened and
configured the private Intel E810 port (`0000:01:00.1`)
through `vfio-pci` with the OS default DDP package
1.3.43.0. The physical link stayed down with both default
settings and forced 25 Gb/s with RS-FEC requested. No
traffic was forwarded. Linux `ice`, the private address,
and MTU 1450 were restored, but carrier did not recover.
SSH returned after reboot. The private interface was
administratively up under `ice`, but still had no carrier.
A Vultr API halt/start cycle confirmed the host stopped and
booted again; SSH returned and the private port still had
no carrier. The subsequent 640k/s run on the virtual bridge
applied all 38.4M commands with the physical port still down.
It applied 92.68% of the final 20 s offer in that window,
so this run did not sustain its offered rate. [Grafana](http://127.0.0.1:3000/d/skiff-raft-progress?var-job=skiff-chicago-1798114937-local-post-power-cycle-640000ps-60s-drain%2Fskiff-node&from=1798114937000&to=1798115001000).
Raw test logs are `dpdk-smoke-1798113990.log`
and `dpdk-fixed-1798114053.log` alongside the scale data.
See [the kernel-bypass integration plan](KERNEL_BYPASS.md).

A subsequent isolated veth check passed all 100 test
frames through DPDK's AF_XDP PMD in copy mode, with
exactly 100 XDP redirects on queue zero. The test used
one queue, disabled TX offloads on the virtual sender,
and disabled AF_XDP busy polling. No physical ports
were used. It verifies packet delivery, not zero-copy
or a throughput improvement.

#### Estimating the sustainable offer

Use the slowest voter's apply rate as the capacity signal. For a
fixed rate, start with empty backlog and compare three consecutive
10-second windows after startup. Track the scheduled-offer gap
(`offered − leader admitted`), the gap to each voter's accepted
prefix (`leader commit − voter accepted`), and the voter's accepted
to durable and durable to applied gaps. An offer step passes only
if all five apply at the offered rate within sampling tolerance
and none of those gaps grows across the windows. Then validate it
with a 60-second run and full apply, and repeat around the highest
passing step. A fast post-offer drain does not make a failed step
sustainable. Report the highest repeatable rate separately from
the best single run.

For a live capacity probe, increase offered load in small steps
while these checks hold; back off and wait for the existing backlog
to drain when any gap grows persistently. This estimates capacity
under the current workload and storage conditions, not a fixed
network speed. Sample per-voter UDP drops and WAL sync in the
same time windows: receive-buffer errors indicate kernel queue
loss; a growing accepted-to-durable gap and slower sync indicate
persistence pressure. Closely tracking accepted and durable
prefixes with a growing leader-to-accepted gap localizes the
problem before WAL admission but does not by itself prove drops.

## Related work and transport model

The closest current precedent is [Flexicast QUIC (CCR 2025)](https://doi.org/10.1145/3750832.3750834).
Its [Rust implementation](https://github.com/IPNetworkingLab/flexicast-quic)
uses a shared multicast flow with one unicast connection per receiver.
The [September 2026 draft](https://datatracker.ietf.org/doc/draft-navarre-quic-flexicast/03/)
leaves the choice of shared or directed repair to the sender and can
move a bottleneck receiver off the group. The separate
[Multicast QUIC draft](https://datatracker.ietf.org/doc/draft-jholland-quic-multicast/09/)
also uses one-way shared channels and returns channel ACKs over unicast;
it recommends FEC for shared repair and leaves scheduling open.
[IETF 127 SQUAD minutes](https://datatracker.ietf.org/doc/minutes-127-squad/)
record implementation demos and open questions around congestion
control and repair. These are proposals, not an interoperable
multicast QUIC standard.

The [2026 Flexicast file-distribution preprint](https://louisna.github.io/files/2026-ton-scalable.pdf)
tests adaptive ACK delays and a block carousel for late receivers.
Those address broadcast-scale feedback and arrivals; a known Raft
group can instead keep bounded state for each voter and replay from
its exact missing prefix.

| Reference | What to borrow |
| --- | --- |
| [LBRM, SIGCOMM 1995](https://conferences.sigcomm.org/sigcomm/1995/papers/holbrook.pdf) and [MoldUDP64](https://www.nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/moldudp64.pdf) | A sent-sequence watermark exposes final-packet loss even after the stream goes idle. Recover named ranges; isolate one receiver's repair when possible. |
| [SRM, IEEE/ACM ToN 1997](https://irl.cs.ucla.edu/data/files/papers/floyd1997reliable.pdf) and [NORM, RFC 5740](https://www.rfc-editor.org/rfc/rfc5740.html#section-5.3) | Suppress overlapping repair demand and send one copy for a shared hole. Start with central coalescing for four followers; randomized receiver suppression and FEC solve different scaling problems. |
| [pgmcc, SIGCOMM 2000](https://conferences.sigcomm.org/sigcomm/2000/conf/paper/sigcomm2000-1-2.pdf) and [QUIC, RFCs 9000](https://www.rfc-editor.org/rfc/rfc9000.html#section-4) and [9002](https://www.rfc-editor.org/rfc/rfc9002.html#section-6) | Keep network pacing separate from receiver credit. Use selective loss evidence and bounded probes; timeout alone does not declare the window lost. |
| [Aeron flow control](https://github.com/aeron-io/aeron/wiki/Flow-and-Congestion-Control/Transport-Protocol-Specification) and [Archive replay merge](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/client/ReplayMerge.java) | Advertise a receive window, choose who constrains the live pace, and merge ordered replay into the live tail. Skiff still needs its own durable-progress rules. |

Skiff's small, known group can afford per-voter reports. The first
implementation question is how to preserve receiver credit, resolve
shared loss, and keep a paused peer recovering without bounding live
traffic by the slowest voter. Transport ACKs convey volatile receipt;
they cannot stand in for Raft's durable ACKs.

Run the no-dependency model from the repository root:

```sh
python3 examples/transport-recovery/model.py
```

It models one multicast sender, four receivers, a bounded receive
window, per-peer repair attempt deadlines, and a reserved repair
budget. It checks an idle tail loss, a shared hole with a lost first
repair, missing feedback without body replay, and a paused receiver
catching up while live sends continue. The model gives the sender
an idealized per-tick status exchange, with the sent watermark known
when scheduling. It has no socket I/O, packet RTT distribution, Raft,
or durability, so its ticks and packet counts are behavioral checks.

### Rust UDP demo

The [`multicast_recovery`](../crates/skiff-transport/examples/multicast_recovery/main.rs)
example runs one publisher and four receivers over real IPv4 UDP
loopback sockets. It uses Skiff's existing transport, including
`sendmmsg`/`recvmmsg` on Linux. Run:

```sh
cargo run --release -p skiff-transport --example multicast_recovery -- all both 16384 fixed
cargo run --release -p skiff-transport --example multicast_recovery -- clean both 16384 saturated
cargo run --release -p skiff-transport --example multicast_recovery -- pause selective 16384 recovery
```

To reproduce the ARM64 Docker run with an `aarch64-linux-gnu-gcc` cross
linker installed:

```sh
CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
  cargo build --locked --release -p skiff-transport --example multicast_recovery \
    --target aarch64-unknown-linux-gnu
docker run --rm --network none \
  --mount "type=bind,source=$PWD/target/aarch64-unknown-linux-gnu/release/examples/multicast_recovery,target=/demo,readonly" \
  debian:bookworm-slim /demo pause selective 16384 recovery
```

The demo sends numbered, synthetic 1 KiB packets. Each receiver returns
its contiguous prefix, a bitmap of later packets it has retained, and
an absolute credit limit. It consumes a contiguous packet immediately.
`selective` services the oldest holes within credit. It coalesces a
shared hole into one multicast repair, or unicasts for one receiver.
A short merge delay applies only when another receiver might still
share the hole. A retry deadline starts only for the prefix the UDP
transport accepted. Stale feedback and a quiet stream tail get a
point-to-point watermark probe. `window` is a comparison policy: it
also respects credit and retry deadlines, but replays the eligible
suffix from the cumulative prefix, including selectively retained
data. It does not model the Skiff production scheduler.

Both policies share a budget of 24 data datagrams per 1 ms turn, plus
bounded control traffic. `fixed` caps new live data at eight packets
per turn; `saturated` guarantees room for eight and lets new live data
use the budget left after repair. `recovery` starts with the
saturated policy and reduces live to four packets per turn when
a recently heard receiver has run out of credit at the live tip.
It restores normal sending once that receiver can use live traffic
again. Results
report kernel-accepted sender data bytes before headers, not physical
wire usage. Duplicate counts sum receiver deliveries. In the pause
case, rejoin means the first sampled prefix within 16 packets of live
after the receiver resumes.

The demo has one sender and a fixed receiver set, with no Raft, WAL,
connection security, or WAN congestion controller. Loopback results
isolate the recovery policy and socket I/O. The receive bitmap and
credit are volatile; moving these ideas into Skiff still requires
term-scoped range metadata and a separate durable ACK path.

#### TCP transport control

```sh
cargo run --release -p skiff-transport --example multicast_recovery -- clean compare 131072 fixed
cargo run --release -p skiff-transport --example multicast_recovery -- pause compare 16384 fixed
```

`compare` runs Skiff's framed TCP transport and selective UDP multicast
with the same publisher and four receivers. The sender charges each TCP
copy separately under the 24-frame turn budget. At the fixed offer of
eight new records per turn, TCP needs 32 copies to match the offer;
multicast needs eight. TCP schedules writable peers round-robin and
uses the same per-receiver credit bound as the UDP demo. Its CSV
`live_packets` counts copies handed to the transport; TCP can buffer
them before socket writes. Completion requires all four receive reports.

In ARM64 Docker loopback, the clean 131,072-record run finished in
24.24 s for TCP and 17.91 s for selective multicast, with 536.87 MB
and 134.22 MB of sender data respectively. In the shorter
16,384-record run with a 200 ms receiver pause, TCP finished in
3.04 s with 67.11 MB, and selective multicast in 2.25 s with
19.40 MB. This tests equal sender budget in the demo; the five-voter
Raft comparison above measures a different workload with durability
and the current production replay policy.

#### Docker loopback results

ARM64 Linux in the four-vCPU Docker Desktop VM. One publisher,
four receivers, 16,384 packets of 1 KiB, and the same sender budget
in every row. The paused receiver stopped reading for 200 ms.
Fixed rows are one pass; saturated clean/window pause and selective
recovery comparisons are three runs per policy.

| Load and policy | All four received | Sender data | Rejoin after resume |
| --- | ---: | ---: | ---: |
| Fixed, window, clean | 2.24 s | 31.75 MB | — |
| Fixed, selective, clean | 2.24 s | 16.78 MB | — |
| Fixed, window, paused | 2.25 s | 33.05 MB | 179 ms |
| Fixed, selective, paused | 2.25 s | 19.39 MB | 177 ms |
| Saturated, window, clean | 1.40–1.45 s | 31.52–32.49 MB | — |
| Saturated, selective, clean | 0.747–0.751 s | 16.78 MB | — |
| Saturated, window, paused | 1.51–1.54 s | 33.64–34.42 MB | 295–344 ms |
| Saturated, selective, paused | 1.127–1.129 s | 25.14–25.17 MB | 559–563 ms |
| Recovery, selective, paused | 0.987–0.991 s | 21.91–21.96 MB | 275–280 ms |

At fixed load, selective repair saved bytes without changing the
offer schedule. It sent one shared repair when two receivers lost
the same packet, then one directed retry after one receiver lost
that repair. It sent one directed repair for the lost tail and no
data repairs when only feedback was suppressed.

At saturated load, spending the saved capacity on live traffic
nearly doubled clean completion throughput. The same policy let
the live tip outrun a recovering receiver's credit; roughly 4,000
received data packets were beyond its credit window. Temporarily
reserving more repair service brought that count down to roughly
990, halved the measured time to rejoin, and improved the final
completion time. These results motivate the policy for Skiff.
They do not measure durable throughput or establish a physical
network ceiling.

The [Skiff integration](#selective-repair-in-skiff) uses the same
socket-accepted range feedback and coalesces shared hole requests.
The Raft trials compare equal offered load and time to durable rejoin;
the loopback demo only establishes transport behavior.

#### Which parts earn their place?

The receiver now keeps actual out-of-order frames in a 128-slot ring
and checks a sequence marker in the payload on ordered consumption.
The scheduler tests operate on explicit time and reports without
sockets. That is a test interface, with no extra runtime service.

Run these pairs over the same sockets and budget:

```sh
cargo run --release -p skiff-transport --example multicast_recovery -- pause selective 16384 recovery full
cargo run --release -p skiff-transport --example multicast_recovery -- pause selective 16384 recovery no-retry-delay
cargo run --release -p skiff-transport --example multicast_recovery -- credit-stall selective 1024 fixed full
cargo run --release -p skiff-transport --example multicast_recovery -- credit-stall selective 1024 fixed no-credit-probe
```

In single paired ARM64 Docker loopback runs:

- **Retry suppression earns its place.** After the 200 ms pause, with
  identical selective reports, credit and pacing, recording the socket
  handoff and waiting briefly before resending reduced repair datagrams
  from 12,336 to 5,034 and time to rejoin from 678 to 277 ms. All
  four finished in 0.987 s instead of 1.323 s. On one shared hole both
  variants sent two repairs, but the timer turned the second multicast
  repair into a directed retry. The exact 6 ms demo setting is local
  to this loopback test.
- **The stalled-credit probe is for liveness.** All four receivers drop
  their first 128 live packets and continue reporting. Without the
  blocked-window probe they timed out at prefix zero. With it, one
  multicast copy of each of the 128 missing packets reopened credit
  and all four finished in 142 ms. The probe is a small sent-prefix
  announcement over the existing control path.
- **Near-tip priority remains an experiment.** A socket-free test
  verifies an old backlog cannot take every slot ahead of newer holes
  for peers still able to accept live data. The pause ablation keeps
  this policy constant; it does not establish a throughput benefit
  for a split repair budget.

**Reporting cadence.** The `progress-reports` variant sends on a
changed prefix, watermark, or bitmap, and responds to probes; it
keeps the same 2 ms minimum spacing as the periodic baseline. Run
`all selective 16384 fixed` with each of `full` and `progress-reports`.
In one paired ARM64 Docker run, clean reports fell from 4,275 to
4,267 (264 payload bytes saved out of 141 kB); the receive state changed
on nearly every interval at load. Paused rejoin was 176 ms in both
runs. In `final-report`, voter 0 drops its first report after
consuming the final packet. Both variants finished and sent zero
data repairs; the change-only variant recovered via a status probe.
Keep the baseline cadence for the first integration. This experiment
does not compare longer report intervals or adaptive ACK frequency.

In Skiff, use the hot log or existing WAL reader to materialize only
the selected ranges. Keep the existing append-receipt and status path
for volatile feedback; durable ACKs remain the only follower votes for
commitment. The attempt tracking is term-scoped; a fuller selective
receipt and credit report would also need to distinguish receiver
incarnations. Carry over adaptive pacing or a separate repair lane
only if matched-rate runs demonstrate a need. The acceptance matrix
is five-voter Docker at equal offered load, with a clean run and a
paused follower per mode, reporting useful repair, bytes and all-voter apply.
Start at the existing 500k/s for 60 seconds comparison: every voter
must apply all 30M entries, and multicast must narrow the gap against
the same-run TCP control while preserving a leader-byte advantage.
In the current baseline the gap was 19.11 s, with 1.57 GB of periodic
replay. Use those two measurements together: suppressing replay but
moving the cost into a longer drain does not meet the goal.

## Test matrix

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
