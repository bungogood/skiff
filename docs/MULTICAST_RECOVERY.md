# Multicast recovery

Skiff sends a new log range once to the multicast group. Each follower still
writes its own WAL and acknowledges its durable prefix individually. A receipt
describes in-memory progress and can guide repairs, but cannot advance commit.
The leader also waits for its own WAL to become durable.

## Live gaps and catch-up

- A follower can retain out-of-order appends within its bounded receive window
  and report a missing range. A large jump can reveal a gap without retaining
  the packet. Gap requests start after the prefix matched with the current
  leader, so an older conflicting local suffix cannot block repair.
- The leader can repair a gap over a directed path or replay to the group when
  several followers need the same range. Status probes help distinguish lost
  data from a lost acknowledgment. Repairs can read older entries by index
  from the WAL; the runtime does not load the whole history.
- Replication windows, writer credit, and outbound queues limit different
  resources. The outbound queue reserves room for control. If it fills,
  dropped appends are eligible for ordinary repair.

See the [replication core](../crates/skiff-core/src/node/replication.rs),
[append acknowledgments](../crates/skiff-core/src/node/append_ack.rs), and the
[runtime correctness harness](../crates/skiff-node/src/runtime/correctness_harness.rs)
for the implementation and its loss tests.

## Measuring recovery

Use fresh disk-backed voters on a private network or an isolated on-box bridge.
Run a no-loss control with the same build, corpus, and offer rate. Then inject
loss at one follower, or at enough followers to block quorum progress. Check
exact full apply on every voter, end-to-end drain, actual interface bytes,
buffer drops, repair traffic, and WAL work. Keep on-box results separate from
physical-link multicast fanout.

- [Benchmark commands](../examples/benchmarks/)
- [Chicago test topology and counters](benchmarks/chicago.md)
- [24-hour workload and results](benchmarks/2026-12-24-24h.md)

The [historical multicast design and experiment log](https://github.com/bungogood/skiff/blob/6855a1e183f7da3427d428c3bcb1e4f756b828c7/docs/MULTICAST_RECOVERY.md)
preserves earlier wire versions, retired transport comparisons, and the
standalone toy repair model. Those measurements describe their original builds.
