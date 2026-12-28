# Skiff roadmap

## Release candidate

`1.0.0-rc.1` targets fixed-membership, disk-backed voters running one
application through `Voter` and `Client`. Wire v9 prefixes each batched
command with its length; upgrade voters together. Existing WALs use the same
format.

- [ ] Validate the candidate on macOS and Linux from a clean checkout, build
  the Linux AArch64 node, and verify workspace packages and a separate
  embedding crate. Keep the Git revision and tested toolchain with results.
- [ ] Exercise real Linux crash boundaries around term/vote sync, checkpoint
  publication, rotation, and suffix cuts. Establish exactly what survives
  before making a stable durability claim.
- [ ] Run three private hosts through exact apply, follower loss/repair,
  restart, and leader failover on the candidate. Retest pinned TCP TLS and
  UDP DTLS; separate copy-mode bypass from Turing hardware zero-copy.
- [ ] Pin client fault behavior: no reply before commit and local apply,
  no stale read from a minority, no misrouted reply after a log replacement,
  and clear handling of unknown outcomes. Verify shutdown/reopen and replay.

## After the candidate

- Connect actual Rust acceptance, WAL publication, and quorum selection to
  exact prefix evidence, then prove election preservation. Pin extraction
  in CI and mutate callers as well as predicates. See the
  [proof boundary](docs/RUST_ARCHITECTURE.md#lean-verification).
- Bound replay, cold WAL reads, and outbound work so they cannot starve
  elections or control traffic. Add a current-term barrier for idle restart.
- Keep WAL vector batches for the candidate. On macOS, a preallocated SPSC
  ring improved 32-write in-memory handoff latency but did not consistently
  lower durable client p99 across three loopback disk voters. Revisit with a
  matched Linux workload if profiling points to the handoff.
- Drive matched fixed offers from the [application benchmark](examples/benchmarks/README.md).
  Separate compression, admission lag, repair, and full-voter drain. Measure
  interface and WAL bytes and CPU before adding more fast paths.
- Bound durable history with snapshots and safe reclamation; treat membership
  changes as a separate feature.

[Previous roadmap and experiments](https://github.com/bungogood/skiff/blob/ed55d64/TODO.md)
