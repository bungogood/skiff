# Skiff

**An embeddable Rust library for disk-backed Raft over UDP multicast.**
Skiff replicates a log without making the leader send a separate copy of
every batch to each follower.

**1.0.0-rc.1** · Rust 1.101 · [MIT](LICENSE)

## How it works

- **Send once, repair gaps.** The leader multicasts new entries and repairs
  missing ranges. Followers send acknowledgments point-to-point. Unicast UDP
  and TCP are available where multicast isn't.
- **Commit after durable writes.** Replication can overlap the local
  write-ahead log (WAL) sync. Receipts guide repair; only durable ACKs count
  toward commit, and the leader must have synced the prefix itself.
- **Keep the core small.** A deterministic `no_std` Raft core is separate from
  disk and networking. Linux can receive multicast with AF_XDP or DPDK;
  encrypted transport is available with DTLS for UDP or TLS for TCP.

## Embed it or try it

Initialize a new voter once with `Voter::bootstrap`. Then use `Voter::start`
with a `NodeConfig` and your application's `StateMachine`. Construct the
config in Rust or load it from TOML.
`Client::execute` returns the callback's result after commit and apply.

Run the [distributed KV example](examples/distributed-kv/README.md) with
`redis-cli`, or use its request handler and deterministic apply callback as
a starting point for your application. The [ledger benchmark](examples/benchmarks/README.md)
uses the same public API.

## What’s verified

Lean checks selected Rust contracts for commit, durable ACKs, voting, and
suffix replacement. Full leader completeness is still open. Two Chicago disk
voters applied the same encrypted workload over kernel UDP, AF_XDP copy, and
DPDK AF_XDP copy; hardware zero-copy is still unmeasured in Skiff.

[Architecture and proof scope](docs/RUST_ARCHITECTURE.md#lean-verification) ·
[Application benchmark](examples/benchmarks/README.md#application-benchmark) ·
[Bypass setup and results](docs/KERNEL_BYPASS.md)
