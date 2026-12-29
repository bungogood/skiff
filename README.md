# Skiff

Skiff is an embeddable Rust Raft library for services that need a durable,
ordered log across a fixed set of voters. On a multicast network, the leader
sends each new batch once to the group. Followers acknowledge point-to-point,
and a gap repair can target one follower or cover a range shared by several.
UDP unicast and TCP are also supported.

## Run three voters locally

With [rustup](https://rustup.rs/) on Linux or macOS, allow at least 3 GiB for
the WALs and leave UDP ports `9401`–`9403` free. From the repository root:

```sh
cargo build --locked --release -p skiff-bench
demo=$(mktemp -d)
cp examples/distributed-kv/node-*.toml "$demo/"
target/release/skiff-bench \
  "$demo/node-1.toml" "$demo/node-2.toml" "$demo/node-3.toml" \
  --operations 1000 --command-bytes 256 --operations-per-command 5
```

Look for `verified voters=3`. The ledger checks the exact operation order
and payload on every voter. It reports user bytes/s through the last voter
to finish applying and latency per blocking command. This is a local smoke
test. For an interactive demo, try the
[distributed key-value store](examples/distributed-kv/README.md) with `redis-cli`.

## Embed a voter

Use `skiff-node` from Git. Rust 1.101 is required.

```sh
cargo add --git https://github.com/bungogood/skiff.git --rev 9f02fa65af7a09a925a6cb5cffd489366e35bd7a skiff-node
```

Your application encodes commands and implements `StateMachine` for
deterministic apply and typed replies. Bootstrap each voter once with
`Voter::bootstrap`, then use
`Voter::start` for both the first run and restarts. `Client::execute` returns
after durable quorum commit and local apply. A timeout can leave the outcome
unknown; an application retry needs to be safe to repeat.
See the [counter example and API](crates/skiff-node/src/lib.rs) and
[voter configuration](docs/RUST_ARCHITECTURE.md#node-configuration).

## Design and scope

- **Replication overlaps disk I/O.** The leader can send an append while its
  WAL sync runs. Commit still requires a durable quorum, including the
  leader's own synced prefix, and follows Raft's current-term rule.
- **One deterministic Raft core.** `skiff-core` is `no_std` with `alloc`.
  The node runtime handles timers, transport, disk writes, and application
  callbacks. Cold replay reads the WAL in bounded batches.
- **Application-owned snapshots.** `SnapshotStateMachine` defines capture
  and restore. Local checkpoints retain the full WAL by default. On a trusted
  private network, plain TCP or UDP unicast voters can enable online snapshot
  installation and reclaim old WAL segments.
- **Pre-1.0 scope.** Membership and the append budget are fixed across the
  cluster. Wire v13 requires freshly
  bootstrapped voter directories; there is no mixed-version upgrade path.

## Verification and benchmarks

The fault harness tests loss, repair, and persistence failures. Lean checks
selected contracts against extracted Rust and models WAL and snapshot
publication. The full link from reachable Rust executions to those proofs
remains open. The [benchmark guide](examples/benchmarks/README.md) explains
how to reproduce the local ledger test; the [measurement plan](TODO.md#3-produce-publishable-performance-evidence)
defines what qualifies as a published result.

[Architecture](docs/RUST_ARCHITECTURE.md) · [Snapshot setup](docs/SNAPSHOTS.md) ·
[Multicast recovery](docs/MULTICAST_RECOVERY.md) · [Proof scope](docs/RUST_ARCHITECTURE.md#lean-verification) ·
[MIT license](LICENSE)
