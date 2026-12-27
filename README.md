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

Start a voter with `Voter::start`, a `NodeConfig`, and your application's
apply callback. Construct the config in Rust or load it from TOML.
`Client::execute` returns the callback's result after commit and apply.

Try the Redis-style KV example with `rustup` and `redis-cli`: three disk
voters on loopback UDP unicast, no Redis server required.

```sh
cargo build --locked -p skiff-node --example distributed_kv
demo=$(mktemp -d)
cp examples/redis-kv/*.toml "$demo/"
pids=
for i in 1 2 3; do
  target/debug/examples/distributed_kv \
    -c "$demo/node-$i.toml" -l "127.0.0.1:$((6400+i))" &
  pids="$pids $!"
done
redis-cli -p 6401
kill $pids
```

Try `SET color blue`, `GET color`, then `DEL color`. On `TRYAGAIN`, wait for
election or connect to the indicated voter (ports 6401–6403). `GET` goes
through Raft too, so an isolated former leader cannot serve a stale read.
This loopback RESP2 demo supports `PING`, `GET`, `SET`, and single-key `DEL`.
Allow 3 GiB for the WALs.

## What’s verified

Lean checks selected Rust contracts for commit, durable ACKs, voting, and
suffix replacement. Full leader completeness is still open. Two Chicago disk
voters applied the same encrypted workload over kernel UDP, AF_XDP copy, and
DPDK AF_XDP copy; hardware zero-copy is still unmeasured in Skiff.

[Architecture and proof scope](docs/RUST_ARCHITECTURE.md#lean-verification) ·
[Application benchmark](examples/benchmarks/README.md#application-benchmark) ·
[Bypass setup and results](docs/KERNEL_BYPASS.md)
