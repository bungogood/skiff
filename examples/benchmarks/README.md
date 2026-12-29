# Skiff benchmarks

## Application benchmark

`skiff-bench` is a replicated ledger using the same `Voter` and `Client` API
as the Redis-style example. Run it on fresh disk directories:

```sh
cargo build --locked --release -p skiff-bench
demo=$(mktemp -d)
cp examples/distributed-kv/node-*.toml "$demo/"
target/release/skiff-bench "$demo/node-1.toml" "$demo/node-2.toml" "$demo/node-3.toml" \
    --operations 1000 --command-bytes 256
```

This is a single-client, closed-loop run over UDP unicast. Its commands are
compressible. The ledger on each voter checks every operation ID and payload
and rejects duplicates. The output reports p50/p95/p99 latency per blocking
command and user bytes/s through the last voter to finish applying. It does
not measure saturation, RESP overhead, or NIC rate.

Use `--operations-per-command 5` with `--command-bytes 256` to pack up to five
ledger operations into one replicated command. The packed bytes must fit the
voter's command limit. This amortizes durability and replication across the
operations while keeping one outstanding blocking call.

## Published measurements

This loopback run is a smoke test. New published performance results use
three Vultr bare-metal Linux hosts, one disk-backed voter per host, and a
private network. See the [measurement plan](../../TODO.md#3-produce-publishable-performance-evidence)
for the comparison and required run artifacts.

## Historical runs

The [retired transport-capacity runner](https://github.com/bungogood/skiff/blob/ed55d641267474401f4ad2ab4b03a3796e0f8cb3/examples/benchmarks/README.md)
is available at `ed55d64` with its matching binary and lockfile. Its
prepacked, fixed-offer results are not comparable to closed-loop client
latency. See the [Chicago runbook](../../docs/benchmarks/chicago.md) for the
historical setup.
