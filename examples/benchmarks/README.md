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
and rejects duplicates. The output reports p50/p95/p99 client latency, the
total user bytes applied on each voter, and elapsed time through the last
observed apply. It does not measure saturation, RESP overhead, or NIC rate.

## Historical runs

The [retired transport-capacity runner](https://github.com/bungogood/skiff/blob/ed55d641267474401f4ad2ab4b03a3796e0f8cb3/examples/benchmarks/README.md)
is available at `ed55d64` with its matching binary and lockfile. Its
prepacked, fixed-offer results are not comparable to closed-loop client
latency. See the [Chicago runbook](../../docs/benchmarks/chicago.md) for the
historical setup.
