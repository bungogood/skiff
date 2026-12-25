# Skiff

Skiff is an experiment in running Raft over UDP multicast. The idea is to have
the leader send each batch once to the whole group instead of sending a copy
to each follower. Followers report gaps and acknowledge writes point-to-point.
Raft still waits for a quorum to persist a batch before it commits.

## Run it

With [rustup](https://rustup.rs/) installed:

```sh
git clone https://github.com/bungogood/skiff.git
cd skiff
cargo build --locked -p skiff-node
target/debug/skiff-node -c examples/three-nodes/node-1.toml &
target/debug/skiff-node -c examples/three-nodes/node-2.toml &
target/debug/skiff-node -c examples/three-nodes/node-3.toml &
wait
```

The example starts three voters on loopback using UDP unicast. On a fresh run,
each should finish with `applied_commands=3`. The example saves its logs under
`examples/three-nodes/data/`. To try multicast, see the
[configuration guide](docs/RUST_ARCHITECTURE.md).

Use UDP multicast with disk storage for the main path, or TCP with disk
storage on networks without multicast. Memory and no-storage modes are for
isolated benchmarks. See [storage modes](docs/RUST_ARCHITECTURE.md#deployment-profiles).

## Notes

- [Multicast recovery and benchmark results](docs/MULTICAST_RECOVERY.md)
- [Benchmark runners](examples/benchmarks/)

## References

- Diego Ongaro and John Ousterhout's [Raft paper](https://raft.github.io/raft.pdf).
- Marios Kogias and Edouard Bugnion's [HovercRaft](https://marioskogias.github.io/docs/hovercraft.pdf),
  another take on combining Raft and multicast.
- [NORM (RFC 5740)](https://www.rfc-editor.org/rfc/rfc5740.html) for
  receiver-driven multicast repair.
