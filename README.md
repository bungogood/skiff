# Skiff

Skiff is a durable Raft log in Rust. It supports TCP, UDP unicast, and IPv4
multicast. Multicast carries live entries and repair, with an optional separate
repair group and interface. Votes and acknowledgements stay point-to-point.
Only durable acknowledgements count toward commit.

## Run a local cluster

With [rustup](https://rustup.rs/) installed, run from the repository root:

```sh
cargo build --locked -p skiff-node
target/debug/skiff-node -c examples/three-nodes/node-1.toml &
target/debug/skiff-node -c examples/three-nodes/node-2.toml &
target/debug/skiff-node -c examples/three-nodes/node-3.toml &
wait
```

The example uses UDP unicast on loopback. On a fresh run, each node should
report `commit_index=3 applied_index=3`. The example keeps its data and recovers
it on later runs.

See the [architecture and configuration guide](docs/RUST_ARCHITECTURE.md) for
multicast setup, durability, and verification, or the [roadmap](TODO.md) for
current work.

## Related work

- Marios Kogias and Edouard Bugnion, [*HovercRaft: Achieving Scalability and
  Fault-tolerance for microsecond-scale Datacenter Services*](https://marioskogias.github.io/docs/hovercraft.pdf),
  EuroSys 2020. HovercRaft multicasts client payloads before the Raft leader
  orders them, and followers can request missing payloads by ID. HovercRaft++
  also uses a live multicast append stream with point-to-point catch-up.
- Hugh Holbrook, Sandeep Singhal, and David Cheriton,
  [*Log-Based Receiver-Reliable Multicast for Distributed Interactive Simulation*](https://conferences.sigcomm.org/sigcomm/1995/papers/holbrook.pdf),
  SIGCOMM 1995. The paper describes shared-loss remulticast and proposes a
  separate multicast repair channel.
