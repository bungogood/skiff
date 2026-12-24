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
- Sally Floyd et al., [*A Reliable Multicast Framework for Light-Weight
  Sessions and Application Level Framing*](https://irl.cs.ucla.edu/data/files/papers/floyd1997reliable.pdf),
  1997, and [NORM (RFC 5740)](https://www.rfc-editor.org/rfc/rfc5740.html).
  Foundational work on receiver-driven loss detection, feedback suppression,
  and shared repair.
- [QUIC Loss Detection and Congestion Control (RFC 9002)](https://www.rfc-editor.org/rfc/rfc9002.html#section-6)
  separates selective loss detection from probe timeouts.
- Louis Navarre et al., [*Taking the Best of Multicast and Unicast with
  Flexicast QUIC*](https://doi.org/10.1145/3750832.3750834), 2025. A Rust
  implementation combines a shared multicast flow with per-receiver unicast
  feedback, repair, and fallback. The
  [Flexicast QUIC](https://datatracker.ietf.org/doc/draft-navarre-quic-flexicast/)
  and [Multicast QUIC](https://datatracker.ietf.org/doc/draft-jholland-quic-multicast/)
  proposals are Internet-Drafts.

See the [recovery design and transport-only model](docs/MULTICAST_RECOVERY.md#related-work-and-transport-model)
for how these ideas apply to Skiff, and the
[Rust UDP demo](docs/MULTICAST_RECOVERY.md#rust-udp-demo) for the runnable comparison.
