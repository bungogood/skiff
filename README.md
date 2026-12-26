# Skiff

Skiff is an experiment in running Raft over UDP multicast. The idea is to have
the leader send each batch once to the whole group instead of sending a copy
to each follower. Followers report gaps and acknowledge writes point-to-point.
Raft still waits for a quorum to persist a batch before it commits.

## What the proofs cover

The leader can send a batch while its local WAL write is still pending.
Submitting the write makes the batch eligible to send; only a completed
sync advances local durability. A follower's receipt can help repair a gap,
but only a durable ACK counts toward the quorum. The leader's commit
candidate is the smaller of its own durable index and the quorum's durable
index. Even if a remote quorum syncs first, the leader cannot commit past
its own synced prefix.

Lean checks the Rust commit calculation, the follower's ACK gate, the vote
freshness rule, and the gate for replacing a log suffix.
Run `./verification/verify.sh` to regenerate the Lean translation from Rust
and run the workspace tests. The full failover proof is still open: we need
to connect quorum selection to the exact stored entries and show that every
later leader retains the committed prefix.
See [what is proved and assumed](docs/RUST_ARCHITECTURE.md#lean-verification).

## Run it

With [rustup](https://rustup.rs/) installed, build the distributed KV example
and start three disk-backed voters on loopback UDP:

```sh
git clone https://github.com/bungogood/skiff.git
cd skiff
cargo build --locked -p skiff-node --example distributed_kv
demo=$(mktemp -d)
cp examples/three-nodes/node-*.toml "$demo/"
target/debug/examples/distributed_kv -c "$demo/node-1.toml" > "$demo/node-1.out" & n1=$!
target/debug/examples/distributed_kv -c "$demo/node-2.toml" > "$demo/node-2.out" & n2=$!
target/debug/examples/distributed_kv -c "$demo/node-3.toml" > "$demo/node-3.out" & n3=$!
wait "$n1" && wait "$n2" && wait "$n3" &&
  diff "$demo/node-1.out" "$demo/node-2.out" &&
  diff "$demo/node-1.out" "$demo/node-3.out" &&
  cat "$demo/node-1.out"
```

Each voter should print `x="1"`, `y="2"`, and `z="3"`. Commands such as
`set x=1` and `delete x` come from the intended leader's TOML; each voter updates
its local map only when Raft applies the command. There is no client service.
Use a new demo directory per run and allow 3 GiB for the three preallocated WALs.
See the [example source](crates/skiff-node/examples/distributed_kv.rs) and the
[standalone node configuration](docs/RUST_ARCHITECTURE.md#node-configuration).

Use UDP multicast for the main path, or TCP on networks without multicast.
The node requires disk storage. See [deployment profiles](docs/RUST_ARCHITECTURE.md#deployment-profiles).

## Notes

- [Multicast recovery and benchmark results](docs/MULTICAST_RECOVERY.md)
- [Benchmark runners](examples/benchmarks/)

## References

- Diego Ongaro and John Ousterhout's [Raft paper](https://raft.github.io/raft.pdf).
- Marios Kogias and Edouard Bugnion's [HovercRaft](https://marioskogias.github.io/docs/hovercraft.pdf),
  another take on combining Raft and multicast.
- [NORM (RFC 5740)](https://www.rfc-editor.org/rfc/rfc5740.html) for
  receiver-driven multicast repair.
