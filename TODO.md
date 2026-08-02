# Skiff Cleanup Plan

The target is a small, auditable system with one authoritative consensus state
machine, one protocol model, one storage interface, and one transport interface.
Platform optimizations remain private implementation details.

## 1. Safety And Semantics

- [x] Make Linux datagram batching validate every buffer and count before an
  unsafe syscall.
- [x] Hide raw descriptors and platform batch types behind a safe transport
  implementation.
- [x] Stop advancing `applied_index` when an apply effect is merely emitted.
- [x] Add explicit application-completion events and test delayed, duplicate,
  and invalid completions.
- [ ] Route every follower response through one effect-to-message conversion.

## 2. One Consensus Owner

- [x] Introduce one public `skiff_core::Node` aggregate.
- [x] Make election, follower replication, and leader progress private role
  implementations owned by `Node`.
- [x] Give `Node` sole ownership of term, vote, role, leader, log metadata,
  commit index, and applied index.
- [x] Use one `Event` input path for messages, timers, proposals, persistence
  completions, and application completions.
- [ ] Use operation IDs to associate asynchronous effects with completions.
- [ ] Return structured transition outcomes instead of silently collapsing
  stale, rejected, deferred, and invalid events into an empty effect list.

## 3. One Protocol Model

- [x] Define the complete consensus RPC model in `skiff-core`.
- [x] Represent heartbeats as empty append requests.
- [x] Include predecessor index and term, bounded entry batches, accepted state,
  match index, and retry index without inference in the runtime.
- [x] Make `skiff-transport` encode and decode core messages losslessly.
- [x] Centralize endpoint authentication and wire-to-core conversion in the node
  runtime.
- [ ] Ensure every constructible message either round-trips or is rejected by a
  validating constructor before encoding.

## 4. One Transport Interface

- [x] Make the real node and deterministic simulator use the same transport
  interface.
- [ ] Keep reusable receive buffers and batching without exposing raw syscall
  invariants.
- [x] Use portable UDP as the correctness baseline; add a private Linux backend
  only after profiling demonstrates a need.
- [x] Keep UDP and simulated transports as the initial supported implementations.
- [x] Remove TCP until peer catch-up has a real consumer and error contract.
- [x] Remove duplicate root/module exports and unused public APIs.

## 5. One Storage Interface

- [x] Replace the unused `LogStore` and `HardStateStorage` traits with one
  node-facing `Storage` interface.
- [ ] Support suffix truncation; recovery, hard-state persistence, append,
  durability, indexed reads, and term lookup are implemented.
- [x] Implement the same interface with `MemoryStorage` and `FileStorage`.
- [ ] Keep segmented WAL details private behind `FileStorage`.
- [ ] Move canonical hard-state and log-transition validation into core while
  retaining defensive storage validation.
- [ ] Preserve typed errors through the storage worker.

## 6. Recovery And Runtime

- [x] Add a first-class `Node::recover` constructor validating hard state and
  durable log state with conservative zero commit/application progress.
- [ ] Persist commit/application progress and replay committed entries on
  recovery.
- [x] Reduce `skiff-node` to configuration, event delivery, synchronous effect
  execution, and transport backpressure.
- [x] Remove fixed-term, fixed-command, regenerated-repair, and empty-WAL
  assumptions from the node path.
- [ ] Read real entries from storage for retry and catch-up.
- [x] Add an explicit state-machine application boundary; it currently records
  only contiguous progress until command semantics are defined.
- [x] Remove benchmark load generation from the node runtime.
- [x] Integrate environment-driven OTLP telemetry at unified runtime transitions
  without benchmark-specific roles, pacing, repair, or reorder concepts.

## 7. Verification And Presentation

- [x] Run deterministic tests through the same `Node`, `Transport`, and `Storage`
  interfaces used by the executable.
- [x] Cover deterministic partitions, delay, duplication, reordering, crashes,
  restart, and persistence failure through the unified runtime.
- [x] Add injectable application failure coverage when the contiguous-progress
  boundary gains fallible application semantics.
- [ ] Keep macOS as the portable correctness target and Linux as both portable
  and optimized targets.
- [ ] Require formatting, strict Clippy, workspace tests, and Linux cross-checks.
- [ ] Add a concise root README only after the public architecture stabilizes.

## 8. Shared Frames And Multicast

- [x] Store command payloads in reference-counted immutable `Bytes`.
- [x] Represent the current one-entry replication behavior without allocating an
  arbitrary entry vector for every append message.
- [x] Replace manual wire offsets with validated `zerocopy` header and entry
  views while retaining explicit network endianness and CRC32C.
- [x] Decode command payloads as slices of the received frame without copying.
- [x] Propagate owned frames through receive/decode and encoded frames through the
  runtime outbound queue.
- [x] Make simulation delivery, duplication, and multicast fan-out clone shared
  frames rather than payload bytes.
- [ ] Reuse receive allocations or buffers without exposing raw descriptors.
- [x] Add peer-set routing so identical append messages can use multicast while
  follower-specific retries remain unicast.
- [x] Keep elections, responses, catch-up, and future snapshots peer-specific.
- [x] Define the portable copy budget explicitly: receive copies once from the
  kernel and decode/recovery only slice owned allocations; wire encoding copies
  a command once, while WAL record encoding and grouped writes currently copy
  command bytes into the record and then the contiguous write buffer.

## 9. Performance Wishlist

- [ ] Pin the consensus/network owner and storage worker to configured CPU cores.
- [ ] Keep portable no-affinity behavior on macOS and explicit affinity on Linux.
- [ ] Preserve hard state with a copy-and-switch publication protocol so a torn
  update cannot replace the last valid term and vote.
- [x] Add one selectable UDP profile per run: `udp-unicast` or `udp-multicast`;
  keep `tcp` as a separate future profile rather than composing it with UDP.
- [x] Implement `udp-unicast` as the peer-to-peer baseline for all messages.
- [x] Implement `udp-multicast` as the multicast replication comparison, with
  UDP unicast responses/control where fan-in is required.
- [ ] Implement `tcp` as the stream comparison using the same core messages.
- [x] Report the selected transport mode and equivalent message/durability
  semantics in telemetry so benchmark comparisons remain honest.
- [ ] Add a fixed-width index mapping log index to segment and byte offset.
- [ ] Add LZ4 compression with explicit original/stored lengths and checksums.
- [ ] Keep rolling preallocated WAL segments with bounded rollover work.
- [ ] Build a bounded NIC-to-WAL ring whose buffers remain owned until storage
  reports the corresponding durable range.
- [ ] Flush WAL ranges periodically by byte, entry, and maximum-delay thresholds.
- [ ] Advance follower acknowledgement only to the completed durable range.
- [ ] Apply committed entries locally by contiguous range after durability and
  quorum commit, independently of the network receive loop.
- [ ] Reduce the public storage abstraction to the concrete Skiff storage engine;
  keep memory and fault injection as test facilities rather than product backends.
- [ ] Measure copies, allocations, queue depth, durable lag, commit lag, apply lag,
  segment rollover, compression ratio, and CPU ownership through telemetry.
