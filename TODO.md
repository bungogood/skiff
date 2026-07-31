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
- [ ] Cover partitions, delay, duplication, reordering, crashes, restart,
  persistence failure, and application failure.
- [ ] Keep macOS as the portable correctness target and Linux as both portable
  and optimized targets.
- [ ] Require formatting, strict Clippy, workspace tests, and Linux cross-checks.
- [ ] Add a concise root README only after the public architecture stabilizes.
