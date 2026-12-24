# Evaluating XDP, AF_XDP, and DPDK for Skiff

The default UDP transport is the baseline. Start with packet-path costs
on an isolated link, then measure durable user goodput through the last
voter to apply. A faster packet path can reduce CPU without improving
durable goodput if replication credit, persistence, or apply is limiting.

## Integration order

1. **XDP with existing UDP sockets.** Start with an opt-in ingress program
   on the private interface that counts packets and returns `XDP_PASS`.
   Count the configured IPv4 UDP multicast flow separately from repair
   and control. Compare XDP counts with socket receive drops, Skiff's
   receive and repair metrics, and NIC queue counters. This measures the
   ingress path without changing the Rust transport or multicast membership.
2. **AF_XDP in copy mode.** Add an experimental Linux backend implementing
   [`DatagramTransport`](../crates/skiff-transport/src/lib.rs). Configure
   one RX queue per worker and redirect only the desired multicast UDP
   data to its `XSKMAP` entry. Leave IGMP, ARP, and control traffic on
   the kernel path. Keep the existing sockets for send and repair in the
   first comparison. Validate Ethernet, VLAN where needed, IPv4/UDP,
   source endpoint, and the frame limit before passing a payload to the
   existing codec. Start with one bounded copy into the current `Frame`
   representation. Compare it with socket UDP before changing ownership.
3. **AF_XDP zero-copy.** On the recovered private E810 or another
   supported physical NIC, request `XDP_ZEROCOPY` and verify
   `XDP_OPTIONS_ZEROCOPY`. Treat failure as an unsupported configuration
   for the zero-copy trial. Use an owner-backed `Bytes` slice for RX
   only if the lifetime and recycling costs beat the copy baseline.
   Return released UMEM chunks to the queue owner through a bounded
   recycle path: a clone held by Raft, the WAL writer, or apply must
   prevent the chunk from being reused. Keep control and repair on the
   kernel path until RX proves worthwhile. Zero-copy RX eliminates the
   packet-buffer copy; LZ4 decompression and WAL encoding still run.
4. **DPDK.** Add a separate experimental backend behind the same trait,
   using a small C shim for EAL, mempool and port setup, and inline
   `rte_eth_rx_burst`/`rte_eth_tx_burst`. Keep unsafe FFI and mbuf lifetime
   management confined to the transport crate. Prove the Rust adapter
   against DPDK's AF_PACKET virtual device first. On physical hardware,
   reserve hugepages and use a dedicated private port or provider-supported
   VF. Before testing throughput, verify link, MAC/VLAN and IPv4/UDP
   interoperability, multicast addressing, and group membership. If the
   port leaves the kernel, the application or an explicit control path
   must handle IGMP where needed and resolve peers for directed repair.

Neither the wire format nor the deterministic Raft core needs a backend
specific variant. Preserve the nonblocking send-prefix contract: a
descriptor or mbuf accepted into a TX queue is a local handoff only;
the receiver's durable progress still follows validation and WAL sync.
Keep send buffers until TX completion where required. Reserve progress
for control traffic and export ring exhaustion, recycle delays,
truncation, and fallbacks so buffer pressure is visible.

## Comparisons and acceptance

- **On-box:** use separate namespaces and veth pairs for functional
  tests, bounded buffer retention, queue steering, and copy-mode receive.
  A virtual device cannot establish physical AF_XDP zero-copy capability
  or NIC/switch throughput.
- **Physical private link:** keep an ordinary kernel UDP run as the
  control, and verify multicast delivery to both receivers at low rate
  before saturating one queue or changing queue placement. Match the
  MTU, sender pacing, payload entropy, reply path, queue and CPU budgets,
  including CPUs dedicated to polling.
- **Durable Raft:** repeat TCP, kernel multicast, and each viable backend
  at equal offers and storage settings. Compare leader admission,
  durable and commit indexes, slowest apply, drain, physical sender
  bytes, per-thread CPU, WAL sync, and loss and repair. Require a gain
  in durable goodput or a measured CPU/loss reduction at the same
  goodput before adding a second data path.

Chicago's DPDK test proved `net_ice` could initialize the private E810
through VFIO, but the port did not establish carrier. Physical tests
need a working link and Vultr confirmation before rebinding again.

References: [Linux AF_XDP](https://docs.kernel.org/networking/af_xdp.html),
[DPDK AF_XDP PMD](https://doc.dpdk.org/guides/nics/af_xdp.html),
[DPDK E810 driver](https://doc.dpdk.org/guides/nics/ice.html).
