# Chicago bare-metal runbook

This runbook records the methodology for the historical transport tests.
Use the runner and binary from the tested revision (`ed55d64` for the last
version of the legacy runner). The current
[application benchmark](../../examples/benchmarks/README.md) uses the public
client API and measures a different workload.

## Preflight audit

| Area | Finding |
| --- | --- |
| Raft core and verification | The deterministic `no_std` core still owns election, commit, and repair decisions. Lean checks extracted transitions; the proof that later leaders retain the exact committed prefix is still open. |
| Runtime | Unicast and multicast now share append-packet rollover. An unpaced outbound queue at capacity can still stop the process, so treat a queue-cap error as an incomplete trial. Preserve pacing and queue settings across comparisons. |
| Storage | Production recovery streams the WAL and retains the tail. The public `Storage::recovered_state` convenience method can still materialize the full log; its file-backed callers in this repo are tests. The cold catch-up regression sends the same first three entries with one history page load instead of four on `42087a8`. |
| Transport | DTLS now refreshes its library clock on each receive turn. The encrypted multicast smoke exercised the real group socket and directed repair. TCP, TLS, and UDP use the same disk/runtime path; XDP and DPDK remain receive-only probes. |
| Benchmarks | The fixed-offer feeder is in the node and uses raw user bytes. The runner checks exact disk-voter apply and distinguishes feeder lag from full-apply drain. CPU and on-interface accounting come from host measurements. |

On the isolated Linux ARM64 VM, DTLS multicast offered 24,000,000 user
bytes in three seconds at a 256-byte command width. All three disk voters
fully applied both runs: clean drain was 0.17 s, and drain after 10,533
induced multicast drops at one voter was 1.18 s. Loopback TCP also
verified exact apply for both command widths at 1.024 MB/s. Repeated
8 MB/s loopback TCP offers on the VM fully drained but fell behind during
the offer. These were preflight checks; the bare-metal host has not been
provisioned.

## Topology

Use a single bare-metal host with three real disk voters and fresh WALs
for each trial. Use loopback for TCP or an isolated on-box bridge and
three network namespaces for multicast. Bind voter ports to those
addresses and leave the namespaces without a public route. Keep public
traffic to SSH and sparse telemetry. On-box multicast measures Linux
software fanout; physical fanout and NIC zero-copy require a separate
test on a private link.

## Comparisons

| Question | Compare |
| --- | --- |
| Durable cleanup baseline | `41a1f0d` versus verified baseline `f620705`, with the saturation runner and the same transport |
| Single-scan recovery | `0718dd7` versus `f620705`, opening identical durable fixtures; report warm and cold cache separately |
| TCP encryption overhead | `tcp` versus `tcp-tls` on the same release |
| UDP encryption overhead | Plain UDP versus `[transport.dtls]` on the same release; compare multicast with multicast and unicast with unicast |

Use each revision's matching runner and lockfile. Keep saturation
comparisons separate from matched offers. For encrypted trials, configure distinct voter certificates
and pins. For DTLS multicast, give only the designated distributor the
group key file. See [transport configuration](../RUST_ARCHITECTURE.md#deployment-profiles).

Record commit, compiler, CPU placement, NVMe and filesystem, MTU, socket
buffers, pacing, WAL groups, replication window and telemetry settings.
Test 32-byte and 256-byte commands separately. Run a saturation trial to
locate the ceiling, then interleave repeated fixed offers at identical
rates on both variants. Start with a rate both can sustain. Run clean
and with a timed multicast drop at one voter; record the rule's actual
drop count and remove it before measuring recovery. Profile separately
from the unprofiled runs.

## Capture for each run

- Save the configs, process logs, and summary. Require exact final
  command and raw user-byte totals at all three voters. Report the
  slowest steady-state voter, all-voter goodput including drain, offer
  close lag, and time from scheduled end to the last full-apply sample.
- Record process CPU and per-thread CPU for the runtime and WAL workers.
  Report CPU-seconds per applied GiB using the workload size once as the
  denominator for the whole cluster.
- Snapshot per-interface byte and packet counters before and after the
  window, and use capture on the private interface if record-level
  accounting is needed. State the counter layer and, on a bridge, report
  sender transmission separately from replicated egress. Skiff's handoff
  counters are encoded Raft frames by traffic class; they exclude actual
  TCP/DTLS records, retransmissions, and link overhead.
- Record encoded WAL record bytes from the `skiff.wal.group.bytes`
  histogram sum, and device writes separately from Linux block stats.
  Preallocated file length is neither of those measurements. Collect
  syncs, WAL history page loads, socket drops, and live/replay/repair
  handoff bytes alongside CPU and goodput.
