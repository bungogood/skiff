# Chicago bare-metal runbook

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

Use each historical revision's matching runner and lockfile. The
historical baseline does not have the current fixed-rate CLI. Keep its
saturation comparison separate from matched offers on the current
revision. For encrypted trials, configure distinct voter certificates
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
