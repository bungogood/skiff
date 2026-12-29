# Snapshot design

A snapshot replaces the committed, applied log prefix through one
`LogPosition { index, term }`. Restoring its image and applying the same
committed suffix must give the same state and replies as full replay.

Without `[snapshot_transfer]`, local checkpoints retain the full WAL. With
transfer configured on every voter, a local checkpoint reclaims whole WAL
segments and a follower can install an image when it falls behind that boundary.
A voter with a compacted log must reopen with transfer configured.

## Storage: select the image and WAL together

The WAL writer is the only publisher. A background worker stages an
immutable image; staging alone changes neither WAL recovery nor quorum
progress. Publish one durable root selecting the image and WAL segment
range. Keep the current per-segment append checkpoints and the independent
term/vote file. Ordinary append groups never rewrite the root.

When compaction is enabled, local publication retains the segment straddling
the boundary and the later suffix without copying it.
A remote install keeps the local suffix only if the boundary entry
matches. Otherwise it stages an empty segment starting after the snapshot
in a fresh WAL range. It cannot discard known committed entries. In both
cases the new image and selected WAL must already be durable before the
writer publishes the root.

Recovery selects one root before opening the image or its suffix. If it
selects the new root, a missing selected file is an error, even if files
from a previous root remain. Keep old files until selection is durable
and their users have released them. A failed directory sync after root
rename stops the voter without acknowledging or reclaiming; the next
open resolves which root survived.

## Core: one boundary for all log access

Keep the snapshot boundary distinct from the hot-cache base. At the
boundary the term is available but there is no entry body. Below it the
log is compacted; above the tail an entry is not yet present. An unreadable
entry inside the retained interval is a storage failure. Append and repair
must classify these cases before doing a historical or byte-window read.

On recovery, seed the apply and commit frontiers at the restored
boundary, including when the retained suffix is empty. The boundary
counts as the last log entry for an election on a snapshot-only voter.
Local compaction gives no peer additional match credit. Retain the
current-term commit gate for later entries. Replay and repair use the
ordinary path above the boundary. Archived replay yields between batches.

## Follower recovery: offer, stage, install, probe

When a validated retry needs a purged entry, send the follower a directed
offer. A dedicated, bounded TCP stream transfers one immutable image to
that voter; the data path does not carry snapshot chunks in append frames.
The sender checks the requester's configured IP, voter ID, and active offer.
The receiver checks the offered position, application, membership, cluster
frame budget, and stream length and checksum before decoding.

Decode into detached application state off the reactor. At installation,
recheck the leader, term, transfer, and progress. Serialize durable
publication with WAL writes, then swap in the prepared application
state and reset obsolete receive and repair state. Release the old state
off the reactor. The leader probes at the offered boundary using ordinary
AppendEntries and counts only a durable matching reply. Transferring or
staging bytes cannot advance peer match.

The initial online install profile uses a dedicated TCP stream on a trusted
private network with configured endpoints. Restrict it to plain UDP unicast
or plain TCP Raft deployments. Plain multicast's wildcard receive socket
cannot distinguish group delivery, and the bulk stream does not yet share
the encrypted profiles' peer authentication.

Configure a separate TCP listener on every voter and set `snapshot_address`
on every `[[peers]]` entry. Use `Voter::start_with_snapshots`.

```toml
[snapshot_transfer]
bind = "127.0.0.1:9501"
max_bytes = 67108864

[[peers]]
id = 2
address = "127.0.0.1:9402"
snapshot_address = "127.0.0.1:9502"
```

The proof boundary is a logical log prefix represented by the image
and exact retained entries. State equality is the application contract,
not evidence of identical command histories.
