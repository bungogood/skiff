# skiff-storage

`skiff-storage` provides the production segmented write-ahead log and portable
in-memory storage used by deterministic tests.

`Storage` is the node-facing interface. `FileStorage` combines durable hard
state with the segmented WAL, while `MemoryStorage` provides the same recovery,
persistence, synchronization, and indexed-read contract. The WAL is currently
append-only, so conflicting durable suffixes are rejected rather than silently
discarded.

The default segment size is 1 GiB. Linux uses `posix_fallocate` so both the
active segment and prepared successor reserve physical blocks rather than
depending on sparse file growth. The next segment starts preallocation at 75%
of active-segment capacity.

Records contain a bounded length, log index, term, command, CRC32C, and commit
marker. Two checksummed header generations record the durable contiguous index
and byte offset. `sync()` first makes record bytes durable, then writes and
synchronizes the alternate generation. Recovery ignores bytes beyond the newest
valid durable offset and rejects corruption within it. A synchronized
`storage.manifest` prevents an initialized node with missing WAL segments from
silently reopening as an empty node.
