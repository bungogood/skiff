# skiff-storage

`skiff-storage` provides the production segmented write-ahead log and portable
in-memory storage used by deterministic tests.

`Storage` is the node-facing interface. `FileStorage` combines durable hard
state with the segmented WAL, while `MemoryStorage` provides the same recovery,
persistence, synchronization, and indexed-read interface for tests. A
durable truncation intent makes suffix replacement restartable.

The default segment size is 1 GiB. Linux uses `posix_fallocate` so both the
active segment and prepared successor reserve physical blocks rather than
depending on sparse file growth. The next segment starts preallocation at 75%
of active-segment capacity.

Records contain a bounded length, log index, term, command, and CRC32C. One sync
publishes the records and an alternating header that identifies the durable
prefix and binds the appended batch. Recovery validates the candidate; an
incomplete new batch can fall back to the previous verified checkpoint. This
assumes bytes from successful syncs survive.

The storage manifest binds a voter directory to its voter, peer, and
application IDs. The WAL, hard state, and snapshot stager share one exclusive
directory lock. `wal.root` selects the WAL segment range and an optional
snapshot image. Staging an image does not change recovery. The WAL writer
can select it with full retention, compact through a matching anchor, or
replace a divergent suffix with a new empty segment. It reclaims old files
only after the new root is durable. Recovery checks the selected image and
segments and exposes only the retained suffix. This adds no sync to ordinary
WAL groups. A rollback of all storage files together is outside this check.
