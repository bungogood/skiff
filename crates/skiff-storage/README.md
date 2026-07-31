# skiff-storage

`skiff-storage` provides the production segmented write-ahead log and portable
in-memory storage used by deterministic tests.

The default segment size is 1 GiB. Linux uses `posix_fallocate` so both the
active segment and prepared successor reserve physical blocks rather than
depending on sparse file growth. The next segment starts preallocation at 75%
of active-segment capacity.

Records contain a bounded length, log index, term, command, CRC32C, and commit
marker. Two checksummed header generations record the durable contiguous index
and byte offset. `sync()` first makes record bytes durable, then writes and
synchronizes the alternate generation. Recovery ignores bytes beyond the newest
valid durable offset and rejects corruption within it.

## Benchmark

```sh
cargo run --release -p skiff-storage --bin skiff-wal-bench -- \
  --data-dir /path/on/nvme/skiff-wal-test \
  --payload-bytes 1300000000 \
  --entry-bytes 1424 \
  --group-entries 512
```

The benchmark requires a new or empty data directory. Remove its files manually
after collecting results.

## RK1 Result

On `tpn2` with the Crucial P310 NVMe, a 1.3 GB payload crossed one 1 GiB segment
boundary and recovered successfully across both physically allocated segments:

```text
payload throughput: 1,084.012 Mbps
encoded WAL throughput: 1,126.641 Mbps
entries: 912,922
requested sync groups: 1,784
checkpoints including rollover: 1,785
fdatasync calls: 3,571
rotations: 1
mean fdatasync: 1,631.885 us
maximum fdatasync: 6,466.414 us
maximum complete rotation: 7.208 ms
initial 1 GiB preallocation/open: 64.816 ms
```

This is a local WAL throughput result, not a Raft commit benchmark. It does show
that 1 GiB segmentation, two-phase durable checkpoints, and ahead-of-time
preallocation exceed the required storage rate while substantially reducing the
maximum flush latency observed in the earlier growing-file experiment.
