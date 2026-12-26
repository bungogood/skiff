# Durable capacity benchmarks

Build the node and run three disk voters over loopback TCP:

```sh
cargo build --locked --release -p skiff-node
python3 examples/benchmarks/saturate.py target/release/skiff-node \
    /path/on/test-disk/skiff-saturation --seconds 30 --command-bytes 256
```

Choose a new output directory on the disk you want to measure. The runner
keeps configs, logs, WALs, and `summary.json`; allow at least 3 GiB for the
initial preallocated segments, plus room for WAL growth. Use `--performance`
with a `[performance]` TOML fragment to hold settings constant across runs.

By default the feeder saturates with prepacked pseudorandom commands. For a
fixed offer, add `--offer-bytes-per-second 12000000` (a multiple of the command
width). For a separate compressible workload, add
`--benchmark-corpus repeated-half`: each command repeats its first half, but
both halves count toward user goodput. These are opaque-command controls;
application work, corpus generation, and compression are outside the timed
path.

The runner requires all three voters to apply exactly the offered commands
and bytes. It reports the slowest voter's final-third goodput and the
all-voter goodput including drain. At a fixed offer, a large
`observed_offer_close_lag_seconds` means admission fell behind.
`observed_drain_seconds` includes that lag and ends at the slowest voter's
full-apply sample. Timings use 250 ms progress samples.

For multicast or encrypted comparisons, follow the
[Chicago runbook](../../docs/benchmarks/chicago.md). Use fresh WALs, set
`run_duration_ms` to allow for election, the offer, and drain, start followers
with `--benchmark-progress`, and give the intended leader
`--saturate-seconds 30 --command-bytes 256`. Use synchronized clocks for
cross-host timings.

The old [capacity controller and component probes](https://github.com/bungogood/skiff/blob/6855a1e183f7da3427d428c3bcb1e4f756b828c7/examples/benchmarks/README.md)
are preserved with their original runner contracts and source revisions.
