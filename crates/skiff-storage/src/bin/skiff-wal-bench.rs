use std::path::PathBuf;
use std::time::Instant;

use clap::Parser;
use skiff_core::Entry;
use skiff_storage::{Config, DEFAULT_SEGMENT_BYTES, SegmentedWal};
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(about = "Benchmark the production segmented Skiff WAL")]
struct Args {
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, default_value_t = 2 * DEFAULT_SEGMENT_BYTES)]
    payload_bytes: u64,
    #[arg(long, default_value_t = 1424)]
    entry_bytes: usize,
    #[arg(long, default_value_t = 512)]
    group_entries: usize,
    #[arg(long, default_value_t = DEFAULT_SEGMENT_BYTES)]
    segment_bytes: u64,
}

#[allow(clippy::cast_precision_loss)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_target(false)
        .compact()
        .init();
    let args = Args::parse();
    if args.payload_bytes == 0 || args.entry_bytes == 0 || args.group_entries == 0 {
        return Err("payload, entry, and group sizes must be positive".into());
    }

    let open_started = Instant::now();
    let (mut wal, recovered) = SegmentedWal::open(
        &args.data_dir,
        Config {
            segment_bytes: args.segment_bytes,
            prepare_at_percent: 75,
        },
    )?;
    let open_elapsed = open_started.elapsed();
    if !recovered.is_empty() {
        return Err("benchmark data directory must contain an empty WAL".into());
    }
    info!(open_ms = open_elapsed.as_secs_f64() * 1_000.0, "WAL opened");

    let command = vec![0x5a; args.entry_bytes];
    let started = Instant::now();
    let mut next_index = 1_u64;
    let mut payload_written = 0_u64;
    let mut requested_syncs = 0_u64;

    while payload_written < args.payload_bytes {
        let remaining_entries =
            (args.payload_bytes - payload_written).div_ceil(args.entry_bytes as u64);
        let count = args
            .group_entries
            .min(usize::try_from(remaining_entries).unwrap_or(usize::MAX));
        let entries: Vec<_> = (0..count)
            .map(|offset| Entry {
                index: next_index + offset as u64,
                term: 1,
                command: command.clone(),
            })
            .collect();
        wal.append_batch(&entries)?;
        wal.sync()?;
        requested_syncs += 1;
        next_index += count as u64;
        payload_written = payload_written.saturating_add(count as u64 * args.entry_bytes as u64);
    }

    let elapsed = started.elapsed();
    let stats = wal.stats();
    let payload_mbps = payload_written as f64 * 8.0 / elapsed.as_secs_f64() / 1_000_000.0;
    let wal_mbps = stats.appended_bytes as f64 * 8.0 / elapsed.as_secs_f64() / 1_000_000.0;
    let fdatasync_mean_us = stats.fdatasync_total_ns as f64 / stats.fdatasyncs as f64 / 1_000.0;
    println!(
        "wal_bench payload_bytes={payload_written} wal_bytes={} entries={} requested_syncs={requested_syncs} checkpoints={} fdatasyncs={} rotations={} segment_bytes={} elapsed_s={:.6} payload_mbps={payload_mbps:.3} wal_mbps={wal_mbps:.3} fdatasync_mean_us={fdatasync_mean_us:.3} fdatasync_max_us={:.3} rotation_max_ms={:.3} open_ms={:.3}",
        stats.appended_bytes,
        stats.appended_entries,
        stats.syncs,
        stats.fdatasyncs,
        stats.rotations,
        args.segment_bytes,
        elapsed.as_secs_f64(),
        stats.fdatasync_max_ns as f64 / 1_000.0,
        stats.rotation_max_ns as f64 / 1_000_000.0,
        open_elapsed.as_secs_f64() * 1_000.0,
    );
    Ok(())
}
