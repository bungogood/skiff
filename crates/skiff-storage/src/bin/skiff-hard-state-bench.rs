use std::path::PathBuf;
use std::time::{Duration, Instant};

use clap::Parser;
use skiff_storage::{HardState, HardStateStore};

#[derive(Debug, Parser)]
#[command(about = "Benchmark durable Raft hard-state updates")]
struct Args {
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, default_value_t = 1_000)]
    updates: usize,
}

#[allow(clippy::cast_precision_loss)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if !(1..=100_000).contains(&args.updates) {
        return Err("updates must be between 1 and 100000".into());
    }

    let open_started = Instant::now();
    let mut store = HardStateStore::open(&args.data_dir)?;
    let open_elapsed = open_started.elapsed();
    if store.state() != HardState::default() || store.generation() != 0 {
        return Err("benchmark data directory must contain an empty hard-state store".into());
    }

    let started = Instant::now();
    let mut latencies = Vec::with_capacity(args.updates);
    for update in 1..=args.updates {
        let update_started = Instant::now();
        store.persist(HardState {
            current_term: update as u64,
            voted_for: Some(2),
        })?;
        latencies.push(update_started.elapsed());
    }
    let elapsed = started.elapsed();
    latencies.sort_unstable();
    let total_ns: u128 = latencies.iter().map(Duration::as_nanos).sum();
    let mean_us = total_ns as f64 / args.updates as f64 / 1_000.0;
    let updates_per_second = args.updates as f64 / elapsed.as_secs_f64();
    println!(
        "hard_state_bench updates={} generation={} elapsed_s={:.6} updates_per_s={updates_per_second:.3} mean_us={mean_us:.3} p50_us={:.3} p95_us={:.3} p99_us={:.3} max_us={:.3} open_ms={:.3}",
        args.updates,
        store.generation(),
        elapsed.as_secs_f64(),
        percentile(&latencies, 50).as_secs_f64() * 1_000_000.0,
        percentile(&latencies, 95).as_secs_f64() * 1_000_000.0,
        percentile(&latencies, 99).as_secs_f64() * 1_000_000.0,
        latencies
            .last()
            .expect("positive update count")
            .as_secs_f64()
            * 1_000_000.0,
        open_elapsed.as_secs_f64() * 1_000.0,
    );
    Ok(())
}

fn percentile(samples: &[Duration], percentile: usize) -> Duration {
    let index = (samples.len() * percentile).div_ceil(100).saturating_sub(1);
    samples[index]
}
