//! Closed-loop benchmark of the public Skiff client against a replicated ledger.

use std::io;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use clap::Parser;
use skiff_node::{Client, ClientError, NodeConfig, StateMachine, Voter};

const TIMEOUT: Duration = Duration::from_secs(5);
const INDEX_BYTES: usize = size_of::<u64>();
type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Parser)]
#[command(about = "Measure a replicated ledger using the skiff-node library")]
struct Args {
    #[arg(value_name = "CONFIG", num_args = 3, required = true)]
    configs: Vec<PathBuf>,
    #[arg(long, default_value = "1000")]
    operations: NonZeroUsize,
    /// Size of one ledger operation, including its index.
    #[arg(long, default_value = "256")]
    command_bytes: NonZeroUsize,
    /// Pack this many ledger operations into each replicated command.
    #[arg(long, default_value = "1")]
    operations_per_command: NonZeroUsize,
}

fn main() -> Result<(), Error> {
    let args = Args::parse();
    let operations = args.operations.get();
    let width = args.command_bytes.get();
    if width < INDEX_BYTES {
        return Err("use at least eight command bytes".into());
    }
    let target_bytes = operations.checked_mul(width).ok_or("workload too large")?;
    let per_command = args.operations_per_command.get().min(operations);
    let mut voters = Vec::new();
    let mut result = (|| {
        for path in &args.configs {
            voters.push(start(path, operations, width)?);
        }
        measure(&mut voters, operations, width, per_command, target_bytes)
    })();
    for voter in voters {
        result = result.and(voter.node.shutdown());
    }
    result
}

struct LedgerVoter {
    node: Voter,
    client: Client<()>,
    applied: Arc<AtomicUsize>,
}

fn start(path: &Path, operations: usize, width: usize) -> Result<LedgerVoter, Error> {
    let applied = Arc::new(AtomicUsize::new(0));
    let ledger = Ledger {
        applied: Arc::clone(&applied),
        operations,
        width,
    };
    let config = NodeConfig::from_toml_file(path)?;
    Voter::bootstrap(&config, "bench-ledger-v1")?;
    let (node, client) = Voter::start(config, "bench-ledger-v1", ledger, 0)?;
    Ok(LedgerVoter {
        node,
        client,
        applied,
    })
}

struct Ledger {
    applied: Arc<AtomicUsize>,
    operations: usize,
    width: usize,
}

impl StateMachine for Ledger {
    type State = usize;
    type Reply = ();

    fn apply(&mut self, next: &mut usize, command: &[u8]) -> io::Result<()> {
        // Commit a warm-up marker before timing.
        if command.is_empty() {
            return Ok(());
        }
        let operations = command.chunks_exact(self.width);
        let end = *next + operations.len();
        if !operations.remainder().is_empty() || end > self.operations {
            return Err(invalid_ledger());
        }
        for (expected, operation) in (*next..end).zip(operations) {
            let (prefix, data) = operation.split_at(INDEX_BYTES);
            let index = u64::from_be_bytes(prefix.try_into().expect("fixed index"));
            if index != expected as u64 || !data.iter().all(|&byte| byte == pattern(index)) {
                return Err(invalid_ledger());
            }
        }
        *next = end;
        self.applied.store(end, Ordering::Release);
        Ok(())
    }
}

fn invalid_ledger() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid ledger workload")
}

fn pattern(index: u64) -> u8 {
    index.to_le_bytes()[0]
}

fn leader(voters: &mut [LedgerVoter]) -> Result<usize, Error> {
    let until = Instant::now() + TIMEOUT;
    while Instant::now() < until {
        for (index, voter) in voters.iter_mut().enumerate() {
            match voter.client.execute(b"", Duration::from_millis(200)) {
                Ok(()) => return Ok(index),
                Err(
                    ClientError::NotLeader(_) | ClientError::Busy | ClientError::OutcomeUnknown,
                ) => {}
                Err(error) => return Err(error.into()),
            }
        }
        thread::sleep(Duration::from_millis(20));
    }
    Err("no voter committed the warm-up marker".into())
}

fn measure(
    voters: &mut [LedgerVoter],
    operations: usize,
    width: usize,
    per_command: usize,
    target_bytes: usize,
) -> Result<(), Error> {
    if voters
        .iter()
        .any(|voter| width * per_command > voter.client.max_command_bytes())
    {
        return Err("packed command exceeds a voter's configured byte limit".into());
    }
    let elected = leader(voters)?;
    if voters
        .iter()
        .any(|voter| voter.applied.load(Ordering::Acquire) != 0)
    {
        return Err("use fresh data directories for the benchmark".into());
    }
    let start = Instant::now();
    let mut command = vec![0; width * per_command];
    let mut samples = Vec::with_capacity(operations.div_ceil(per_command));
    let leader = &mut voters[elected].client;
    for first in (0..operations).step_by(per_command) {
        let count = per_command.min(operations - first);
        let payload = &mut command[..count * width];
        for (index, operation) in (first as u64..).zip(payload.chunks_exact_mut(width)) {
            operation[..INDEX_BYTES].copy_from_slice(&index.to_be_bytes());
            operation[INDEX_BYTES..].fill(pattern(index));
        }
        let sent = Instant::now();
        leader.execute(payload, TIMEOUT)?;
        samples.push(sent.elapsed());
    }
    let clients_done = Instant::now();
    while voters
        .iter()
        .any(|voter| voter.applied.load(Ordering::Acquire) != operations)
    {
        if clients_done.elapsed() >= TIMEOUT {
            return Err("not every voter applied the complete workload".into());
        }
        thread::sleep(Duration::from_micros(100));
    }
    let all_done = start.elapsed();
    samples.sort_unstable();
    let percentile = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
    let user_bytes_per_second = target_bytes as u128 * 1_000_000_000 / all_done.as_nanos().max(1);
    println!(
        "verified voters=3 clients=1 operations={operations} commands={} \
         bytes_per_voter={target_bytes} user_bytes_per_second={user_bytes_per_second} \
         client_elapsed={:?} all_applied_elapsed={all_done:?} \
         command_p50={:?} command_p95={:?} command_p99={:?}",
        samples.len(),
        clients_done.duration_since(start),
        percentile(50),
        percentile(95),
        percentile(99)
    );
    Ok(())
}
