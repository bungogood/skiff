use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::str::FromStr;

use clap::{Args, Parser, Subcommand};
use skiff_transport::protocol::MAX_COMMAND_BYTES;

#[derive(Debug, Parser)]
#[command(about = "Skiff static-leader durable multicast benchmark")]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub(crate) command: Command,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    Leader(LeaderArgs),
    Follower(FollowerArgs),
    Election(ElectionArgs),
}

#[derive(Debug, Args)]
pub(crate) struct CommonArgs {
    #[arg(long)]
    pub(crate) group: Ipv4Addr,
    #[arg(long)]
    pub(crate) interface: Ipv4Addr,
    #[arg(long, default_value_t = 9400)]
    pub(crate) port: u16,
    #[arg(long)]
    pub(crate) data_dir: PathBuf,
    #[arg(long, default_value_t = 64)]
    pub(crate) batch: usize,
    #[arg(long, default_value_t = 8 * 1024 * 1024)]
    pub(crate) socket_buffer: usize,
    #[arg(long, default_value_t = 512)]
    pub(crate) wal_group_entries: usize,
    #[arg(long, default_value_t = 64)]
    pub(crate) wal_queue: usize,
    #[arg(long)]
    pub(crate) cpu: Option<usize>,
    #[arg(long)]
    pub(crate) wal_cpu: Option<usize>,
}

#[derive(Debug, Args)]
pub(crate) struct LeaderArgs {
    #[command(flatten)]
    pub(crate) common: CommonArgs,
    #[arg(long, default_value = "0.0.0.0:9401")]
    pub(crate) ack_bind: SocketAddr,
    #[arg(long)]
    pub(crate) send_bind: SocketAddr,
    #[arg(long, default_value_t = 10.0)]
    pub(crate) duration: f64,
    #[arg(long, default_value_t = 950.0)]
    pub(crate) wire_mbps: f64,
    #[arg(long, default_value_t = MAX_COMMAND_BYTES)]
    pub(crate) command_bytes: usize,
    #[arg(long, default_value_t = 1)]
    pub(crate) node_id: u32,
    #[arg(long, default_value_t = 16)]
    pub(crate) pacing_batch: usize,
    #[arg(long, default_value_t = 2000)]
    pub(crate) pacing_resync_us: u64,
    #[arg(long, default_value_t = 2)]
    pub(crate) follower_id: u32,
    #[arg(long)]
    pub(crate) follower_ip: Ipv4Addr,
    #[arg(long)]
    pub(crate) second_follower_id: Option<u32>,
    #[arg(long)]
    pub(crate) second_follower_ip: Option<Ipv4Addr>,
}

#[derive(Debug, Args)]
pub(crate) struct FollowerArgs {
    #[command(flatten)]
    pub(crate) common: CommonArgs,
    #[arg(long)]
    pub(crate) ack_target: SocketAddr,
    #[arg(long, default_value_t = 2)]
    pub(crate) node_id: u32,
    #[arg(long, default_value_t = 1)]
    pub(crate) leader_id: u32,
    #[arg(long)]
    pub(crate) leader_source: SocketAddrV4,
    #[arg(long, default_value_t = 2000)]
    pub(crate) idle_timeout_ms: u64,
    #[arg(long, default_value_t = 7000)]
    pub(crate) wal_max_delay_us: u64,
    #[arg(long, default_value_t = 65536)]
    pub(crate) reorder_entries: usize,
    #[arg(long, default_value_t = 2 * 1024 * 1024 * 1024)]
    pub(crate) max_log_bytes: usize,
    #[arg(long, default_value_t = 2_000_000)]
    pub(crate) max_log_entries: u64,
    #[arg(long, default_value_t = 500)]
    pub(crate) repair_request_interval_us: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct PeerArg {
    pub(crate) id: u32,
    pub(crate) address: SocketAddr,
}

impl FromStr for PeerArg {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (id, address) = value
            .split_once('@')
            .ok_or_else(|| "peer must use ID@IP:PORT".to_owned())?;
        Ok(Self {
            id: id.parse().map_err(|_| "peer ID is invalid".to_owned())?,
            address: address
                .parse()
                .map_err(|_| "peer address is invalid".to_owned())?,
        })
    }
}

#[derive(Debug, Args)]
pub(crate) struct ElectionArgs {
    #[arg(long)]
    pub(crate) node_id: u32,
    #[arg(long)]
    pub(crate) bind: SocketAddr,
    #[arg(long = "peer", required = true)]
    pub(crate) peers: Vec<PeerArg>,
    #[arg(long)]
    pub(crate) data_dir: PathBuf,
    #[arg(long, default_value_t = 10.0)]
    pub(crate) duration: f64,
    #[arg(long, default_value_t = 300)]
    pub(crate) election_min_ms: u64,
    #[arg(long, default_value_t = 600)]
    pub(crate) election_max_ms: u64,
    #[arg(long, default_value_t = 100)]
    pub(crate) heartbeat_ms: u64,
    #[arg(long)]
    pub(crate) cpu: Option<usize>,
}

pub(crate) fn validate_common(args: &CommonArgs) -> Result<(), Box<dyn std::error::Error>> {
    if !args.group.is_multicast() {
        return Err("group must be an IPv4 multicast address".into());
    }
    if !(1..=1024).contains(&args.batch)
        || !(1..=65_536).contains(&args.wal_group_entries)
        || !(1..=4096).contains(&args.wal_queue)
        || args.socket_buffer == 0
        || args.socket_buffer > 1 << 30
    {
        return Err("batch, queue, and socket sizes must be positive and bounded".into());
    }
    Ok(())
}
