mod config;
mod payload;
mod runtime;
mod saturation;
mod telemetry;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use clap::{CommandFactory, Parser, error::ErrorKind};
use config::{NodeConfig, StorageMode, Transport};
use payload::BlockApplication;
use runtime::{
    LabPersistence, Persistence, Runtime, RuntimeConfig, TransportProfile, Writer, WriterLimits,
};
use skiff_core::{Node, NodeId};
use skiff_storage::{Config, FileStorage, MemoryStorage};
use skiff_transport::protocol::APPEND_OVERHEAD_BYTES;
use skiff_transport::{DatagramTransport, TcpTransport, UdpTransport};
use telemetry::Telemetry;

#[derive(Parser)]
#[command(about = "Run one Skiff consensus node")]
struct Cli {
    /// Path to the node's TOML configuration.
    #[arg(short, long, value_name = "FILE", default_value = "skiff.toml")]
    config: PathBuf,
    /// Offer a sustained synthetic backlog for this many seconds after becoming leader.
    #[arg(long, requires = "command_bytes")]
    saturate_seconds: Option<std::num::NonZeroU32>,
    /// Original bytes per synthetic user command.
    #[arg(long, requires = "saturate_seconds")]
    command_bytes: Option<std::num::NonZeroUsize>,
    /// Report local applied bytes periodically, without requiring an OTLP collector.
    #[arg(long)]
    benchmark_progress: bool,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let config = NodeConfig::load(&cli.config)
        .unwrap_or_else(|err| Cli::command().error(ErrorKind::ValueValidation, err).exit());
    if (cli.saturate_seconds.is_some() || cli.benchmark_progress)
        && (config.storage != StorageMode::Disk
            || !config.proposals.is_empty()
            || config.run_duration().is_none()
            || config.peers.len() != 2)
    {
        return Err(
            "benchmark mode requires three disk voters, a run duration and no configured proposals"
                .into(),
        );
    }

    let peers = config
        .peers
        .iter()
        .map(|peer| (peer.id, peer.address))
        .collect::<BTreeMap<_, _>>();
    let (profile, transport) = open_transport(&config, peers.values().copied())?;
    match config.storage {
        StorageMode::Disk => {
            let data_dir = config.data_dir.as_ref().expect("validated disk data_dir");
            let storage = FileStorage::open(data_dir.join("payload-v1"), Config::default())?;
            let node = storage.recover_node(config.node_id, peers.keys().copied())?;
            let writer = Writer::spawn(
                storage,
                WriterLimits {
                    queue_bytes: config.performance.wal_queue_bytes.get(),
                    group_bytes: config.performance.wal_group_bytes.get(),
                },
                Duration::from_micros(config.performance.wal_group_delay_us),
            )?;
            run_node(config, peers, profile, transport, node, writer, &cli)
        }
        StorageMode::Memory | StorageMode::None => {
            let node = Node::new(config.node_id, peers.keys().copied()).expect("validated voters");
            let lab = match config.storage {
                StorageMode::Memory => LabPersistence::Memory(MemoryStorage::default()),
                _ => LabPersistence::None,
            };
            run_node(config, peers, profile, transport, node, lab, &cli)
        }
    }
}

fn run_node(
    config: NodeConfig,
    peers: BTreeMap<NodeId, SocketAddr>,
    profile: TransportProfile,
    transport: Box<dyn DatagramTransport>,
    node: Node,
    storage: impl Persistence,
    cli: &Cli,
) -> Result<(), Box<dyn std::error::Error>> {
    if (cli.saturate_seconds.is_some() || cli.benchmark_progress) && node.last_log_index() != 0 {
        return Err("benchmark mode requires a fresh WAL".into());
    }
    let node = node
        .with_replication_window(config.performance.replication_window)
        .with_replication_window_bytes(config.performance.replication_window_bytes)
        .with_uncommitted_bytes(config.performance.uncommitted_bytes);
    let storage_mode = config.storage.as_str();
    let telemetry = Telemetry::from_env(config.node_id, profile.as_str(), storage_mode)?;
    let (election_min, election_max) = config.election_timeout_range();
    let mut runtime = Runtime::with_application(
        node,
        transport,
        storage,
        peers,
        RuntimeConfig {
            election_timeout: (election_min, election_max),
            heartbeat_interval: config.heartbeat_interval(),
            transport_profile: profile,
            replicate_before_sync: config.performance.replicate_before_sync,
            append_frame_bytes: config.performance.append_frame_bytes,
        },
        telemetry.clone(),
        BlockApplication::default(),
    )?;
    if let Some(rate) = config.performance.udp_pace_mbps {
        runtime = runtime.with_udp_pacing(rate);
    }
    let duration = config.run_duration();
    let max_payload = config.performance.append_frame_bytes - APPEND_OVERHEAD_BYTES;
    let run_result = if let Some(seconds) = cli.saturate_seconds {
        let offer = Duration::from_secs(u64::from(seconds.get()));
        if duration.is_some_and(|duration| offer >= duration) {
            return Err("run duration must allow time for election, offer and drain".into());
        }
        let input = saturation::Backlog::new(
            offer,
            cli.command_bytes.expect("required with saturation").get(),
            max_payload,
        )?;
        runtime.run_input(duration, input, true)
    } else if cli.benchmark_progress {
        runtime.run_input(duration, std::iter::empty(), true)
    } else {
        let proposals = payload::pack(config.proposals.into_iter().map(Bytes::from), max_payload)?;
        runtime.run(duration, proposals)
    };
    runtime.observe_metrics();
    let (applied_commands, applied_command_bytes) = runtime.application().applied_totals();
    println!(
        "node_id={} role={:?} term={} commit_index={} applied_index={} applied_commands={applied_commands} applied_command_bytes={applied_command_bytes} storage={storage_mode} complete={}",
        runtime.node().id(),
        runtime.node().role(),
        runtime.node().hard_state().current_term,
        runtime.node().commit_index(),
        runtime.application().applied_index(),
        run_result.is_ok(),
    );
    if let Err(error) = telemetry.finish(run_result.is_ok()) {
        eprintln!("telemetry shutdown failed: {error}");
    }
    run_result.map_err(Into::into)
}

fn open_transport(
    config: &NodeConfig,
    peers: impl IntoIterator<Item = SocketAddr>,
) -> Result<(TransportProfile, Box<dyn DatagramTransport>), skiff_transport::Error> {
    let (profile, transport) = match config.transport {
        Transport::Tcp {} => {
            return Ok((
                TransportProfile::Tcp,
                Box::new(TcpTransport::bind(config.bind, peers)?),
            ));
        }
        Transport::UdpUnicast {} => (
            TransportProfile::UdpUnicast,
            UdpTransport::bind(config.bind)?,
        ),
        Transport::UdpMulticast { group, interface } => (
            TransportProfile::UdpMulticast {
                group: group.into(),
            },
            UdpTransport::bind_multicast_v4(config.bind, group, interface)?,
        ),
    };
    if let Some(bytes) = config.performance.udp_socket_buffer_bytes {
        transport.set_buffer_sizes(bytes.get())?;
    }
    Ok((profile, Box::new(transport)))
}
