mod config;
mod payload;
mod runtime;
mod telemetry;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use clap::{CommandFactory, Parser, error::ErrorKind};
use config::{MulticastRepair, NodeConfig, StorageMode, Transport, UdpPaceSchedule};
use payload::BlockApplication;
use runtime::{
    LabPersistence, Persistence, Runtime, RuntimeConfig, RuntimeError, TransportProfile, Writer,
    WriterLimits,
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
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = NodeConfig::load(&Cli::parse().config)
        .unwrap_or_else(|err| Cli::command().error(ErrorKind::ValueValidation, err).exit());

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
                    queue_entries: config.performance.wal_queue_entries,
                    group_entries: config.performance.wal_group_entries,
                    queue_bytes: config.performance.wal_queue_bytes.get(),
                    group_bytes: config.performance.wal_group_bytes.get(),
                    prepare_ahead: config.performance.wal_prepare_ahead,
                    batch_submissions: config.performance.wal_batch_submissions,
                },
                Duration::from_micros(config.performance.wal_group_delay_us),
            )?;
            run_node(config, peers, profile, transport, node, writer)
        }
        StorageMode::Memory | StorageMode::None => {
            let node = Node::new(config.node_id, peers.keys().copied()).expect("validated voters");
            let lab = match config.storage {
                StorageMode::Memory => LabPersistence::Memory(MemoryStorage::default()),
                _ => LabPersistence::None,
            };
            run_node(config, peers, profile, transport, node, lab)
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
) -> Result<(), Box<dyn std::error::Error>> {
    let mut node = node
        .with_replication_window(config.performance.replication_window)
        .with_replication_window_bytes(config.performance.replication_window_bytes)
        .with_uncommitted_bytes(config.performance.uncommitted_bytes);
    node = match config.multicast_repair() {
        MulticastRepair::Periodic => node,
        MulticastRepair::Selective => node.with_multicast_selective_repair(false),
        MulticastRepair::SelectiveDirected => node.with_multicast_selective_repair(true),
        MulticastRepair::SelectiveRecovery => node.with_multicast_recovery_hold(),
    };
    let tcp_repair = open_tcp_repair(&config, peers.values().copied())?;
    if tcp_repair.is_some() {
        node = node.with_multicast_tcp_recovery();
    }
    let profile_name = tcp_repair
        .as_ref()
        .map_or(profile.as_str(), |_| "udp-multicast-tcp");
    let storage_mode = config.storage.as_str();
    let telemetry = Telemetry::from_env(config.node_id, profile_name, storage_mode)?;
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
    if let Some(tcp_repair) = tcp_repair {
        runtime = runtime.with_tcp_repair(tcp_repair);
    }
    if let Some(rate) = config.performance.udp_pace_mbps {
        runtime = runtime.with_udp_pacing(
            rate,
            config.performance.udp_pace_schedule == UdpPaceSchedule::CatchUp,
        );
    }
    if let Transport::UdpMulticast {
        repair: Some(repair),
        ..
    } = config.transport
    {
        let sources = config
            .peers
            .iter()
            .filter_map(|peer| peer.repair_address.map(|address| (address.into(), peer.id)))
            .collect();
        runtime = runtime.with_repair_group(repair.group.into(), sources);
    }
    let duration = config.run_duration();
    let proposals = payload::pack(
        config.proposals.into_iter().map(Bytes::from),
        config.performance.append_frame_bytes - APPEND_OVERHEAD_BYTES,
    )?;
    let run_result = runtime.run(duration, proposals);
    runtime.observe_metrics();
    finish_run(run_result, &telemetry)?;

    let (applied_commands, applied_command_bytes) = runtime.application().applied_totals();
    println!(
        "node_id={} role={:?} term={} commit_index={} applied_index={} applied_commands={applied_commands} applied_command_bytes={applied_command_bytes} storage={storage_mode}",
        runtime.node().id(),
        runtime.node().role(),
        runtime.node().hard_state().current_term,
        runtime.node().commit_index(),
        runtime.application().applied_index(),
    );
    Ok(())
}

fn finish_run(
    run_result: Result<(), RuntimeError>,
    telemetry: &Telemetry,
) -> Result<(), Box<dyn std::error::Error>> {
    let telemetry_result = telemetry.finish(run_result.is_ok());
    match (run_result, telemetry_result) {
        (Err(run), Err(telemetry)) => Err(std::io::Error::other(format!(
            "{run}; telemetry shutdown also failed: {telemetry}"
        ))
        .into()),
        (Err(run), Ok(())) => Err(run.into()),
        (Ok(()), Err(telemetry)) => Err(std::io::Error::other(telemetry).into()),
        (Ok(()), Ok(())) => Ok(()),
    }
}

fn open_tcp_repair(
    config: &NodeConfig,
    peers: impl IntoIterator<Item = SocketAddr>,
) -> Result<Option<TcpTransport>, skiff_transport::Error> {
    if let Transport::UdpMulticastTcp { interface, .. } = config.transport {
        TcpTransport::bind((interface, config.bind.port()).into(), peers).map(Some)
    } else {
        Ok(None)
    }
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
        Transport::UdpMulticast {
            group, interface, ..
        }
        | Transport::UdpMulticastTcp { group, interface } => {
            let mut transport = UdpTransport::bind_multicast_v4(config.bind, group, interface)?;
            if let Transport::UdpMulticast {
                repair: Some(repair),
                ..
            } = config.transport
            {
                transport = transport.with_repair_multicast(repair.group, repair.interface)?;
            }
            (
                TransportProfile::UdpMulticast {
                    group: group.into(),
                },
                transport,
            )
        }
    };
    if let Some(bytes) = config.performance.udp_socket_buffer_bytes {
        transport.set_buffer_sizes(bytes.get())?;
    }
    Ok((profile, Box::new(transport)))
}
