mod config;
mod runtime;
mod telemetry;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use clap::{CommandFactory, Parser, error::ErrorKind};
use config::{NodeConfig, Transport};
use runtime::{Runtime, RuntimeConfig, TransportProfile, Writer};
use skiff_core::Node;
use skiff_storage::{Config, FileStorage, Storage};
use skiff_transport::UdpTransport;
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
    let (profile, transport) = match config.transport {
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
    let storage = FileStorage::open(&config.data_dir, Config::default())?;
    let recovered = Storage::recovered_state(&storage);
    let node = Node::recover(config.node_id, peers.keys().copied(), recovered)?
        .with_replication_window(config.performance.replication_window);
    let telemetry = Telemetry::from_env(config.node_id, profile.as_str())?;
    let (election_min, election_max) = config.election_timeout_range();
    let mut runtime = Runtime::new(
        node,
        transport,
        Writer::spawn(
            storage,
            config.performance.wal_queue_entries,
            config.performance.wal_group_entries,
            Duration::from_micros(config.performance.wal_group_delay_us),
        )?,
        peers,
        RuntimeConfig {
            election_timeout: (election_min, election_max),
            heartbeat_interval: config.heartbeat_interval(),
            transport_profile: profile,
            replicate_before_sync: config.performance.replicate_before_sync,
            append_receipts: config.performance.append_receipts,
        },
        telemetry.clone(),
    )?;
    let proposals = config
        .proposals
        .iter()
        .map(|proposal| Bytes::copy_from_slice(proposal.as_bytes()))
        .collect();
    let run_result = runtime.run(config.run_duration(), proposals);
    let telemetry_result = telemetry.finish(run_result.is_ok());
    match (run_result, telemetry_result) {
        (Err(run), Err(telemetry)) => {
            return Err(std::io::Error::other(format!(
                "{run}; telemetry shutdown also failed: {telemetry}"
            ))
            .into());
        }
        (Err(run), Ok(())) => return Err(run.into()),
        (Ok(()), Err(telemetry)) => return Err(std::io::Error::other(telemetry).into()),
        (Ok(()), Ok(())) => {}
    }

    println!(
        "node_id={} role={:?} term={} commit_index={} applied_index={}",
        runtime.node().id(),
        runtime.node().role(),
        runtime.node().hard_state().current_term,
        runtime.node().commit_index(),
        runtime.application().applied_index(),
    );
    Ok(())
}
