mod cli;
mod runtime;
mod telemetry;

use std::collections::BTreeMap;

use bytes::Bytes;
use clap::Parser;
use cli::{Cli, TransportArg};
use runtime::{Runtime, RuntimeConfig, TransportProfile};
use skiff_core::Node;
use skiff_storage::{Config, FileStorage, Storage};
use skiff_transport::UdpTransport;
use telemetry::Telemetry;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Cli::parse().load()?;

    let peers = config
        .peers
        .iter()
        .map(|peer| (peer.id, peer.address))
        .collect::<BTreeMap<_, _>>();
    let storage = FileStorage::open(&config.data_dir, Config::default())?;
    let recovered = Storage::recovered_state(&storage);
    let node = Node::recover(config.node_id, peers.keys().copied(), recovered)?;
    let profile = match config.transport {
        TransportArg::UdpUnicast => TransportProfile::UdpUnicast,
        TransportArg::UdpMulticast => TransportProfile::UdpMulticast {
            group: config
                .multicast_group
                .expect("validated multicast group")
                .into(),
        },
    };
    let transport = match config.transport {
        TransportArg::UdpUnicast => UdpTransport::bind(config.bind)?,
        TransportArg::UdpMulticast => UdpTransport::bind_multicast_v4(
            config.bind,
            config.multicast_group.expect("validated multicast group"),
            config
                .multicast_interface
                .expect("validated multicast interface"),
        )?,
    };
    let telemetry = Telemetry::from_env(config.node_id, profile.as_str())?;
    let (election_min, election_max) = config.election_timeout_range();
    let mut runtime = Runtime::new(
        node,
        transport,
        storage,
        peers,
        RuntimeConfig {
            election_timeout: (election_min, election_max),
            heartbeat_interval: config.heartbeat_interval(),
            transport_profile: profile,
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
