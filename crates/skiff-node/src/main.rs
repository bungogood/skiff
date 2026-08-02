mod cli;
mod runtime;
mod telemetry;

use std::collections::BTreeMap;

use bytes::Bytes;
use clap::Parser;
use cli::Cli;
use runtime::Runtime;
use skiff_core::Node;
use skiff_storage::{Config, FileStorage, Storage};
use skiff_transport::UdpTransport;
use telemetry::Telemetry;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    cli.validate()?;

    let peers = cli
        .peers
        .iter()
        .map(|peer| (peer.id, peer.address))
        .collect::<BTreeMap<_, _>>();
    let storage = FileStorage::open(&cli.data_dir, Config::default())?;
    let recovered = Storage::recovered_state(&storage);
    let node = Node::recover(cli.node_id, peers.keys().copied(), recovered)?;
    let transport = UdpTransport::bind(cli.bind)?;
    let telemetry = Telemetry::from_env(cli.node_id)?;
    let (election_min, election_max) = cli.election_timeout_range();
    let mut runtime = Runtime::new(
        node,
        transport,
        storage,
        peers,
        (election_min, election_max),
        cli.heartbeat_interval(),
        telemetry.clone(),
    )?;
    let proposals = cli
        .proposals
        .iter()
        .map(|proposal| Bytes::copy_from_slice(proposal.as_bytes()))
        .collect();
    let run_result = runtime.run(cli.run_duration(), proposals);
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
