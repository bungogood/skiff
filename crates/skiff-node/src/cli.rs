use std::path::PathBuf;

use clap::{CommandFactory, Parser, error::ErrorKind};

use crate::config::NodeConfig;
use crate::disk;
use crate::payload::{BlockApplication, SinglePacker};
use crate::telemetry::Telemetry;

#[derive(Parser)]
#[command(about = "Run one Skiff consensus node")]
struct Cli {
    /// Path to the node's TOML configuration.
    #[arg(short, long, value_name = "FILE", default_value = "skiff.toml")]
    config: PathBuf,
}

/// Run the standalone `skiff-node` binary.
///
/// # Errors
///
/// Returns an error when node initialization or execution fails.
pub fn run_cli() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let config = NodeConfig::from_toml_file(&cli.config)
        .unwrap_or_else(|err| Cli::command().error(ErrorKind::ValueValidation, err).exit());
    let duration = config.run_duration();
    let telemetry = Telemetry::from_env(config.node_id, config.transport.label())?;
    let mut runtime = disk::open(
        &config,
        BlockApplication::default(),
        config.data_dir.join("payload-v1"),
        telemetry.clone(),
    )
    .map_err(|error| -> Box<dyn std::error::Error> { error })?;
    let mut packer = SinglePacker::new();
    let proposals = config
        .proposals
        .iter()
        .map(|command| packer.pack(command.as_bytes()))
        .collect();
    let run_result = runtime.run(duration, proposals);
    runtime.observe_metrics();
    let (applied_commands, applied_command_bytes) = runtime.application().applied_totals();
    println!(
        "node_id={} role={:?} term={} commit_index={} applied_index={} applied_commands={applied_commands} applied_command_bytes={applied_command_bytes} storage=disk complete={}",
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
