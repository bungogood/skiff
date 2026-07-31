mod cli;
mod election;
mod follower;
mod leader;
mod pacing;
mod platform;
mod sockets;
mod storage;
mod telemetry;

use clap::Parser;
use cli::{Cli, Command};
use tracing_subscriber::EnvFilter;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_target(false)
        .compact()
        .init();
    match Cli::parse().command {
        Command::Leader(args) => leader::run(&args),
        Command::Follower(args) => follower::run(&args),
        Command::Election(args) => election::run(&args),
    }
}
