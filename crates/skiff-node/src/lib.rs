//! Embed a disk-backed Skiff voter in a Rust application.
//!
//! Start a [`Voter`] with the same deterministic state-machine callback on
//! every peer. The application owns its command encoding and reply type;
//! Skiff owns replication and the WAL. Use a [`Client`] for blocking local
//! submissions and measure application latency at that boundary.
//!
//! ```no_run
//! use skiff_node::{NodeConfig, Voter, VoterError};
//! use std::time::Duration;
//!
//! fn run() -> Result<(), VoterError> {
//!     let config = NodeConfig::from_toml_file("node.toml")?;
//!     // Provision once for a new voter. On restart, call only `start`.
//!     Voter::bootstrap(&config, "counter-v1")?;
//!     let mut count = 0_u64;
//!     let (voter, mut client) = Voter::start(config, "counter-v1", move |command| {
//!         if command != b"increment" {
//!             return Ok(None); // deterministic application rejection
//!         }
//!         count += 1;
//!         Ok(Some(count))
//!     })?;
//!     let result = client.execute(b"increment", Duration::from_secs(1));
//!     println!("{result:?}"); // on NotLeader, send to the indicated voter
//!     voter.shutdown()
//! }
//! ```

mod config;
mod disk;
mod payload;
mod runtime;
mod service;
mod telemetry;

pub use config::NodeConfig;
pub use service::{Client, ClientError, Voter, VoterError};
pub use skiff_core::NodeId;
