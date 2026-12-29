//! Embed a disk-backed Skiff voter in a Rust application.
//!
//! Start a [`Voter`] with the same deterministic [`StateMachine`] on
//! every peer. The application owns its command encoding and reply type;
//! Skiff owns replication and the WAL. Use a [`Client`] for blocking local
//! submissions and measure application latency at that boundary.
//! To enable local checkpoints, implement [`SnapshotStateMachine`] and use
//! [`Voter::start_with_snapshots`].
//!
//! ```no_run
//! use skiff_node::{NodeConfig, StateMachine, Voter, VoterError};
//! use std::io;
//! use std::time::Duration;
//!
//! struct Counter;
//! impl StateMachine for Counter {
//!     type State = u64;
//!     type Reply = Option<u64>;
//!
//!     fn apply(&mut self, count: &mut u64, command: &[u8]) -> io::Result<Self::Reply> {
//!         if command != b"increment" {
//!             return Ok(None); // deterministic application rejection
//!         }
//!         *count += 1;
//!         Ok(Some(*count))
//!     }
//! }
//!
//! fn run() -> Result<(), VoterError> {
//!     let config = NodeConfig::from_toml_file("node.toml")?;
//!     // Provision once for a new voter. On restart, call only `start`.
//!     Voter::bootstrap(&config, "counter-v1")?;
//!     let (voter, mut client) = Voter::start(config, "counter-v1", Counter, 0)?;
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
mod snapshot;
mod telemetry;

pub use config::NodeConfig;
pub use service::{Client, ClientError, StateMachine, Voter, VoterError};
pub use skiff_core::{LogPosition, NodeId};
pub use snapshot::{SnapshotClient, SnapshotStateMachine, SnapshotTicket, SnapshotWriter};
