//! Run a disk-backed Skiff voter with an application that consumes committed commands.

mod cli;
mod config;
mod payload;
mod runtime;
mod saturation;
mod telemetry;

use std::io;
use std::path::Path;

use bytes::Bytes;
use skiff_core::{Entry, LogIndex};
use skiff_transport::protocol::APPEND_OVERHEAD_BYTES;

use crate::config::NodeConfig;
use crate::runtime::{Application, ContiguousApplication, RuntimeError};

#[doc(hidden)]
pub use cli::run_cli;

/// Run a fresh disk voter for the duration in its TOML configuration.
///
/// `apply` receives configured commands from committed log entries in order.
/// Run the same application on every voter, with a separate data directory
/// for each. This finite-run interface has no client request or snapshot API.
///
/// # Errors
///
/// Returns an error for invalid configuration, a nonempty WAL, runtime
/// failures, or if the application callback rejects a committed command.
pub fn run_commands(
    path: &Path,
    apply: impl FnMut(&[u8]) -> io::Result<()>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut config = NodeConfig::load(path)?;
    let duration = config
        .run_duration()
        .ok_or("an application example requires run_duration_ms")?;
    let max_payload = config.append_frame_bytes() - APPEND_OVERHEAD_BYTES;
    let commands = std::mem::take(&mut config.proposals);
    let proposals = payload::pack(commands.into_iter().map(Bytes::from), max_payload)?;
    let application = CommandApplication {
        contiguous: ContiguousApplication::default(),
        apply,
    };
    let (mut runtime, telemetry) = cli::open_runtime(
        &config,
        application,
        Some("application example requires a fresh WAL"),
    )?;
    let result = runtime.run(Some(duration), proposals);
    runtime.observe_metrics();
    if let Err(error) = telemetry.finish(result.is_ok()) {
        eprintln!("telemetry shutdown failed: {error}");
    }
    result.map_err(Into::into)
}

struct CommandApplication<F> {
    contiguous: ContiguousApplication,
    apply: F,
}

impl<F: FnMut(&[u8]) -> io::Result<()>> Application for CommandApplication<F> {
    type Error = RuntimeError;

    fn accepts(&self, command: &[u8]) -> bool {
        payload::unpack(command).is_ok()
    }

    fn apply(&mut self, entries: &[Entry]) -> Result<LogIndex, Self::Error> {
        let through = self.contiguous.apply(entries)?;
        for entry in entries {
            for command in payload::unpack(&entry.command)? {
                (self.apply)(&command).map_err(|error| RuntimeError::new(error.to_string()))?;
            }
        }
        Ok(through)
    }
}
