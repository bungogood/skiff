use std::collections::BTreeMap;
use std::net::{SocketAddr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::Bytes;
use clap::{CommandFactory, Parser, error::ErrorKind};
use skiff_storage::{Config, FileStorage};
use skiff_transport::protocol::APPEND_OVERHEAD_BYTES;
use skiff_transport::{DatagramTransport, DtlsGroup, DtlsUdp, TcpTransport, UdpTransport};

use crate::config::{MulticastRx, NodeConfig, Transport};
use crate::payload::{self, BlockApplication};
use crate::runtime::{Application, Runtime, RuntimeConfig, TransportProfile, Writer, WriterLimits};
use crate::saturation;
use crate::telemetry::Telemetry;

type DiskRuntime<A> = Runtime<Box<dyn DatagramTransport>, Writer, A>;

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
    /// Pace the benchmark at this many raw user bytes per second instead of saturating.
    #[arg(long, requires = "saturate_seconds")]
    offer_bytes_per_second: Option<std::num::NonZeroU64>,
    /// Select the synthetic payload shape (default: pseudorandom).
    #[arg(long, requires = "saturate_seconds")]
    benchmark_corpus: Option<saturation::BenchmarkCorpus>,
    /// Report local applied bytes periodically, without requiring an OTLP collector.
    #[arg(long)]
    benchmark_progress: bool,
}

/// Run the standalone `skiff-node` binary.
///
/// # Errors
///
/// Returns an error when node initialization or execution fails.
pub fn run_cli() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let config = NodeConfig::load(&cli.config)
        .unwrap_or_else(|err| Cli::command().error(ErrorKind::ValueValidation, err).exit());
    let benchmark = cli.saturate_seconds.is_some() || cli.benchmark_progress;
    if benchmark
        && (!config.proposals.is_empty()
            || config.run_duration().is_none()
            || config.peers.len() != 2)
    {
        return Err(
            "benchmark mode requires three disk voters, a run duration and no configured proposals"
                .into(),
        );
    }

    let (mut runtime, telemetry) = open_runtime(
        &config,
        BlockApplication::default(),
        benchmark.then_some("benchmark mode requires a fresh WAL"),
    )?;
    let duration = config.run_duration();
    let max_payload = config.append_frame_bytes() - APPEND_OVERHEAD_BYTES;
    let run_result = if let Some(seconds) = cli.saturate_seconds {
        let offer = Duration::from_secs(u64::from(seconds.get()));
        if duration.is_some_and(|duration| offer >= duration) {
            return Err("run duration must allow time for election, offer and drain".into());
        }
        let input = saturation::Backlog::new(
            offer,
            cli.command_bytes
                .ok_or("missing benchmark command width")?
                .get(),
            max_payload,
            cli.offer_bytes_per_second,
            cli.benchmark_corpus.unwrap_or_default(),
        )?;
        runtime.run_benchmark(duration, Some(input))
    } else if cli.benchmark_progress {
        runtime.run_benchmark(duration, None)
    } else {
        let proposals = payload::pack(config.proposals.into_iter().map(Bytes::from), max_payload)?;
        runtime.run(duration, proposals)
    };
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

pub(super) fn open_runtime<A: Application>(
    config: &NodeConfig,
    application: A,
    fresh_wal_error: Option<&str>,
) -> Result<(DiskRuntime<A>, Telemetry), Box<dyn std::error::Error>> {
    let peers = config
        .peers
        .iter()
        .map(|peer| (peer.id, peer.address))
        .collect::<BTreeMap<_, _>>();
    let (profile, transport) = open_transport(config)?;
    let (storage, node) = FileStorage::open_node(
        config.data_dir.join("payload-v1"),
        Config::default(),
        config.node_id,
        peers.keys().copied(),
    )?;
    if let Some(message) = fresh_wal_error
        && node.last_log_index() != 0
    {
        return Err(message.into());
    }
    let writer = Writer::spawn(
        storage,
        WriterLimits {
            queue_bytes: config.performance.wal_queue_bytes.get(),
            group_bytes: config.performance.wal_group_bytes.get(),
        },
        Duration::from_micros(config.performance.wal_group_delay_us),
    )?;
    let node = node
        .with_replication_window(config.performance.replication_window)
        .with_replication_window_bytes(config.performance.replication_window_bytes)
        .with_uncommitted_bytes(config.performance.uncommitted_bytes);
    let telemetry = Telemetry::from_env(config.node_id, profile.as_str(config.dtls().is_some()))?;
    let mut runtime = Runtime::with_application(
        node,
        transport,
        writer,
        peers,
        RuntimeConfig {
            election_timeout: config.election_timeout_range(),
            heartbeat_interval: config.heartbeat_interval(),
            transport_profile: profile,
            replicate_before_sync: config.performance.replicate_before_sync,
            append_frame_bytes: config.append_frame_bytes(),
        },
        telemetry.clone(),
        application,
    )?
    .with_busy_poll(config.performance.busy_poll);
    if let Some(rate) = config.performance.udp_pace_mbps {
        runtime = runtime.with_udp_pacing(rate);
    }
    Ok((runtime, telemetry))
}

fn open_transport(
    config: &NodeConfig,
) -> Result<(TransportProfile, Box<dyn DatagramTransport>), skiff_transport::Error> {
    let (profile, transport, local, group) = match &config.transport {
        Transport::Tcp {} => {
            return Ok((
                TransportProfile::Tcp,
                Box::new(TcpTransport::bind(
                    config.bind,
                    config.peers.iter().map(|peer| peer.address),
                )?),
            ));
        }
        Transport::TcpTls {
            ca_file,
            cert_file,
            key_file,
        } => {
            return Ok((
                TransportProfile::TcpTls,
                Box::new(TcpTransport::bind_tls(
                    config.bind,
                    ca_file,
                    cert_file,
                    key_file,
                    peer_pins(config)?,
                )?),
            ));
        }
        Transport::UdpUnicast { .. } => (
            TransportProfile::UdpUnicast,
            UdpTransport::bind(config.bind)?,
            config.bind,
            None,
        ),
        Transport::UdpMulticast {
            group,
            interface,
            bypass,
            ..
        } => {
            let socket = UdpTransport::bind_multicast_v4(config.bind, *group, *interface)?;
            let transport = if let Some(bypass) = bypass {
                open_multicast_rx(socket, *group, bypass)?
            } else {
                socket
            };
            (
                TransportProfile::UdpMulticast {
                    group: (*group).into(),
                },
                transport,
                SocketAddrV4::new(*interface, group.port()).into(),
                Some((*group).into()),
            )
        }
    };
    if let Some(bytes) = config.performance.udp_socket_buffer_bytes {
        transport.set_buffer_sizes(bytes.get())?;
    }
    if let Some(dtls) = config.dtls() {
        let group = group
            .map(|address| {
                let distributor = if dtls.key_distributor == Some(config.node_id) {
                    local
                } else {
                    config
                        .peers
                        .iter()
                        .find(|peer| Some(peer.id) == dtls.key_distributor)
                        .ok_or(skiff_transport::Error::InvalidInput(
                            "unknown DTLS key distributor",
                        ))?
                        .address
                };
                Ok::<_, skiff_transport::Error>(DtlsGroup {
                    address,
                    distributor,
                    key_file: dtls.group_key_file.as_deref(),
                })
            })
            .transpose()?;
        return Ok((
            profile,
            Box::new(DtlsUdp::new(
                transport,
                local,
                &dtls.cert_file,
                &dtls.key_file,
                peer_pins(config)?,
                group,
            )?),
        ));
    }
    Ok((profile, Box::new(transport)))
}

#[cfg(all(target_os = "linux", any(feature = "af-xdp", feature = "dpdk")))]
fn open_multicast_rx(
    socket: UdpTransport,
    group: SocketAddrV4,
    bypass: &MulticastRx,
) -> Result<UdpTransport, skiff_transport::Error> {
    use skiff_transport::bypass::Receiver;
    use std::ffi::CString;
    use std::io;

    let receiver = match bypass {
        #[cfg(feature = "af-xdp")]
        MulticastRx::AfXdp {
            device,
            queue,
            map,
            zero_copy,
        } => {
            let device = CString::new(device.as_bytes()).map_err(io::Error::other)?;
            let map = CString::new(map.as_os_str().as_encoded_bytes()).map_err(io::Error::other)?;
            Receiver::af_xdp(&device, *queue, &map, *zero_copy)?
        }
        #[cfg(feature = "dpdk")]
        MulticastRx::Dpdk { eal_args } => {
            let arguments = std::iter::once("skiff-node")
                .chain(eal_args.iter().map(String::as_str))
                .map(CString::new)
                .collect::<Result<Vec<_>, _>>()
                .map_err(io::Error::other)?;
            Receiver::dpdk(&arguments)?
        }
        #[cfg(not(all(feature = "af-xdp", feature = "dpdk")))]
        _ => {
            return Err(skiff_transport::Error::InvalidInput(
                "multicast RX backend is not enabled",
            ));
        }
    };
    Ok(socket.with_multicast_rx(group, receiver))
}

#[cfg(not(all(target_os = "linux", any(feature = "af-xdp", feature = "dpdk"))))]
fn open_multicast_rx(
    _socket: UdpTransport,
    _group: SocketAddrV4,
    _bypass: &MulticastRx,
) -> Result<UdpTransport, skiff_transport::Error> {
    Err(skiff_transport::Error::InvalidInput(
        "multicast RX bypass is not enabled",
    ))
}

fn peer_pins(config: &NodeConfig) -> Result<Vec<(SocketAddr, &Path)>, skiff_transport::Error> {
    config
        .peers
        .iter()
        .map(|peer| {
            peer.tls_cert_file
                .as_deref()
                .map(|pin| (peer.address, pin))
                .ok_or(skiff_transport::Error::InvalidInput(
                    "peer has no certificate pin",
                ))
        })
        .collect()
}
