use std::collections::BTreeMap;
use std::net::{SocketAddr, SocketAddrV4};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use skiff_core::{Entry, LogIndex, Node};
use skiff_storage::{Config, FileStorage, VoterStorage};
use skiff_transport::protocol::APPEND_OVERHEAD_BYTES;
use skiff_transport::{DatagramTransport, DtlsGroup, DtlsUdp, TcpTransport, UdpTransport};

use crate::VoterError;
use crate::config::{MulticastRx, NodeConfig, Transport};
use crate::runtime::{Application, Runtime, RuntimeConfig, Writer, WriterLimits};
use crate::snapshot::Transfer;
use crate::telemetry::Telemetry;

type DiskRuntime<A> = Runtime<Box<dyn DatagramTransport>, Writer, A>;

pub(super) fn open<A: Application>(
    config: &NodeConfig,
    application_id: &str,
    telemetry: Telemetry,
    prepare: impl FnOnce(&FileStorage, LogIndex) -> Result<A, VoterError>,
) -> Result<DiskRuntime<A>, VoterError> {
    let peers = config
        .peers
        .iter()
        .map(|peer| (peer.id, peer.address))
        .collect::<BTreeMap<_, _>>();
    let multicast_group = match &config.transport {
        Transport::UdpMulticast { group, .. } => Some((*group).into()),
        _ => None,
    };
    let transport = open_transport(config, multicast_group)?;
    let (storage, node) = open_storage(config, application_id, VoterStorage::Reopen)?;
    if node.retained_floor().index != 0 && config.snapshot_transfer.is_none() {
        return Err("voter with a compacted WAL requires snapshot transfer configuration".into());
    }
    let application = prepare(&storage, node.applied_index())?;
    let settings = config.snapshot_transfer.as_ref();
    let (stager, transfer) = if let Some(decode) = application.snapshot_decoder() {
        let stager = Arc::new(storage.snapshot_stager()?);
        let transfer = settings
            .map(|settings| {
                Transfer::spawn(
                    config,
                    settings,
                    application_id,
                    Arc::clone(&stager),
                    decode,
                )
            })
            .transpose()?;
        (Some(stager), transfer)
    } else if settings.is_none() {
        (None, None)
    } else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "snapshot transfer requires a snapshot-capable state machine",
        )
        .into());
    };
    let read = storage.retained_reader();
    let writer = Writer::spawn_file(
        storage,
        WriterLimits {
            queue_bytes: config.performance.wal_queue_bytes.get(),
            group_bytes: config.performance.wal_group_bytes.get(),
        },
        Duration::from_micros(config.performance.wal_group_delay_us),
        stager,
        settings.map(|settings| settings.max_bytes.get()),
    )?;
    let node = node
        .with_cold_append_reads(
            NonZeroU64::new(Entry::replication_bytes_for(
                config.append_frame_bytes() - APPEND_OVERHEAD_BYTES,
            ))
            .expect("replication charge is nonzero"),
        )
        .with_replication_window(config.performance.replication_window)
        .with_replication_window_bytes(config.performance.replication_window_bytes)
        .with_uncommitted_bytes(config.performance.uncommitted_bytes);
    Runtime::with_application(
        node,
        transport,
        writer,
        peers,
        RuntimeConfig {
            election_timeout: config.election_timeout_range(),
            heartbeat_interval: config.heartbeat_interval(),
            multicast_group,
            append_frame_bytes: config.append_frame_bytes(),
            busy_poll: config.performance.busy_poll,
        },
        telemetry,
        application,
    )?
    .with_snapshot_transfer(transfer)
    .with_history_reads(read)
    .map_err(Into::into)
}

pub(super) fn open_storage(
    config: &NodeConfig,
    application_id: &str,
    mode: VoterStorage,
) -> Result<(FileStorage, Node), skiff_storage::Error> {
    FileStorage::open_voter(
        voter_directory(config, application_id),
        Config::default(),
        config.node_id,
        config.peers.iter().map(|peer| peer.id),
        application_id,
        u16::try_from(config.append_frame_bytes()).expect("validated cluster frame budget"),
        mode,
    )
}

fn voter_directory(config: &NodeConfig, application_id: &str) -> PathBuf {
    config.data_dir.join("applications").join(application_id)
}

fn open_transport(
    config: &NodeConfig,
    group_address: Option<SocketAddr>,
) -> Result<Box<dyn DatagramTransport>, skiff_transport::Error> {
    let (transport, local) = match &config.transport {
        Transport::Tcp {} => {
            return Ok(Box::new(TcpTransport::bind(
                config.bind,
                config.peers.iter().map(|peer| peer.address),
            )?));
        }
        Transport::TcpTls {
            ca_file,
            cert_file,
            key_file,
        } => {
            return Ok(Box::new(TcpTransport::bind_tls(
                config.bind,
                ca_file,
                cert_file,
                key_file,
                peer_pins(config)?,
            )?));
        }
        Transport::UdpUnicast { .. } => (UdpTransport::bind(config.bind)?, config.bind),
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
                transport,
                SocketAddrV4::new(*interface, group.port()).into(),
            )
        }
    };
    if let Some(bytes) = config.performance.udp_socket_buffer_bytes {
        transport.set_buffer_sizes(bytes.get())?;
    }
    if let Some(dtls) = config.dtls() {
        let group = group_address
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
        return Ok(Box::new(DtlsUdp::new(
            transport,
            local,
            &dtls.cert_file,
            &dtls.key_file,
            peer_pins(config)?,
            group,
        )?));
    }
    Ok(Box::new(transport))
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
