use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use skiff_core::NodeId;
use skiff_transport::UDP_ENCRYPTION_OVERHEAD;
use skiff_transport::protocol::{APPEND_OVERHEAD_BYTES, MAX_DATAGRAM_BYTES};

use crate::runtime::max_wal_record_bytes;

const MIN_APPEND_FRAME_BYTES: usize = APPEND_OVERHEAD_BYTES + crate::payload::RAW_HEADER_BYTES;
const MAX_REPLICATION_WINDOW: u32 = 524_288;
const MAX_WAL_GROUP_DELAY_US: u64 = 250_000;
const MAX_BUDGET_BYTES: u64 = 64 * 1024 * 1024;

/// Local node identity, peer addresses, transport, and persistence settings.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    pub(crate) node_id: NodeId,
    pub(crate) bind: SocketAddr,
    pub(crate) data_dir: PathBuf,
    pub(crate) peers: Vec<Peer>,
    #[serde(default)]
    pub(crate) transport: Transport,
    #[serde(default)]
    timing: Timing,
    #[serde(default)]
    cluster: Cluster,
    #[serde(default)]
    pub(crate) performance: Performance,
    pub(crate) snapshot_transfer: Option<SnapshotTransfer>,
    #[serde(skip)]
    pub(crate) meter: Option<opentelemetry::metrics::Meter>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "mode", rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) enum Transport {
    UdpUnicast {
        dtls: Option<DtlsConfig>,
    },
    Tcp {},
    TcpTls {
        ca_file: PathBuf,
        cert_file: PathBuf,
        key_file: PathBuf,
    },
    UdpMulticast {
        group: SocketAddrV4,
        interface: Ipv4Addr,
        dtls: Option<DtlsConfig>,
        bypass: Option<MulticastRx>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "backend", rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) enum MulticastRx {
    AfXdp {
        device: String,
        queue: u32,
        map: PathBuf,
        zero_copy: bool,
    },
    Dpdk {
        eal_args: Vec<String>,
    },
}

impl MulticastRx {
    fn validate(&self) -> Result<(), String> {
        match self {
            Self::AfXdp {
                device,
                queue,
                map,
                zero_copy,
            } => {
                if device.is_empty() || map.as_os_str().is_empty() || *queue >= 64 {
                    return Err("AF_XDP requires a device, a pinned map, and queue < 64".into());
                }
                let mode = if *zero_copy { "zero-copy" } else { "copy" };
                if !cfg!(all(target_os = "linux", feature = "af-xdp")) {
                    return Err(format!(
                        "AF_XDP {mode} requires Linux and the af-xdp feature"
                    ));
                }
            }
            Self::Dpdk { eal_args } => {
                if eal_args.is_empty() {
                    return Err("DPDK requires explicit eal_args to select its RX port".into());
                }
                if !cfg!(all(target_os = "linux", feature = "dpdk")) {
                    return Err("DPDK requires Linux and the dpdk feature".into());
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DtlsConfig {
    pub(crate) cert_file: PathBuf,
    pub(crate) key_file: PathBuf,
    pub(crate) key_distributor: Option<NodeId>,
    pub(crate) group_key_file: Option<PathBuf>,
}

impl Default for Transport {
    fn default() -> Self {
        Self::UdpUnicast { dtls: None }
    }
}

impl Transport {
    pub(crate) const fn label(&self) -> &'static str {
        match self {
            Self::UdpUnicast { dtls: None } => "udp-unicast",
            Self::UdpUnicast { dtls: Some(_) } => "udp-unicast-dtls",
            Self::UdpMulticast { dtls: None, .. } => "udp-multicast",
            Self::UdpMulticast { dtls: Some(_), .. } => "udp-multicast-dtls",
            Self::Tcp {} => "tcp",
            Self::TcpTls { .. } => "tcp-tls",
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Peer {
    pub(crate) id: NodeId,
    pub(crate) address: SocketAddr,
    pub(crate) tls_cert_file: Option<PathBuf>,
    pub(crate) snapshot_address: Option<SocketAddr>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SnapshotTransfer {
    pub(crate) bind: SocketAddr,
    pub(crate) max_bytes: NonZeroU64,
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[allow(
    clippy::struct_field_names,
    reason = "TOML timing keys include their unit"
)]
struct Timing {
    election_min_ms: u64,
    election_max_ms: u64,
    heartbeat_ms: u64,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            election_min_ms: 300,
            election_max_ms: 600,
            heartbeat_ms: 100,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cluster {
    append_frame_bytes: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Performance {
    pub(crate) busy_poll: bool,
    pub(crate) replication_window: NonZeroU32,
    pub(crate) replication_window_bytes: NonZeroU64,
    pub(crate) uncommitted_bytes: NonZeroU64,
    pub(crate) wal_queue_bytes: NonZeroUsize,
    pub(crate) wal_group_bytes: NonZeroUsize,
    pub(crate) wal_group_delay_us: u64,
    pub(crate) udp_socket_buffer_bytes: Option<NonZeroUsize>,
}

impl Default for Performance {
    fn default() -> Self {
        Self {
            busy_poll: true,
            replication_window: NonZeroU32::new(32_768).unwrap(),
            replication_window_bytes: NonZeroU64::new(16 * 1024).unwrap(),
            uncommitted_bytes: NonZeroU64::new(256 * 1024).unwrap(),
            wal_queue_bytes: NonZeroUsize::new(256 * 1024).unwrap(),
            wal_group_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
            wal_group_delay_us: 0,
            udp_socket_buffer_bytes: None,
        }
    }
}

impl NodeConfig {
    /// Configure a node with default timing, disk storage, and UDP unicast.
    ///
    /// Supply the other voters as `(node_id, address)` pairs. A relative
    /// `data_dir` is relative to the process working directory.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid membership, addresses, or storage path.
    pub fn new(
        node_id: NodeId,
        bind: SocketAddr,
        data_dir: impl Into<PathBuf>,
        peers: impl IntoIterator<Item = (NodeId, SocketAddr)>,
    ) -> io::Result<Self> {
        let config = Self {
            node_id,
            bind,
            data_dir: data_dir.into(),
            peers: peers
                .into_iter()
                .map(|(id, address)| Peer {
                    id,
                    address,
                    tls_cert_file: None,
                    snapshot_address: None,
                })
                .collect(),
            transport: Transport::default(),
            timing: Timing::default(),
            cluster: Cluster::default(),
            performance: Performance::default(),
            snapshot_transfer: None,
            meter: None,
        };
        config
            .validate()
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
        Ok(config)
    }

    /// Enable snapshot transfer and WAL compaction on a trusted TCP network.
    ///
    /// Specify a separate local endpoint, a maximum application snapshot
    /// payload size, and exactly one snapshot endpoint for every other voter.
    /// Start the voter with [`crate::Voter::start_with_snapshots`].
    ///
    /// # Errors
    ///
    /// Returns an error for invalid endpoints, peers, byte limit, or transport.
    pub fn with_snapshot_transfer(
        mut self,
        bind: SocketAddr,
        max_bytes: u64,
        peers: impl IntoIterator<Item = (NodeId, SocketAddr)>,
    ) -> io::Result<Self> {
        let invalid = |message| io::Error::new(io::ErrorKind::InvalidInput, message);
        let max_bytes =
            NonZeroU64::new(max_bytes).ok_or_else(|| invalid("zero snapshot byte limit"))?;
        for peer in &mut self.peers {
            peer.snapshot_address = None;
        }
        for (id, address) in peers {
            let peer = self
                .peers
                .iter_mut()
                .find(|peer| peer.id == id)
                .ok_or_else(|| invalid("unknown snapshot peer ID"))?;
            if peer.snapshot_address.replace(address).is_some() {
                return Err(invalid("duplicate snapshot peer ID"));
            }
        }
        self.snapshot_transfer = Some(SnapshotTransfer { bind, max_bytes });
        self.validate()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        Ok(self)
    }

    /// Record Skiff metrics through the application's meter provider.
    /// The application owns export, flushing, and provider shutdown.
    #[must_use]
    pub fn with_meter_provider(
        mut self,
        provider: &impl opentelemetry::metrics::MeterProvider,
    ) -> Self {
        use opentelemetry::{InstrumentationScope, KeyValue};

        self.meter = Some(
            provider.meter_with_scope(
                InstrumentationScope::builder("skiff-node")
                    .with_attributes([
                        KeyValue::new("skiff.node.id", i64::from(self.node_id)),
                        KeyValue::new("skiff.transport.profile", self.transport.label()),
                    ])
                    .build(),
            ),
        );
        self
    }

    /// Load and validate a TOML configuration. Relative paths are resolved
    /// against the directory that contains the file.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be read, parsed, or validated.
    pub fn from_toml_file(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let source = fs::read_to_string(path).map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("cannot read config {}: {err}", path.display()),
            )
        })?;
        let mut config: Self = toml::from_str(&source).map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("cannot parse config {}:\n{err}", path.display()),
            )
        })?;
        config.validate().map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid config {}: {err}", path.display()),
            )
        })?;
        if let Some(parent) = path.parent() {
            config.data_dir = parent.join(&config.data_dir);
            if let Transport::UdpMulticast {
                bypass: Some(MulticastRx::AfXdp { map, .. }),
                ..
            } = &mut config.transport
            {
                *map = parent.join(&*map);
            }
            if let Transport::TcpTls {
                ca_file,
                cert_file,
                key_file,
            } = &mut config.transport
            {
                *ca_file = parent.join(&*ca_file);
                *cert_file = parent.join(&*cert_file);
                *key_file = parent.join(&*key_file);
            }
            if let Transport::UdpUnicast { dtls } | Transport::UdpMulticast { dtls, .. } =
                &mut config.transport
                && let Some(dtls) = dtls
            {
                dtls.cert_file = parent.join(&dtls.cert_file);
                dtls.key_file = parent.join(&dtls.key_file);
                if let Some(key) = &mut dtls.group_key_file {
                    *key = parent.join(&*key);
                }
            }
            for peer in &mut config.peers {
                if let Some(pin) = &mut peer.tls_cert_file {
                    *pin = parent.join(&*pin);
                }
            }
        }
        Ok(config)
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.performance.replication_window.get() > MAX_REPLICATION_WINDOW {
            return Err(format!(
                "performance.replication_window must be at most {MAX_REPLICATION_WINDOW}"
            ));
        }
        for (key, bytes, minimum) in [
            (
                "replication_window_bytes",
                self.performance.replication_window_bytes.get(),
                1,
            ),
            (
                "uncommitted_bytes",
                self.performance.uncommitted_bytes.get(),
                1,
            ),
            (
                "wal_queue_bytes",
                self.performance.wal_queue_bytes.get() as u64,
                max_wal_record_bytes() as u64,
            ),
            (
                "wal_group_bytes",
                self.performance.wal_group_bytes.get() as u64,
                max_wal_record_bytes() as u64,
            ),
        ] {
            if !(minimum..=MAX_BUDGET_BYTES).contains(&bytes) {
                return Err(format!(
                    "performance.{key} must be between {minimum} and {MAX_BUDGET_BYTES}"
                ));
            }
        }
        if self.performance.wal_group_bytes > self.performance.wal_queue_bytes {
            return Err("performance.wal_group_bytes must not exceed wal_queue_bytes".into());
        }
        if self.performance.wal_group_delay_us > MAX_WAL_GROUP_DELAY_US {
            return Err(format!(
                "performance.wal_group_delay_us must be at most {MAX_WAL_GROUP_DELAY_US}"
            ));
        }
        if let Transport::Tcp {} | Transport::TcpTls { .. } = self.transport
            && self.performance.udp_socket_buffer_bytes.is_some()
        {
            return Err("performance.udp_socket_buffer_bytes is only valid for UDP".into());
        }
        if self.node_id == 0 {
            return Err("node_id must be nonzero".into());
        }
        if self.data_dir.as_os_str().is_empty() {
            return Err("data_dir must not be empty".into());
        }
        if self.peers.is_empty() {
            return Err("at least one peer is required".into());
        }
        let timing = &self.timing;
        if timing.election_min_ms == 0
            || timing.election_min_ms > timing.election_max_ms
            || timing.election_max_ms > 60_000
            || timing.heartbeat_ms == 0
            || timing.heartbeat_ms >= timing.election_min_ms
        {
            return Err(
                "timing must satisfy 0 < heartbeat_ms < election_min_ms <= election_max_ms <= 60000"
                    .into(),
            );
        }
        self.validate_payload()?;
        self.validate_network()?;
        self.validate_snapshot_transfer()
    }

    fn validate_snapshot_transfer(&self) -> Result<(), String> {
        let Some(transfer) = &self.snapshot_transfer else {
            if self
                .peers
                .iter()
                .any(|peer| peer.snapshot_address.is_some())
            {
                return Err("peer snapshot_address requires snapshot_transfer".into());
            }
            return Ok(());
        };
        if !matches!(
            self.transport,
            Transport::UdpUnicast { dtls: None } | Transport::Tcp {}
        ) {
            return Err("snapshot transfer is only available with plain UDP unicast or TCP".into());
        }
        if !is_unicast(transfer.bind.ip()) || transfer.bind.port() == 0 {
            return Err("snapshot_transfer.bind must be a concrete unicast endpoint".into());
        }
        let is_raft_address = |endpoint: SocketAddr| {
            (endpoint.port() == self.bind.port()
                && (self.bind.ip().is_unspecified() || endpoint.ip() == self.bind.ip()))
                || self.peers.iter().any(|peer| endpoint == peer.address)
        };
        if is_raft_address(transfer.bind) {
            return Err("snapshot_transfer.bind must be separate from Raft endpoints".into());
        }
        let mut endpoints = BTreeSet::from([transfer.bind]);
        for peer in &self.peers {
            let endpoint = peer
                .snapshot_address
                .ok_or_else(|| format!("peer {} requires snapshot_address", peer.id))?;
            if !is_unicast(endpoint.ip())
                || endpoint.port() == 0
                || endpoint.is_ipv4() != transfer.bind.is_ipv4()
                || is_raft_address(endpoint)
                || !endpoints.insert(endpoint)
            {
                return Err(format!(
                    "peer {} must use a distinct snapshot endpoint",
                    peer.id
                ));
            }
        }
        Ok(())
    }

    fn validate_payload(&self) -> Result<(), String> {
        let maximum = self.transport_frame_limit();
        if !(MIN_APPEND_FRAME_BYTES..=maximum).contains(&self.append_frame_bytes()) {
            return Err(format!(
                "cluster.append_frame_bytes must be between {MIN_APPEND_FRAME_BYTES} and {maximum} for this transport"
            ));
        }
        Ok(())
    }

    pub(crate) fn dtls(&self) -> Option<&DtlsConfig> {
        match &self.transport {
            Transport::UdpUnicast { dtls } | Transport::UdpMulticast { dtls, .. } => dtls.as_ref(),
            Transport::Tcp {} | Transport::TcpTls { .. } => None,
        }
    }

    pub(crate) fn append_frame_bytes(&self) -> usize {
        self.cluster
            .append_frame_bytes
            .unwrap_or_else(|| self.transport_frame_limit())
    }

    fn transport_frame_limit(&self) -> usize {
        if self.dtls().is_some() {
            MAX_DATAGRAM_BYTES - UDP_ENCRYPTION_OVERHEAD
        } else {
            MAX_DATAGRAM_BYTES
        }
    }

    fn validate_network(&self) -> Result<(), String> {
        if self.bind.port() == 0
            || self.bind.ip().is_multicast()
            || self.bind.ip() == Ipv4Addr::BROADCAST
        {
            return Err("bind must use a local or wildcard address and a nonzero port".into());
        }
        let local_endpoint = match &self.transport {
            Transport::UdpMulticast {
                group,
                interface,
                bypass,
                ..
            } => {
                if self.bind.ip() != Ipv4Addr::UNSPECIFIED || self.bind.port() != group.port() {
                    return Err("multicast bind must use 0.0.0.0 and the group port".into());
                }
                if !group.ip().is_multicast() {
                    return Err("transport.group must use an IPv4 multicast address".into());
                }
                if !is_unicast((*interface).into()) {
                    return Err("transport.interface must be a local unicast IPv4 address".into());
                }
                if let Some(bypass) = bypass {
                    bypass.validate()?;
                }
                SocketAddrV4::new(*interface, group.port()).into()
            }
            Transport::UdpUnicast { dtls } => {
                if dtls.is_some() && !is_unicast(self.bind.ip()) {
                    return Err("encrypted UDP unicast requires a concrete bind IP".into());
                }
                self.bind
            }
            Transport::Tcp {} | Transport::TcpTls { .. } => self.bind,
        };
        if let Transport::UdpMulticast {
            dtls: Some(dtls), ..
        } = &self.transport
        {
            let distributor = dtls
                .key_distributor
                .ok_or("DTLS multicast requires key_distributor")?;
            if distributor != self.node_id && !self.peers.iter().any(|peer| peer.id == distributor)
            {
                return Err("DTLS key_distributor must name a voter".into());
            }
            if (distributor == self.node_id) != dtls.group_key_file.is_some() {
                return Err("only the DTLS key_distributor must specify group_key_file".into());
            }
        }
        if let Transport::UdpUnicast { dtls: Some(dtls) } = &self.transport
            && (dtls.key_distributor.is_some() || dtls.group_key_file.is_some())
        {
            return Err("DTLS group key settings require multicast".into());
        }
        let mut ids = BTreeSet::new();
        let mut addresses = BTreeSet::new();
        for peer in &self.peers {
            if peer.id == 0 || peer.id == self.node_id {
                return Err("peer IDs must be nonzero and differ from node_id".into());
            }
            if !is_unicast(peer.address.ip()) || peer.address.port() == 0 {
                return Err(format!("peer {} must use a unicast endpoint", peer.id));
            }
            if let Transport::Tcp {} | Transport::TcpTls { .. } = self.transport
                && peer.address.is_ipv4() != self.bind.is_ipv4()
            {
                return Err(format!(
                    "peer {} must use the TCP listener's address family",
                    peer.id
                ));
            }
            let mut needs_pin = self.dtls().is_some();
            if let Transport::TcpTls { .. } = self.transport {
                needs_pin = true;
            }
            if needs_pin != peer.tls_cert_file.is_some() {
                return Err(format!(
                    "peer {} must specify tls_cert_file exactly when using tcp-tls or DTLS",
                    peer.id
                ));
            }
            if let Transport::UdpMulticast { group, .. } = self.transport
                && (!peer.address.is_ipv4() || peer.address.port() != group.port())
            {
                return Err(format!(
                    "peer {} must use IPv4 and the multicast group port",
                    peer.id
                ));
            }
            if peer.address == local_endpoint {
                return Err(format!("peer {} uses the local node's endpoint", peer.id));
            }
            if !ids.insert(peer.id) || !addresses.insert(peer.address) {
                return Err("peer IDs and addresses must be unique".into());
            }
        }
        Ok(())
    }

    pub(crate) fn election_timeout_range(&self) -> (Duration, Duration) {
        (
            Duration::from_millis(self.timing.election_min_ms),
            Duration::from_millis(self.timing.election_max_ms),
        )
    }

    pub(crate) fn heartbeat_interval(&self) -> Duration {
        Duration::from_millis(self.timing.heartbeat_ms)
    }
}

fn is_unicast(ip: IpAddr) -> bool {
    !ip.is_unspecified() && !ip.is_multicast() && ip != Ipv4Addr::BROADCAST
}

#[cfg(test)]
mod tests {
    use super::{NodeConfig, Transport};
    use skiff_transport::UDP_ENCRYPTION_OVERHEAD;

    const UNICAST: &str = r#"
        node_id = 1
        bind = "127.0.0.1:9400"
        data_dir = "data"
        peers = [{ id = 2, address = "127.0.0.1:9401" }]
    "#;

    const MULTICAST: &str = r#"
        node_id = 1
        bind = "0.0.0.0:9400"
        data_dir = "data"
        peers = [{ id = 2, address = "10.20.0.2:9400" }]

        [transport]
        mode = "udp-multicast"
        group = "239.192.0.1:9400"
        interface = "10.20.0.1"

        [timing]
        election_min_ms = 900
        election_max_ms = 1800
    "#;

    #[test]
    fn snapshot_transfer_requires_directed_plain_transport_and_all_endpoints() {
        let bind = "127.0.0.1:9500".parse().unwrap();
        let peer = "127.0.0.1:9501".parse().unwrap();
        let plain: NodeConfig = toml::from_str(UNICAST).unwrap();
        assert!(
            plain
                .with_snapshot_transfer(bind, 1024, [(2, peer)])
                .is_ok()
        );
        let incomplete: NodeConfig = toml::from_str(UNICAST).unwrap();
        assert!(incomplete.with_snapshot_transfer(bind, 1024, []).is_err());
        let multicast: NodeConfig = toml::from_str(MULTICAST).unwrap();
        let error = multicast
            .with_snapshot_transfer(bind, 1024, [(2, peer)])
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("only available with plain UDP unicast or TCP")
        );
    }

    #[test]
    fn encrypted_udp_reserves_envelope_bytes_and_requires_a_source_ip() {
        let pinned = UNICAST.replace("9401\" }", "9401\", tls_cert_file = \"peer.pem\" }");
        let encrypted = format!(
            "{pinned}\n[transport]\nmode = \"udp-unicast\"\n[transport.dtls]\ncert_file = \"local.pem\"\nkey_file = \"local.key\""
        );
        let config: NodeConfig = toml::from_str(&encrypted).unwrap();
        config.validate().unwrap();
        assert_eq!(
            config.append_frame_bytes() + UDP_ENCRYPTION_OVERHEAD,
            skiff_transport::protocol::MAX_DATAGRAM_BYTES
        );
        let oversized: NodeConfig = toml::from_str(&format!(
            "{encrypted}\n[cluster]\nappend_frame_bytes = 1452"
        ))
        .unwrap();
        assert!(
            oversized
                .validate()
                .unwrap_err()
                .contains("cluster.append_frame_bytes")
        );
        let wildcard = encrypted.replace("127.0.0.1:9400", "0.0.0.0:9400");
        let config: NodeConfig = toml::from_str(&wildcard).unwrap();
        assert!(config.validate().unwrap_err().contains("concrete bind IP"));
    }

    #[test]
    fn defaults_to_unicast_and_default_timing() {
        let bind = "127.0.0.1:9400".parse().unwrap();
        let peer = "127.0.0.1:9401".parse().unwrap();
        let rust = NodeConfig::new(1, bind, "data", [(2, peer)]).unwrap();
        let toml: NodeConfig = toml::from_str(UNICAST).unwrap();
        for config in [rust, toml] {
            config.validate().unwrap();
            assert!(matches!(
                config.transport,
                Transport::UdpUnicast { dtls: None }
            ));
            let (min, max) = config.election_timeout_range();
            assert_eq!((min.as_millis(), max.as_millis()), (300, 600));
            assert_eq!(config.heartbeat_interval().as_millis(), 100);
            assert!(config.performance.busy_poll);
        }
        assert!(NodeConfig::new(1, bind, "data", [(1, peer)]).is_err());
    }

    #[test]
    fn requires_a_nonempty_data_directory() {
        let no_directory = UNICAST.replace("data_dir = \"data\"", "");
        assert!(toml::from_str::<NodeConfig>(&no_directory).is_err());
        let empty_directory = UNICAST.replace("data_dir = \"data\"", "data_dir = \"\"");
        let config: NodeConfig = toml::from_str(&empty_directory).unwrap();
        assert_eq!(config.validate().unwrap_err(), "data_dir must not be empty");
        assert!(toml::from_str::<NodeConfig>(&format!("{UNICAST}\nstorage = \"memory\"")).is_err());
    }

    #[test]
    fn loads_the_tcp_transport_profile() {
        let config: NodeConfig =
            toml::from_str(&format!("{UNICAST}\n[transport]\nmode = \"tcp\"")).unwrap();
        config.validate().unwrap();
        let Transport::Tcp {} = config.transport else {
            panic!("expected TCP");
        };
    }

    #[test]
    fn tcp_tls_requires_a_certificate_pin_for_each_peer() {
        let tls = r#"
            [transport]
            mode = "tcp-tls"
            ca_file = "pki/ca.pem"
            cert_file = "pki/one.pem"
            key_file = "pki/one.key"
        "#;
        let missing_pin: NodeConfig = toml::from_str(&format!("{UNICAST}\n{tls}")).unwrap();
        assert!(
            missing_pin
                .validate()
                .unwrap_err()
                .contains("tls_cert_file")
        );

        let pinned = UNICAST.replace("9401\" }", "9401\", tls_cert_file = \"pki/two.pem\" }");
        let config: NodeConfig = toml::from_str(&format!("{pinned}\n{tls}")).unwrap();
        config.validate().unwrap();
        let config: NodeConfig = toml::from_str(&pinned).unwrap();
        assert!(config.validate().unwrap_err().contains("tcp-tls"));
    }

    #[test]
    fn loads_multicast_and_partial_timing() {
        let config: NodeConfig = toml::from_str(MULTICAST).unwrap();
        config.validate().unwrap();
        let Transport::UdpMulticast {
            group, interface, ..
        } = config.transport
        else {
            panic!("expected the configured multicast profile");
        };
        assert_eq!(group.to_string(), "239.192.0.1:9400");
        assert_eq!(interface.to_string(), "10.20.0.1");
        let (min, max) = config.election_timeout_range();
        assert_eq!((min.as_millis(), max.as_millis()), (900, 1800));
        assert_eq!(config.heartbeat_interval().as_millis(), 100);
    }

    #[test]
    fn multicast_bypass_requires_the_selected_build_feature() {
        let xdp = r#"backend = "af-xdp"
            device = "eth1"
            queue = 0
            map = "/sys/fs/bpf/skiff_xsks"
            zero_copy = true"#;
        let dpdk = r#"backend = "dpdk"
            eal_args = ["--no-pci", "--vdev=net_af_xdp0,iface=eth1"]"#;
        for (settings, built) in [
            (xdp, cfg!(all(target_os = "linux", feature = "af-xdp"))),
            (dpdk, cfg!(all(target_os = "linux", feature = "dpdk"))),
        ] {
            let config: NodeConfig =
                toml::from_str(&format!("{MULTICAST}\n[transport.bypass]\n{settings}")).unwrap();
            assert_eq!(config.validate().is_ok(), built);
        }
    }

    #[test]
    fn rejects_dedicated_repair_group_configuration() {
        let repair = format!(
            "{MULTICAST}\n[transport.repair]\ngroup = \"239.192.0.2:9401\"\ninterface = \"10.30.0.1\"\n"
        );
        assert!(toml::from_str::<NodeConfig>(&repair).is_err());

        let repair_address = MULTICAST.replace(
            "address = \"10.20.0.2:9400\"",
            "address = \"10.20.0.2:9400\", repair_address = \"10.30.0.2:9401\"",
        );
        assert!(toml::from_str::<NodeConfig>(&repair_address).is_err());
    }

    #[test]
    fn performance_limits_are_tunable_and_bounded() {
        let config: NodeConfig = toml::from_str(&format!(
            "{UNICAST}\n[performance]\nbusy_poll = false\nreplication_window = 524288\nreplication_window_bytes = 22020096\nuncommitted_bytes = 44040192\nwal_queue_bytes = 33556480\nwal_group_bytes = 16777216\nwal_group_delay_us = 250000"
        ))
        .unwrap();
        config.validate().unwrap();
        assert_eq!(config.performance.replication_window.get(), 524_288);
        assert_eq!(config.performance.wal_group_delay_us, 250_000);
        assert!(!config.performance.busy_poll);

        for (key, invalid) in [
            ("replication_window", 524_289),
            ("replication_window_bytes", 67_108_865),
            ("uncommitted_bytes", 67_108_865),
            ("wal_queue_bytes", 67_108_865),
            ("wal_group_bytes", 67_108_865),
        ] {
            assert!(
                toml::from_str::<NodeConfig>(&format!("{UNICAST}\n[performance]\n{key} = 0"))
                    .is_err()
            );
            let too_large: NodeConfig =
                toml::from_str(&format!("{UNICAST}\n[performance]\n{key} = {invalid}")).unwrap();
            assert!(too_large.validate().unwrap_err().contains(key));
        }
        let too_slow: NodeConfig = toml::from_str(&format!(
            "{UNICAST}\n[performance]\nwal_group_delay_us = 250001"
        ))
        .unwrap();
        assert!(
            too_slow
                .validate()
                .unwrap_err()
                .contains("wal_group_delay_us")
        );
    }

    #[test]
    fn cluster_frame_budget_is_not_a_local_tuning_knob() {
        let configured: NodeConfig =
            toml::from_str(&format!("{UNICAST}\n[cluster]\nappend_frame_bytes = 512")).unwrap();
        configured.validate().unwrap();
        assert_eq!(configured.append_frame_bytes(), 512);
        assert!(
            toml::from_str::<NodeConfig>(&format!(
                "{UNICAST}\n[performance]\nappend_frame_bytes = 512"
            ))
            .is_err()
        );
    }

    #[test]
    fn rejects_invalid_peer_sets() {
        let source: NodeConfig = toml::from_str(&UNICAST.replace(
            r#"{ id = 2, address = "127.0.0.1:9401" }"#,
            r#"{ id = 2, address = "127.0.0.1:9401" }, { id = 2, address = "[::1]:9402" }"#,
        ))
        .unwrap();
        assert_eq!(
            source.validate().unwrap_err(),
            "peer IDs and addresses must be unique"
        );

        let source: NodeConfig =
            toml::from_str(&MULTICAST.replace("10.20.0.2:9400", "10.20.0.1:9400")).unwrap();
        assert_eq!(
            source.validate().unwrap_err(),
            "peer 2 uses the local node's endpoint"
        );
    }

    #[test]
    fn rejects_a_mismatched_multicast_bind_port() {
        let mut config: NodeConfig = toml::from_str(MULTICAST).unwrap();
        config.bind.set_port(9401);
        assert_eq!(
            config.validate().unwrap_err(),
            "multicast bind must use 0.0.0.0 and the group port"
        );
    }

    #[test]
    fn rejects_missing_required_fields_and_unknown_keys() {
        assert!(toml::from_str::<NodeConfig>(&UNICAST.replace("node_id = 1", "")).is_err());
        assert!(toml::from_str::<NodeConfig>(&format!("{UNICAST}\nunknown = 1")).is_err());
        assert!(toml::from_str::<NodeConfig>(&format!("{MULTICAST}\nheartbeet_ms = 123")).is_err());
        assert!(
            toml::from_str::<NodeConfig>(&format!(
                "{UNICAST}\n[transport]\nmode = \"udp-unicast\"\ngroup = \"239.192.0.1:9400\""
            ))
            .is_err()
        );
    }
}
