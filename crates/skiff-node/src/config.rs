use std::collections::BTreeSet;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use skiff_core::NodeId;
use skiff_transport::protocol::{
    APPEND_OVERHEAD_BYTES, MAX_DATAGRAM_BYTES, MIN_APPEND_FRAME_BYTES,
};

use crate::runtime::{DEFAULT_QUEUE_ENTRIES, MAX_QUEUE_ENTRIES, max_wal_record_bytes};

const MAX_REPLICATION_WINDOW: u32 = 524_288;
const MAX_WAL_GROUP_DELAY_US: u64 = 250_000;
const MAX_BUDGET_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NodeConfig {
    pub(crate) node_id: NodeId,
    pub(crate) bind: SocketAddr,
    pub(crate) data_dir: Option<PathBuf>,
    #[serde(default)]
    pub(crate) storage: StorageMode,
    pub(crate) peers: Vec<Peer>,
    #[serde(default)]
    pub(crate) transport: Transport,
    #[serde(default)]
    timing: Timing,
    #[serde(default)]
    pub(crate) performance: Performance,
    run_duration_ms: Option<u64>,
    #[serde(default)]
    pub(crate) proposals: Vec<String>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum StorageMode {
    #[default]
    Disk,
    Memory,
    None,
}

impl StorageMode {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Disk => "disk",
            Self::Memory => "memory",
            Self::None => "none",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "mode", rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) enum Transport {
    UdpUnicast {},
    Tcp {},
    UdpMulticast {
        group: SocketAddrV4,
        interface: Ipv4Addr,
        repair: Option<RepairMulticast>,
    },
    UdpMulticastTcp {
        group: SocketAddrV4,
        interface: Ipv4Addr,
    },
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RepairMulticast {
    pub(crate) group: SocketAddrV4,
    pub(crate) interface: Ipv4Addr,
}

impl Default for Transport {
    fn default() -> Self {
        Self::UdpUnicast {}
    }
}

impl Transport {
    fn multicast_settings(self) -> Option<(SocketAddrV4, Ipv4Addr, Option<RepairMulticast>)> {
        match self {
            Self::UdpMulticast {
                group,
                interface,
                repair,
            } => Some((group, interface, repair)),
            Self::UdpMulticastTcp { group, interface } => Some((group, interface, None)),
            Self::UdpUnicast {} | Self::Tcp {} => None,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Peer {
    pub(crate) id: NodeId,
    pub(crate) address: SocketAddr,
    pub(crate) repair_address: Option<SocketAddrV4>,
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

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Performance {
    pub(crate) replicate_before_sync: bool,
    multicast_repair: Option<MulticastRepair>,
    pub(crate) append_frame_bytes: usize,
    pub(crate) replication_window: NonZeroU32,
    pub(crate) replication_window_bytes: NonZeroU64,
    pub(crate) uncommitted_bytes: NonZeroU64,
    pub(crate) wal_queue_entries: NonZeroUsize,
    pub(crate) wal_group_entries: NonZeroUsize,
    pub(crate) wal_queue_bytes: NonZeroUsize,
    pub(crate) wal_group_bytes: NonZeroUsize,
    pub(crate) wal_group_delay_us: u64,
    pub(crate) wal_prepare_ahead: bool,
    pub(crate) wal_batch_submissions: bool,
    pub(crate) udp_socket_buffer_bytes: Option<NonZeroUsize>,
    pub(crate) udp_pace_mbps: Option<NonZeroU32>,
    pub(crate) udp_pace_schedule: UdpPaceSchedule,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum MulticastRepair {
    Periodic,
    Selective,
    SelectiveDirected,
    SelectiveRecovery,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum UdpPaceSchedule {
    Relative,
    CatchUp,
}

impl Default for Performance {
    fn default() -> Self {
        Self {
            replicate_before_sync: false,
            multicast_repair: None,
            append_frame_bytes: MAX_DATAGRAM_BYTES,
            replication_window: NonZeroU32::new(32_768).unwrap(),
            replication_window_bytes: NonZeroU64::new(16 * 1024).unwrap(),
            uncommitted_bytes: NonZeroU64::new(256 * 1024).unwrap(),
            wal_queue_entries: NonZeroUsize::new(DEFAULT_QUEUE_ENTRIES).unwrap(),
            wal_group_entries: NonZeroUsize::new(DEFAULT_QUEUE_ENTRIES).unwrap(),
            wal_queue_bytes: NonZeroUsize::new(256 * 1024).unwrap(),
            wal_group_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
            wal_group_delay_us: 0,
            wal_prepare_ahead: false,
            wal_batch_submissions: false,
            udp_socket_buffer_bytes: None,
            udp_pace_mbps: None,
            udp_pace_schedule: UdpPaceSchedule::Relative,
        }
    }
}

impl NodeConfig {
    pub(crate) fn load(path: &Path) -> Result<Self, String> {
        let source = fs::read_to_string(path)
            .map_err(|err| format!("cannot read config {}: {err}", path.display()))?;
        let mut config: Self = toml::from_str(&source)
            .map_err(|err| format!("cannot parse config {}:\n{err}", path.display()))?;
        config
            .validate()
            .map_err(|err| format!("invalid config {}: {err}", path.display()))?;
        if let Some(parent) = path.parent()
            && let Some(data_dir) = &mut config.data_dir
        {
            *data_dir = parent.join(&*data_dir);
        }
        Ok(config)
    }

    fn validate(&self) -> Result<(), String> {
        if self.performance.replication_window.get() > MAX_REPLICATION_WINDOW {
            return Err(format!(
                "performance.replication_window must be at most {MAX_REPLICATION_WINDOW}"
            ));
        }
        if self.performance.wal_queue_entries.get() > MAX_QUEUE_ENTRIES {
            return Err(format!(
                "performance.wal_queue_entries must be at most {MAX_QUEUE_ENTRIES}"
            ));
        }
        if self.performance.wal_group_entries > self.performance.wal_queue_entries {
            return Err("performance.wal_group_entries must not exceed wal_queue_entries".into());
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
        if let Transport::Tcp {} = self.transport
            && self.performance.udp_socket_buffer_bytes.is_some()
        {
            return Err("performance.udp_socket_buffer_bytes is only valid for UDP".into());
        }
        if let Transport::Tcp {} = self.transport
            && self.performance.udp_pace_mbps.is_some()
        {
            return Err("performance.udp_pace_mbps is only valid for UDP".into());
        }
        if self.multicast_repair() != MulticastRepair::Periodic {
            let Transport::UdpMulticast { .. } = self.transport else {
                return Err("selective performance.multicast_repair requires UDP multicast".into());
            };
        }
        if self.node_id == 0 {
            return Err("node_id must be nonzero".into());
        }
        self.validate_storage()?;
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
        if self.run_duration_ms == Some(0) {
            return Err("run_duration_ms must be positive".into());
        }
        if self.performance.udp_pace_schedule == UdpPaceSchedule::CatchUp
            && self.performance.udp_pace_mbps.is_none()
        {
            return Err(
                "performance.udp_pace_schedule = \"catch-up\" requires udp_pace_mbps".into(),
            );
        }
        self.validate_payload()?;
        self.validate_network()
    }

    fn validate_payload(&self) -> Result<(), String> {
        let frame_bytes = self.performance.append_frame_bytes;
        let min_frame_bytes =
            MIN_APPEND_FRAME_BYTES.max(APPEND_OVERHEAD_BYTES + crate::payload::MIN_PAYLOAD_BYTES);
        if !(min_frame_bytes..=MAX_DATAGRAM_BYTES).contains(&frame_bytes) {
            return Err(format!(
                "performance.append_frame_bytes must be between {min_frame_bytes} and {MAX_DATAGRAM_BYTES}"
            ));
        }
        let max_command_bytes =
            crate::payload::max_command_bytes(frame_bytes - APPEND_OVERHEAD_BYTES);
        if let Some((index, proposal)) = self
            .proposals
            .iter()
            .enumerate()
            .find(|(_, proposal)| proposal.len() > max_command_bytes)
        {
            return Err(format!(
                "proposal {} is {} bytes; maximum is {max_command_bytes}",
                index + 1,
                proposal.len()
            ));
        }
        Ok(())
    }

    fn validate_storage(&self) -> Result<(), String> {
        match (self.storage, self.data_dir.as_deref()) {
            (StorageMode::Disk, Some(path)) if !path.as_os_str().is_empty() => Ok(()),
            (StorageMode::Disk, _) => Err("disk storage requires a nonempty data_dir".into()),
            (StorageMode::Memory | StorageMode::None, None) => Ok(()),
            (StorageMode::Memory | StorageMode::None, Some(_)) => {
                Err("data_dir is only valid with disk storage".into())
            }
        }
    }

    fn validate_network(&self) -> Result<(), String> {
        if self.bind.port() == 0
            || self.bind.ip().is_multicast()
            || self.bind.ip() == Ipv4Addr::BROADCAST
        {
            return Err("bind must use a local or wildcard address and a nonzero port".into());
        }
        let multicast = self.transport.multicast_settings();
        let (local_endpoint, repair_endpoint) = match multicast {
            None => (self.bind, None),
            Some((group, interface, repair)) => {
                if self.bind.ip() != Ipv4Addr::UNSPECIFIED || self.bind.port() != group.port() {
                    return Err("multicast bind must use 0.0.0.0 and the group port".into());
                }
                if !group.ip().is_multicast() {
                    return Err("transport.group must use an IPv4 multicast address".into());
                }
                if !is_unicast(interface.into()) {
                    return Err("transport.interface must be a local unicast IPv4 address".into());
                }
                if let Some(repair) = repair
                    && (!repair.group.ip().is_multicast()
                        || repair.group.port() == 0
                        || repair.group.port() == group.port()
                        || !is_unicast(repair.interface.into()))
                {
                    return Err("repair multicast needs a group on a separate nonzero port and an explicit unicast interface".into());
                }
                (
                    SocketAddrV4::new(interface, group.port()).into(),
                    repair.map(|repair| SocketAddrV4::new(repair.interface, repair.group.port())),
                )
            }
        };
        let mut ids = BTreeSet::new();
        let mut addresses = BTreeSet::new();
        let mut repair_addresses = BTreeSet::new();
        for peer in &self.peers {
            if peer.id == 0 || peer.id == self.node_id {
                return Err("peer IDs must be nonzero and differ from node_id".into());
            }
            if !is_unicast(peer.address.ip()) || peer.address.port() == 0 {
                return Err(format!("peer {} must use a unicast endpoint", peer.id));
            }
            if let Transport::Tcp {} = self.transport
                && peer.address.is_ipv4() != self.bind.is_ipv4()
            {
                return Err(format!(
                    "peer {} must use the TCP listener's address family",
                    peer.id
                ));
            }
            if let Some((group, _, _)) = multicast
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
            match (repair_endpoint, peer.repair_address) {
                (Some(local), Some(remote))
                    if remote != local
                        && remote.port() == local.port()
                        && is_unicast((*remote.ip()).into())
                        && repair_addresses.insert(remote) => {}
                (None, None) => {}
                _ => {
                    return Err(format!(
                        "peer {} must have a unique unicast repair address on the repair group port, configured only with a repair group",
                        peer.id
                    ));
                }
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

    pub(crate) fn run_duration(&self) -> Option<Duration> {
        self.run_duration_ms.map(Duration::from_millis)
    }

    pub(crate) fn multicast_repair(&self) -> MulticastRepair {
        self.performance
            .multicast_repair
            .unwrap_or(match self.transport {
                Transport::UdpMulticast { repair: None, .. } => MulticastRepair::SelectiveRecovery,
                _ => MulticastRepair::Periodic,
            })
    }
}

fn is_unicast(ip: IpAddr) -> bool {
    !ip.is_unspecified() && !ip.is_multicast() && ip != Ipv4Addr::BROADCAST
}

#[cfg(test)]
mod tests {
    use super::{MulticastRepair, NodeConfig, StorageMode, Transport};
    use skiff_transport::protocol::MAX_COMMAND_BYTES;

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
        run_duration_ms = 10_000
        proposals = ["vlan20-smoke"]

        [transport]
        mode = "udp-multicast"
        group = "239.192.0.1:9400"
        interface = "10.20.0.1"

        [timing]
        election_min_ms = 900
        election_max_ms = 1800
    "#;

    #[test]
    fn defaults_to_unicast_and_default_timing() {
        let config: NodeConfig = toml::from_str(UNICAST).unwrap();
        config.validate().unwrap();
        let StorageMode::Disk = config.storage else {
            panic!("expected the default disk storage profile");
        };
        let Transport::UdpUnicast {} = config.transport else {
            panic!("expected the default unicast profile");
        };
        let (min, max) = config.election_timeout_range();
        assert_eq!((min.as_millis(), max.as_millis()), (300, 600));
        assert_eq!(config.heartbeat_interval().as_millis(), 100);
    }

    #[test]
    fn volatile_modes_require_no_disk_directory() {
        let no_directory = UNICAST.replace("data_dir = \"data\"", "");
        let disk: NodeConfig = toml::from_str(&no_directory).unwrap();
        assert!(
            disk.validate()
                .unwrap_err()
                .contains("requires a nonempty data_dir")
        );
        for mode in ["memory", "none"] {
            let config: NodeConfig =
                toml::from_str(&format!("{no_directory}\nstorage = \"{mode}\"")).unwrap();
            config.validate().unwrap();
            assert_eq!(config.storage.as_str(), mode);
            let with_directory: NodeConfig =
                toml::from_str(&format!("{UNICAST}\nstorage = \"{mode}\"")).unwrap();
            assert!(
                with_directory
                    .validate()
                    .unwrap_err()
                    .contains("only valid with disk")
            );
        }
    }

    #[test]
    fn loads_the_tcp_transport_profile() {
        let config: NodeConfig =
            toml::from_str(&format!("{UNICAST}\n[transport]\nmode = \"tcp\"")).unwrap();
        config.validate().unwrap();
        let Transport::Tcp {} = config.transport else {
            panic!("expected TCP");
        };

        let paced: NodeConfig = toml::from_str(&format!(
            "{UNICAST}\n[transport]\nmode = \"tcp\"\n[performance]\nudp_pace_mbps = 1200"
        ))
        .unwrap();
        assert!(paced.validate().unwrap_err().contains("udp_pace_mbps"));
    }

    #[test]
    fn loads_multicast_and_partial_timing() {
        let config: NodeConfig = toml::from_str(MULTICAST).unwrap();
        config.validate().unwrap();
        assert_eq!(
            config.multicast_repair(),
            MulticastRepair::SelectiveRecovery
        );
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
        assert_eq!(config.run_duration().unwrap().as_millis(), 10_000);
        assert_eq!(config.proposals, ["vlan20-smoke"]);
    }

    #[test]
    fn repair_multicast_requires_a_distinct_port_and_peer_repair_addresses() {
        let repair = format!(
            "{MULTICAST}\n[transport.repair]\ngroup = \"239.192.0.2:9401\"\ninterface = \"10.30.0.1\"\n"
        );
        let config: NodeConfig = toml::from_str(&repair).unwrap();
        assert!(config.validate().unwrap_err().contains("peer 2"));

        let repair = repair.replace(
            "address = \"10.20.0.2:9400\"",
            "address = \"10.20.0.2:9400\", repair_address = \"10.30.0.2:9401\"",
        );
        toml::from_str::<NodeConfig>(&repair)
            .unwrap()
            .validate()
            .unwrap();
        let same_port = repair.replace("239.192.0.2:9401", "239.192.0.2:9400");
        assert!(
            toml::from_str::<NodeConfig>(&same_port)
                .unwrap()
                .validate()
                .unwrap_err()
                .contains("separate nonzero port")
        );
    }

    #[test]
    fn performance_limits_are_tunable_and_bounded() {
        let config: NodeConfig = toml::from_str(&format!(
            "{UNICAST}\n[performance]\nreplicate_before_sync = true\nreplication_window = 524288\nreplication_window_bytes = 22020096\nuncommitted_bytes = 44040192\nwal_queue_entries = 524288\nwal_queue_bytes = 33556480\nwal_group_entries = 262144\nwal_group_bytes = 16777216\nwal_group_delay_us = 250000\nwal_prepare_ahead = true\nwal_batch_submissions = true"
        ))
        .unwrap();
        config.validate().unwrap();
        assert!(config.performance.replicate_before_sync);
        assert!(config.performance.wal_prepare_ahead);
        assert!(config.performance.wal_batch_submissions);
        assert_eq!(config.performance.replication_window.get(), 524_288);
        assert_eq!(config.performance.wal_queue_entries.get(), 524_288);
        assert_eq!(config.performance.wal_group_entries.get(), 262_144);
        assert_eq!(config.performance.wal_group_delay_us, 250_000);

        for (key, invalid) in [
            ("replication_window", 524_289),
            ("wal_queue_entries", 524_289),
            ("wal_group_entries", super::DEFAULT_QUEUE_ENTRIES + 1),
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
    fn rejects_invalid_multicast_and_oversized_proposals() {
        let mut config: NodeConfig = toml::from_str(MULTICAST).unwrap();
        config.bind.set_port(9401);
        assert_eq!(
            config.validate().unwrap_err(),
            "multicast bind must use 0.0.0.0 and the group port"
        );
        config.bind.set_port(9400);
        config.proposals = vec!["x".repeat(MAX_COMMAND_BYTES + 1)];
        assert!(config.validate().unwrap_err().starts_with("proposal 1 is"));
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
