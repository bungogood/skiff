use std::collections::BTreeSet;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use clap::{Args, Parser, ValueEnum};
use serde::Deserialize;
use skiff_core::NodeId;
use skiff_transport::protocol::MAX_COMMAND_BYTES;

#[derive(Debug, Parser)]
#[command(about = "Run one Skiff consensus node")]
pub(crate) struct Cli {
    /// Load node settings from a TOML file instead of command-line flags.
    #[arg(long, value_name = "FILE", exclusive = true)]
    config: Option<PathBuf>,
    #[command(flatten)]
    settings: Settings,
}

impl Cli {
    pub(crate) fn load(self) -> Result<NodeConfig, String> {
        let Some(path) = self.config else {
            return self.settings.resolve();
        };

        let source = fs::read_to_string(&path)
            .map_err(|err| format!("cannot read config {}: {err}", path.display()))?;
        let settings: Settings = toml::from_str(&source)
            .map_err(|err| format!("cannot parse config {}: {err}", path.display()))?;
        let mut config = settings
            .resolve()
            .map_err(|err| format!("invalid config {}: {err}", path.display()))?;
        if let Some(parent) = path.parent() {
            config.data_dir = parent.join(config.data_dir);
        }
        Ok(config)
    }
}

#[derive(Args, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[arg(long, required_unless_present = "config")]
    node_id: Option<NodeId>,
    #[arg(long, required_unless_present = "config")]
    bind: Option<SocketAddr>,
    #[arg(long, value_enum)]
    transport: Option<TransportArg>,
    #[arg(long)]
    multicast_group: Option<SocketAddrV4>,
    #[arg(long)]
    multicast_interface: Option<Ipv4Addr>,
    #[arg(long = "peer", required_unless_present = "config")]
    #[serde(default)]
    peers: Vec<PeerArg>,
    #[arg(long, required_unless_present = "config")]
    data_dir: Option<PathBuf>,
    #[arg(long)]
    election_timeout_min_ms: Option<u64>,
    #[arg(long)]
    election_timeout_max_ms: Option<u64>,
    #[arg(long)]
    heartbeat_interval_ms: Option<u64>,
    #[arg(long)]
    run_duration_ms: Option<u64>,
    #[arg(long = "propose")]
    #[serde(default)]
    proposals: Vec<String>,
}

impl Settings {
    fn resolve(self) -> Result<NodeConfig, String> {
        let config = NodeConfig {
            node_id: self.node_id.ok_or("node_id is required")?,
            bind: self.bind.ok_or("bind is required")?,
            transport: self.transport.unwrap_or_default(),
            multicast_group: self.multicast_group,
            multicast_interface: self.multicast_interface,
            peers: self.peers,
            data_dir: self.data_dir.ok_or("data_dir is required")?,
            election_timeout_min_ms: self.election_timeout_min_ms.unwrap_or(300),
            election_timeout_max_ms: self.election_timeout_max_ms.unwrap_or(600),
            heartbeat_interval_ms: self.heartbeat_interval_ms.unwrap_or(100),
            run_duration_ms: self.run_duration_ms,
            proposals: self.proposals,
        };
        config.validate()?;
        Ok(config)
    }
}

#[derive(Debug)]
pub(crate) struct NodeConfig {
    pub(crate) node_id: NodeId,
    pub(crate) bind: SocketAddr,
    pub(crate) transport: TransportArg,
    pub(crate) multicast_group: Option<SocketAddrV4>,
    pub(crate) multicast_interface: Option<Ipv4Addr>,
    pub(crate) peers: Vec<PeerArg>,
    pub(crate) data_dir: PathBuf,
    election_timeout_min_ms: u64,
    election_timeout_max_ms: u64,
    heartbeat_interval_ms: u64,
    run_duration_ms: Option<u64>,
    pub(crate) proposals: Vec<String>,
}

impl NodeConfig {
    fn validate(&self) -> Result<(), String> {
        if self.node_id == 0 {
            return Err("node ID must be nonzero".into());
        }
        if self.peers.is_empty() {
            return Err("at least one peer is required".into());
        }
        if self.election_timeout_min_ms == 0
            || self.election_timeout_min_ms > self.election_timeout_max_ms
            || self.election_timeout_max_ms > 60_000
            || self.heartbeat_interval_ms == 0
            || self.heartbeat_interval_ms >= self.election_timeout_min_ms
        {
            return Err(
                "election timeouts must be positive and at most 60000 ms; heartbeat must be shorter"
                    .into(),
            );
        }
        if self.run_duration_ms == Some(0) {
            return Err("run duration must be positive".into());
        }
        match self.transport {
            TransportArg::UdpUnicast => {
                if self.multicast_group.is_some() || self.multicast_interface.is_some() {
                    return Err("multicast options require the udp-multicast transport".into());
                }
            }
            TransportArg::UdpMulticast => self.validate_multicast()?,
        }
        if let Some((index, proposal)) = self
            .proposals
            .iter()
            .enumerate()
            .find(|(_, proposal)| proposal.len() > MAX_COMMAND_BYTES)
        {
            return Err(format!(
                "proposal {} is {} bytes; maximum is {MAX_COMMAND_BYTES} bytes",
                index + 1,
                proposal.len()
            ));
        }

        let mut ids = BTreeSet::new();
        let mut addresses = BTreeSet::new();
        for peer in &self.peers {
            if peer.id == 0 || peer.id == self.node_id {
                return Err("peer IDs must be nonzero and differ from the local node".into());
            }
            if peer.address == self.bind {
                return Err("peer addresses must differ from the local bind address".into());
            }
            if !ids.insert(peer.id) || !addresses.insert(peer.address) {
                return Err("peer IDs and addresses must be unique".into());
            }
        }
        Ok(())
    }

    fn validate_multicast(&self) -> Result<(), String> {
        let group = self
            .multicast_group
            .ok_or("udp-multicast requires a multicast group")?;
        let interface = self
            .multicast_interface
            .ok_or("udp-multicast requires a multicast interface")?;
        if !matches!(self.bind.ip(), IpAddr::V4(ip) if ip.is_unspecified()) {
            return Err("udp-multicast requires an IPv4 wildcard bind such as 0.0.0.0:9000".into());
        }
        if self.bind.port() == 0 || self.bind.port() != group.port() {
            return Err("multicast bind and group ports must be equal and nonzero".into());
        }
        if !group.ip().is_multicast() {
            return Err("multicast group must be an IPv4 multicast address".into());
        }
        if interface.is_unspecified() || interface.is_multicast() || interface.is_broadcast() {
            return Err("multicast interface must be an explicit unicast IPv4 address".into());
        }
        if self.peers.iter().any(|peer| {
            !matches!(peer.address.ip(), IpAddr::V4(ip) if !ip.is_unspecified() && !ip.is_multicast())
                || peer.address.port() != group.port()
        }) {
            return Err(
                "udp-multicast peers must use unicast IPv4 addresses on the group port".into(),
            );
        }
        Ok(())
    }

    pub(crate) fn election_timeout_range(&self) -> (Duration, Duration) {
        (
            Duration::from_millis(self.election_timeout_min_ms),
            Duration::from_millis(self.election_timeout_max_ms),
        )
    }

    pub(crate) fn heartbeat_interval(&self) -> Duration {
        Duration::from_millis(self.heartbeat_interval_ms)
    }

    pub(crate) fn run_duration(&self) -> Option<Duration> {
        self.run_duration_ms.map(Duration::from_millis)
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum TransportArg {
    #[default]
    UdpUnicast,
    UdpMulticast,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct PeerArg {
    pub(crate) id: NodeId,
    pub(crate) address: SocketAddr,
}

impl FromStr for PeerArg {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (id, address) = value
            .split_once('@')
            .ok_or_else(|| "peer must use ID@IP:PORT".to_owned())?;
        if id.is_empty() || address.is_empty() || address.contains('@') {
            return Err("peer must use ID@IP:PORT".into());
        }
        Ok(Self {
            id: id.parse().map_err(|_| "peer ID is invalid".to_owned())?,
            address: address
                .parse()
                .map_err(|_| "peer address is invalid".to_owned())?,
        })
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use skiff_transport::protocol::MAX_COMMAND_BYTES;

    use super::{Cli, PeerArg, Settings, TransportArg};

    #[test]
    fn parses_ipv4_and_ipv6_peers() {
        assert_eq!(
            "2@127.0.0.1:9002".parse::<PeerArg>().unwrap(),
            PeerArg {
                id: 2,
                address: "127.0.0.1:9002".parse().unwrap(),
            }
        );
        assert_eq!(
            "3@[::1]:9003".parse::<PeerArg>().unwrap().address,
            "[::1]:9003".parse().unwrap()
        );
    }

    #[test]
    fn rejects_malformed_peer() {
        assert!("2:127.0.0.1:9002".parse::<PeerArg>().is_err());
        assert!("x@127.0.0.1:9002".parse::<PeerArg>().is_err());
        assert!("2@invalid".parse::<PeerArg>().is_err());
        assert!("2@127.0.0.1:9002@extra".parse::<PeerArg>().is_err());
    }

    #[test]
    fn rejects_duplicate_peers() {
        let cli = Cli::try_parse_from([
            "skiff-node",
            "--node-id",
            "1",
            "--bind",
            "127.0.0.1:9001",
            "--peer",
            "2@127.0.0.1:9002",
            "--peer",
            "2@127.0.0.1:9003",
            "--data-dir",
            "/tmp/skiff-test",
        ])
        .unwrap();
        assert_eq!(
            cli.load().unwrap_err(),
            "peer IDs and addresses must be unique"
        );
    }

    #[test]
    fn defaults_to_udp_unicast() {
        let config = Cli::try_parse_from([
            "skiff-node",
            "--node-id",
            "1",
            "--bind",
            "127.0.0.1:9001",
            "--peer",
            "2@127.0.0.1:9002",
            "--data-dir",
            "/tmp/skiff-test",
        ])
        .unwrap()
        .load()
        .unwrap();

        assert_eq!(config.transport, TransportArg::UdpUnicast);
    }

    #[test]
    fn validates_udp_multicast_addresses() {
        let cli = Cli::try_parse_from([
            "skiff-node",
            "--node-id",
            "1",
            "--bind",
            "0.0.0.0:9000",
            "--transport",
            "udp-multicast",
            "--multicast-group",
            "239.192.0.1:9000",
            "--multicast-interface",
            "192.0.2.1",
            "--peer",
            "2@192.0.2.2:9000",
            "--data-dir",
            "/tmp/skiff-test",
        ])
        .unwrap();

        cli.load().unwrap();
    }

    #[test]
    fn rejects_multicast_without_wildcard_matching_port() {
        let cli = Cli::try_parse_from([
            "skiff-node",
            "--node-id",
            "1",
            "--bind",
            "192.0.2.1:9001",
            "--transport",
            "udp-multicast",
            "--multicast-group",
            "239.192.0.1:9000",
            "--multicast-interface",
            "192.0.2.1",
            "--peer",
            "2@192.0.2.2:9000",
            "--data-dir",
            "/tmp/skiff-test",
        ])
        .unwrap();

        assert!(cli.load().is_err());
    }

    #[test]
    fn rejects_oversized_initial_proposal() {
        let proposal = "x".repeat(MAX_COMMAND_BYTES + 1);
        let cli = Cli::try_parse_from([
            "skiff-node",
            "--node-id",
            "1",
            "--bind",
            "127.0.0.1:9001",
            "--peer",
            "2@127.0.0.1:9002",
            "--data-dir",
            "/tmp/skiff-test",
            "--propose",
            &proposal,
        ])
        .unwrap();

        assert_eq!(
            cli.load().unwrap_err(),
            format!(
                "proposal 1 is {} bytes; maximum is {MAX_COMMAND_BYTES} bytes",
                MAX_COMMAND_BYTES + 1
            )
        );
    }

    #[test]
    fn loads_multicast_settings_from_toml() {
        let settings: Settings = toml::from_str(
            r#"
            node_id = 1
            bind = "0.0.0.0:9400"
            data_dir = "data"
            transport = "udp-multicast"
            multicast_group = "239.192.0.1:9400"
            multicast_interface = "10.20.0.1"
            election_timeout_min_ms = 900
            election_timeout_max_ms = 1800
            run_duration_ms = 10_000
            proposals = ["vlan20-smoke"]

            [[peers]]
            id = 2
            address = "10.20.0.2:9400"
            "#,
        )
        .unwrap();
        let config = settings.resolve().unwrap();

        assert_eq!(config.transport, TransportArg::UdpMulticast);
        assert_eq!(config.peers[0].address, "10.20.0.2:9400".parse().unwrap());
        let (min, max) = config.election_timeout_range();
        assert_eq!((min.as_millis(), max.as_millis()), (900, 1800));
        assert_eq!(config.heartbeat_interval().as_millis(), 100);
        assert_eq!(config.run_duration().unwrap().as_millis(), 10_000);
        assert_eq!(config.proposals, ["vlan20-smoke"]);
    }

    #[test]
    fn rejects_unknown_settings_and_empty_peer_lists() {
        let source = r#"
            node_id = 1
            bind = "127.0.0.1:9001"
            data_dir = "data"
        "#;
        let settings: Settings = toml::from_str(source).unwrap();
        assert_eq!(
            settings.resolve().unwrap_err(),
            "at least one peer is required"
        );
        assert!(toml::from_str::<Settings>(&format!("{source}\npeer = []")).is_err());
    }

    #[test]
    fn config_flag_replaces_inline_settings() {
        assert!(Cli::try_parse_from(["skiff-node", "--config", "node.toml"]).is_ok());
        assert!(
            Cli::try_parse_from(["skiff-node", "--config", "node.toml", "--node-id", "1"]).is_err()
        );
    }
}
