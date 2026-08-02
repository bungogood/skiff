use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use clap::{Parser, ValueEnum};
use skiff_core::NodeId;
use skiff_transport::protocol::MAX_COMMAND_BYTES;

#[derive(Debug, Parser)]
#[command(about = "Run one Skiff consensus node")]
pub(crate) struct Cli {
    #[arg(long)]
    pub(crate) node_id: NodeId,
    #[arg(long)]
    pub(crate) bind: SocketAddr,
    #[arg(long, value_enum, default_value_t = TransportArg::UdpUnicast)]
    pub(crate) transport: TransportArg,
    #[arg(long, requires = "multicast_interface")]
    pub(crate) multicast_group: Option<SocketAddrV4>,
    #[arg(long, requires = "multicast_group")]
    pub(crate) multicast_interface: Option<Ipv4Addr>,
    #[arg(long = "peer", required = true)]
    pub(crate) peers: Vec<PeerArg>,
    #[arg(long)]
    pub(crate) data_dir: PathBuf,
    #[arg(long, default_value_t = 300)]
    election_timeout_min_ms: u64,
    #[arg(long, default_value_t = 600)]
    election_timeout_max_ms: u64,
    #[arg(long, default_value_t = 100)]
    heartbeat_interval_ms: u64,
    #[arg(long)]
    run_duration_ms: Option<u64>,
    #[arg(long = "propose")]
    pub(crate) proposals: Vec<String>,
}

impl Cli {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.node_id == 0 {
            return Err("node ID must be nonzero".into());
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
                    return Err("multicast options require --transport udp-multicast".into());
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
            .ok_or("udp-multicast requires --multicast-group")?;
        let interface = self
            .multicast_interface
            .ok_or("udp-multicast requires --multicast-interface")?;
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

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub(crate) enum TransportArg {
    #[default]
    UdpUnicast,
    UdpMulticast,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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

    use super::{Cli, PeerArg, TransportArg};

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
    fn validates_unique_peers_and_timeouts() {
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
            cli.validate().unwrap_err(),
            "peer IDs and addresses must be unique"
        );
    }

    #[test]
    fn defaults_to_udp_unicast() {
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
        ])
        .unwrap();

        assert_eq!(cli.transport, TransportArg::UdpUnicast);
        cli.validate().unwrap();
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

        cli.validate().unwrap();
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

        assert!(cli.validate().is_err());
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
            cli.validate().unwrap_err(),
            format!(
                "proposal 1 is {} bytes; maximum is {MAX_COMMAND_BYTES} bytes",
                MAX_COMMAND_BYTES + 1
            )
        );
    }
}
