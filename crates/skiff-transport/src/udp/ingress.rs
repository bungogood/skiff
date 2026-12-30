use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::net::{Ipv4Addr, SocketAddrV4};

use crate::bypass::Receiver;
use crate::{Frame, ReceivedDatagram, protocol::MAX_DATAGRAM_BYTES};

pub(super) struct MulticastRx {
    group: SocketAddrV4,
    receiver: Receiver,
    // An empty slot is an oversized datagram; it still consumes poll credit.
    pending: VecDeque<Option<ReceivedDatagram>>,
}

impl fmt::Debug for MulticastRx {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MulticastRx")
            .field("group", &self.group)
            .finish_non_exhaustive()
    }
}

impl MulticastRx {
    pub(super) fn new(group: SocketAddrV4, receiver: Receiver) -> Self {
        Self {
            group,
            receiver,
            pending: VecDeque::new(),
        }
    }

    pub(super) fn receive(
        &mut self,
        limit: usize,
        output: &mut VecDeque<ReceivedDatagram>,
    ) -> io::Result<usize> {
        if output.len() < limit && self.pending.is_empty() {
            for frame in self.receiver.receive()? {
                if let Some((source, data)) = multicast_udp(frame, self.group)
                    && !crate::protocol::snapshot_offer_frame(data)
                {
                    self.pending
                        .push_back(
                            (data.len() <= MAX_DATAGRAM_BYTES).then(|| ReceivedDatagram {
                                source: source.into(),
                                bytes: Frame::copy_from_slice(data),
                            }),
                        );
                }
            }
        }
        let count = (limit - output.len()).min(self.pending.len());
        let before = output.len();
        output.extend(self.pending.drain(..count).flatten());
        Ok(count - (output.len() - before))
    }
}

fn multicast_udp(frame: &[u8], group: SocketAddrV4) -> Option<(SocketAddrV4, &[u8])> {
    // This backend accepts the same untagged, unfragmented IPv4 flow as the
    // lab XDP program. The kernel still handles VLAN and other traffic.
    let (_, packet) = frame.split_at_checked(14)?;
    if frame[12..14] != [8, 0] {
        return None;
    }
    let (ip, rest) = packet.split_at_checked(20)?;
    let ip_len = usize::from(u16::from_be_bytes([ip[2], ip[3]]));
    if ip[0] != 0x45
        || ip[9] != 17
        || ip[16..20] != group.ip().octets()
        || u16::from_be_bytes([ip[6], ip[7]]) & 0xbfff != 0
        || !valid_checksum(checksum_words(ip))
    {
        return None;
    }
    let udp = rest.get(..ip_len.checked_sub(ip.len())?)?;
    let (header, data) = udp.split_at_checked(8)?;
    let destination = u16::from_be_bytes([header[2], header[3]]);
    let length = u16::from_be_bytes([header[4], header[5]]);
    if destination != group.port() || usize::from(length) != udp.len() {
        return None;
    }
    // IPv4 permits a zero UDP checksum. When it is present, include the
    // pseudo-header so bypass rejects datagrams the UDP socket would drop.
    if header[6..8] != [0, 0] {
        let sum = checksum_words(&ip[12..20]) + 17 + u32::from(length) + checksum_words(udp);
        if !valid_checksum(sum) {
            return None;
        }
    }
    let peer = Ipv4Addr::new(ip[12], ip[13], ip[14], ip[15]);
    let source = u16::from_be_bytes([header[0], header[1]]);
    Some((SocketAddrV4::new(peer, source), data))
}

fn checksum_words(bytes: &[u8]) -> u32 {
    let (words, tail) = bytes.as_chunks::<2>();
    let sum = words
        .iter()
        .map(|word| u32::from(u16::from_be_bytes(*word)))
        .sum::<u32>();
    sum + tail.first().map_or(0, |byte| u32::from(*byte) << 8)
}

fn valid_checksum(sum: u32) -> bool {
    sum != 0 && sum.is_multiple_of(u32::from(u16::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_checksum(bytes: &mut [u8], offset: usize, sum: u32) {
        let checksum = u16::try_from(u32::from(u16::MAX) - sum % u32::from(u16::MAX)).unwrap();
        bytes[offset..offset + 2].copy_from_slice(&checksum.to_be_bytes());
    }

    #[test]
    fn accepts_only_complete_checksummed_datagrams_for_the_configured_flow() {
        let group = SocketAddrV4::new(Ipv4Addr::new(239, 192, 0, 1), 19_200);
        let mut frame = [0; 45];
        frame[12..14].copy_from_slice(&[8, 0]);
        let (ip, udp) = frame[14..].split_at_mut(20);
        ip[0] = 0x45;
        ip[2..4].copy_from_slice(&31_u16.to_be_bytes());
        ip[9] = 17;
        ip[12..16].copy_from_slice(&[10, 0, 0, 2]);
        ip[16..20].copy_from_slice(&group.ip().octets());
        write_checksum(ip, 10, checksum_words(ip));
        udp[0..2].copy_from_slice(&19_200_u16.to_be_bytes());
        udp[2..4].copy_from_slice(&group.port().to_be_bytes());
        udp[4..6].copy_from_slice(&11_u16.to_be_bytes());
        udp[8..].copy_from_slice(b"odd");
        write_checksum(
            udp,
            6,
            checksum_words(&ip[12..20]) + 17 + 11 + checksum_words(udp),
        );

        let (source, payload) = multicast_udp(&frame, group).unwrap();
        assert_eq!(source, "10.0.0.2:19200".parse().unwrap());
        assert_eq!(payload, b"odd");
        assert!(multicast_udp(&frame[..44], group).is_none());
        assert!(multicast_udp(&frame, SocketAddrV4::new(*group.ip(), 19_201)).is_none());
        frame[44] ^= 1;
        assert!(multicast_udp(&frame, group).is_none());
        frame[44] ^= 1;
        frame[14 + 10] ^= 1;
        assert!(multicast_udp(&frame, group).is_none());
    }
}
