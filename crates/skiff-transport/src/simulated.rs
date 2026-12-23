//! Deterministic, manually scheduled datagram transport for tests.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::SocketAddr;
use std::rc::Rc;

use crate::{Datagram, DatagramTransport, Error, Frame, ReceivedDatagram, validate_receive_limits};

#[derive(Clone, Debug, Eq, PartialEq)]
/// A datagram waiting for an explicit delivery decision.
pub struct PendingDatagram {
    /// Stable identifier used to deliver, drop, or duplicate this datagram.
    pub id: u64,
    /// Sending endpoint.
    pub source: SocketAddr,
    /// Intended endpoint or multicast group.
    pub destination: SocketAddr,
    /// Datagram payload.
    pub bytes: Frame,
}

#[derive(Default)]
struct State {
    next_id: u64,
    bound: BTreeMap<SocketAddr, VecDeque<ReceivedDatagram>>,
    memberships: BTreeMap<SocketAddr, BTreeSet<SocketAddr>>,
    pending: BTreeMap<u64, PendingDatagram>,
}

#[derive(Clone, Default)]
/// Shared state for a deterministic datagram network.
pub struct SimulatedNetwork {
    state: Rc<RefCell<State>>,
}

impl SimulatedNetwork {
    /// Binds one endpoint in the deterministic network.
    ///
    /// # Errors
    ///
    /// Returns an error when the address is already bound.
    pub fn bind(&self, address: SocketAddr) -> Result<SimulatedTransport, Error> {
        let mut state = self.state.borrow_mut();
        if state.bound.contains_key(&address) {
            return Err(Error::InvalidInput("simulated address is already bound"));
        }
        state.bound.insert(address, VecDeque::new());
        Ok(SimulatedTransport {
            network: self.clone(),
            address,
        })
    }

    #[must_use]
    /// Returns a snapshot of all datagrams awaiting a delivery decision.
    pub fn pending(&self) -> Vec<PendingDatagram> {
        self.state.borrow().pending.values().cloned().collect()
    }

    /// Delivers one pending datagram to its current recipients.
    ///
    /// # Errors
    ///
    /// Returns an error when the datagram ID is unknown.
    pub fn deliver(&self, id: u64) -> Result<(), Error> {
        self.deliver_except(id, &[])
    }

    /// Delivers a datagram after simulating loss at the excluded endpoints.
    ///
    /// # Errors
    ///
    /// Returns an error when the datagram ID is unknown.
    pub fn deliver_except(&self, id: u64, excluded: &[SocketAddr]) -> Result<(), Error> {
        let mut state = self.state.borrow_mut();
        let datagram = state
            .pending
            .remove(&id)
            .ok_or(Error::InvalidInput("unknown simulated datagram"))?;
        let recipients: Vec<_> = if datagram.destination.ip().is_multicast() {
            state
                .memberships
                .get(&datagram.destination)
                .into_iter()
                .flatten()
                .copied()
                .collect()
        } else {
            [datagram.destination].into_iter().collect()
        };
        for recipient in recipients {
            if !excluded.contains(&recipient)
                && let Some(queue) = state.bound.get_mut(&recipient)
            {
                queue.push_back(ReceivedDatagram {
                    source: datagram.source,
                    bytes: datagram.bytes.clone(),
                    truncated: false,
                });
            }
        }
        Ok(())
    }

    /// Drops one pending datagram.
    ///
    /// # Errors
    ///
    /// Returns an error when the datagram ID is unknown.
    pub fn drop_datagram(&self, id: u64) -> Result<(), Error> {
        self.state
            .borrow_mut()
            .pending
            .remove(&id)
            .map(|_| ())
            .ok_or(Error::InvalidInput("unknown simulated datagram"))
    }

    /// Duplicates one pending datagram and returns the new ID.
    ///
    /// # Errors
    ///
    /// Returns an error when the datagram ID is unknown.
    pub fn duplicate(&self, id: u64) -> Result<u64, Error> {
        let mut state = self.state.borrow_mut();
        let mut duplicate = state
            .pending
            .get(&id)
            .cloned()
            .ok_or(Error::InvalidInput("unknown simulated datagram"))?;
        state.next_id += 1;
        duplicate.id = state.next_id;
        state.pending.insert(duplicate.id, duplicate.clone());
        Ok(duplicate.id)
    }
}

/// An endpoint bound within a [`SimulatedNetwork`].
pub struct SimulatedTransport {
    network: SimulatedNetwork,
    address: SocketAddr,
}

impl SimulatedTransport {
    #[must_use]
    /// Returns this endpoint's bound address.
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Joins a simulated IPv4 multicast group.
    ///
    /// # Errors
    ///
    /// Returns an error when `group` is not an IPv4 multicast address.
    pub fn join_multicast(&mut self, group: SocketAddr) -> Result<(), Error> {
        if !group.is_ipv4() || !group.ip().is_multicast() {
            return Err(Error::InvalidInput(
                "group is not an IPv4 multicast address",
            ));
        }
        self.network
            .state
            .borrow_mut()
            .memberships
            .entry(group)
            .or_default()
            .insert(self.address);
        Ok(())
    }
}

impl Drop for SimulatedTransport {
    fn drop(&mut self) {
        let mut state = self.network.state.borrow_mut();
        state.bound.remove(&self.address);
        for members in state.memberships.values_mut() {
            members.remove(&self.address);
        }
    }
}

impl DatagramTransport for SimulatedTransport {
    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<usize, Error> {
        let mut state = self.network.state.borrow_mut();
        for datagram in datagrams {
            state.next_id += 1;
            let pending = PendingDatagram {
                id: state.next_id,
                source: self.address,
                destination: datagram.destination,
                bytes: datagram.bytes.clone(),
            };
            state.pending.insert(pending.id, pending);
        }
        Ok(datagrams.len())
    }

    fn try_receive(
        &mut self,
        max_datagrams: usize,
        max_datagram_bytes: usize,
    ) -> Result<Vec<ReceivedDatagram>, Error> {
        validate_receive_limits(max_datagrams, max_datagram_bytes)?;
        let mut state = self.network.state.borrow_mut();
        let queue = state
            .bound
            .get_mut(&self.address)
            .expect("bound transport remains registered");
        if queue.is_empty() {
            return Err(Error::WouldBlock);
        }
        let mut received = Vec::with_capacity(max_datagrams);
        while received.len() < max_datagrams {
            let Some(mut datagram) = queue.pop_front() else {
                break;
            };
            if datagram.bytes.len() > max_datagram_bytes {
                datagram.bytes = datagram.bytes.slice(0..max_datagram_bytes);
                datagram.truncated = true;
            }
            received.push(datagram);
        }
        Ok(received)
    }
}
