use std::time::Instant;

use skiff_core::{Message, NodeId, Timer};
use skiff_transport::DatagramTransport;

use crate::snapshot::{Incoming, Offer};

use super::{Application, HistoryReads, IDLE_SLEEP, Persistence, Runtime, RuntimeError};

impl<T: DatagramTransport, S: Persistence, A: Application> Runtime<T, S, A> {
    pub(super) fn poll_snapshots(&mut self) -> Result<(), RuntimeError> {
        // Keep the requested application range stable until it completes.
        // In particular, don't wait for reclamation while its reader is busy.
        if self.node.prefix_read_pending()
            || self.history.as_ref().is_some_and(HistoryReads::in_flight)
        {
            return Ok(());
        }
        if let Some(snapshots) = &mut self.snapshots
            && let Some(incoming) = snapshots
                .poll()
                .map_err(|error| RuntimeError::caused_by("snapshot reception", error))?
        {
            self.install_snapshot(incoming)?;
        }
        self.activate_local_checkpoint()
    }

    fn drain_snapshot_writes(&mut self) -> Result<(), RuntimeError> {
        while !self.storage.snapshot_idle() {
            self.poll_storage(IDLE_SLEEP)?;
        }
        Ok(())
    }

    pub(super) fn activate_local_checkpoint(&mut self) -> Result<(), RuntimeError> {
        let Some(checkpoint) = self.storage.take_prepared_checkpoint() else {
            return Ok(());
        };
        let position = checkpoint.prepared.position();
        if position == self.node.retained_floor() {
            checkpoint.request.complete(Ok(position));
            return Ok(());
        }
        let result: Result<bool, RuntimeError> = (|| {
            self.drain_snapshot_writes()?;
            if let Some(plan) = self.node.plan_local_snapshot(position) {
                self.storage
                    .activate_snapshot(checkpoint.prepared, plan.keep_suffix())?;
                self.node.activate_snapshot(plan);
                if let Some(transfer) = &self.snapshots {
                    transfer.withdraw();
                }
                Ok(true)
            } else {
                Ok(false)
            }
        })();
        checkpoint.request.complete(match &result {
            Ok(true) => Ok(position),
            Ok(false) => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "checkpoint is no longer ahead of the retained log boundary",
            )),
            Err(error) => Err(std::io::Error::other(error.to_string())),
        });
        result.map(|_| ())
    }

    fn install_snapshot(
        &mut self,
        incoming: Incoming<A::SnapshotState>,
    ) -> Result<(), RuntimeError> {
        self.drain_snapshot_writes()?;
        let Incoming {
            leader,
            offer,
            prepared,
            state,
        } = incoming;
        let transfer = self
            .snapshots
            .as_ref()
            .expect("snapshot receiver is configured");
        let Some(plan) = self
            .node
            .plan_snapshot_install(leader, offer.term, offer.position)
        else {
            transfer.release(state);
            return Ok(());
        };
        if let Err(error) = self.storage.activate_snapshot(prepared, plan.keep_suffix()) {
            transfer.release(state);
            return Err(error);
        }
        self.node.activate_snapshot(plan);
        let previous = self.application.install_snapshot(offer.position, state);
        transfer.release(previous);
        self.inbound.clear();
        self.outbound.clear();
        self.timers
            .reset(Timer::Election, self.node.id(), Instant::now());
        // Only the ordinary AppendEntries anchor probe may acknowledge the
        // snapshot. Publication itself carries no peer match credit.
        Ok(())
    }

    pub(super) fn offer_snapshot(
        &mut self,
        recipient: NodeId,
        offer: Offer,
    ) -> Result<(), RuntimeError> {
        let Some(transfer) = &self.snapshots else {
            return Ok(());
        };
        transfer.advertise(recipient, offer);
        self.queue_control(
            recipient,
            &Message::SnapshotOffer {
                term: offer.term,
                position: offer.position,
            },
        )
    }
}
