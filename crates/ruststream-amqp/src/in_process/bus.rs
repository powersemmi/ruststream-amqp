//! [`Bus`]: the shared state of one in-process connection.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};

use ruststream::testing::Coordinator;
use ruststream::{Bytes, RawMessage};

use super::router::{AddressRouter, Delivery, DeliveryReceiver, SubscriptionId};
use crate::address::Routing;
use crate::error::AmqpError;

/// What an in-process connection is: the router every handle on it routes through, the harness
/// coordinator it counts deliveries with, and whether it is still open.
#[derive(Debug, Default)]
pub(crate) struct Bus {
    router: AddressRouter,
    coordinator: OnceLock<Coordinator>,
    closed: AtomicBool,
    /// Names the private reply addresses of requests, as the peer names a dynamic terminus.
    reply_seq: AtomicU64,
    /// The `message-id`s of the callers that a waiting request owns. A server's requests share one
    /// reply address, where the first request with an id is the one found by it.
    message_ids: Mutex<HashSet<Bytes>>,
}

impl Bus {
    pub(crate) fn coordinator(&self) -> Option<&Coordinator> {
        self.coordinator.get()
    }

    /// Installs the harness coordinator. A second install is ignored.
    pub(crate) fn install(&self, coordinator: Coordinator) {
        let _ = self.coordinator.set(coordinator);
    }

    /// `Ok` while the connection is open, and [`AmqpError::NotConnected`] once it has shut down:
    /// the error a live handle reports when it outlived its connection.
    pub(crate) fn ensure_live(&self) -> Result<(), AmqpError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(AmqpError::NotConnected);
        }
        Ok(())
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Shuts the connection down: nothing routes again, and every subscription's stream ends.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.router.close();
    }

    /// Opens a subscription, or refuses once the connection has shut down: the check and the
    /// registration are one step under the router's lock, so shutdown cannot fall between them.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::NotConnected`] once the connection has shut down.
    pub(crate) fn subscribe(
        &self,
        address: String,
        routing: Routing,
    ) -> Result<(SubscriptionId, DeliveryReceiver), AmqpError> {
        self.router
            .subscribe(address, routing, self.coordinator())
            .ok_or(AmqpError::NotConnected)
    }

    /// How many queue and topic subscriptions are attached to `address` now.
    pub(crate) fn termini(&self, address: &str) -> (usize, usize) {
        self.router.termini(address)
    }

    /// Whether the next message published to `address` reaches each subscription attached there,
    /// in attach order.
    pub(crate) fn recipients(&self, address: &str) -> Vec<bool> {
        self.router.recipients(address)
    }

    /// Detaches a subscription, handing back what it held unsettled: what its consumer dropped,
    /// then `pending`, what its consumer never read.
    pub(crate) fn unsubscribe(&self, id: SubscriptionId, pending: Vec<Delivery>) {
        self.router.unsubscribe(id, pending, self.coordinator());
    }

    /// Keeps a delivery its consumer dropped unsettled on its subscription until it detaches.
    pub(crate) fn release(&self, id: SubscriptionId, address: &str, delivery: Delivery) {
        self.router
            .release(id, address, delivery, self.coordinator());
    }

    /// Routes one framed message to the subscriptions on `address`, or refuses once the
    /// connection has shut down, in one step with the routing.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::NotConnected`] once the connection has shut down.
    pub(crate) fn route(&self, address: &str, delivery: &Delivery) -> Result<(), AmqpError> {
        if self.router.publish(address, delivery, self.coordinator()) {
            Ok(())
        } else {
            Err(AmqpError::NotConnected)
        }
    }

    /// Returns a released delivery to its address.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::NotConnected`] once the connection has shut down.
    pub(crate) fn requeue(
        &self,
        id: SubscriptionId,
        address: &str,
        delivery: Delivery,
    ) -> Result<(), AmqpError> {
        if self
            .router
            .requeue(id, address, delivery, self.coordinator())
        {
            Ok(())
        } else {
            Err(AmqpError::NotConnected)
        }
    }

    /// Routes a committed transaction's messages, all of them or none once the connection has
    /// shut down.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::NotConnected`] once the connection has shut down.
    pub(crate) fn route_all(&self, messages: &[(String, Delivery)]) -> Result<(), AmqpError> {
        let messages = messages
            .iter()
            .map(|(address, delivery)| (address.as_str(), delivery));
        if self.router.publish_all(messages, self.coordinator()) {
            Ok(())
        } else {
            Err(AmqpError::NotConnected)
        }
    }

    pub(crate) fn published(&self, address: &str) -> Vec<RawMessage> {
        self.router.published(address)
    }

    /// Whether a request is the first that waits with `message_id`.
    pub(crate) fn own_message_id(&self, message_id: &Bytes) -> bool {
        self.message_ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(message_id.clone())
    }

    /// Lets go of a `message-id` its owner held.
    pub(crate) fn disown_message_id(&self, message_id: &Bytes) {
        self.message_ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(message_id);
    }

    pub(crate) fn next_reply_address(&self) -> String {
        let seq = self.reply_seq.fetch_add(1, Ordering::Relaxed);
        format!("in-process-reply-{seq}")
    }
}
