//! Transactional publishing over `AMQP` 1.0 transactional posting, behind the `transaction`
//! feature.
//!
//! The publisher implements both transaction kinds: the borrowed [`TransactionalPublisher`] (one
//! broker-side transaction per handle) and the owned
//! [`OwnedTransactions`](ruststream::OwnedTransactions) (a transaction of its own per call, any
//! number open at once). The scope is deliberate: the client's transactional *posting* path is
//! the one its author documents as tested, so transactional retirement (acks) and acquisition
//! stay out.

// Without the `testing` feature a connection link has one variant, so a `match` on it has a
// single arm; the matches stay so that the in-process arm has its place when the feature is on.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use std::fmt;
use std::future::{Future, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use fe2o3_amqp::link::{DetachError, ErrorRecovery, LinkStateError};
use fe2o3_amqp::transaction::{
    ControllerSendError, OwnedDischargeError, OwnedTransaction, PostError, TransactionDischarge,
    TransactionPosting,
};
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::{
    FromFramework, OutgoingFor, PairError, PublishOutcome, PublishPolicy, Publisher, Take,
    TransactionalPublisher,
};

#[cfg(feature = "asyncapi")]
use crate::bindings;
use tokio::sync::Mutex;

use crate::broker::{AmqpCore, ConnectedAmqpBroker, Link};
use crate::error::AmqpError;
#[cfg(feature = "testing")]
use crate::in_process::TxnBuffer;
use crate::message::{fill, framed, keep};
use crate::publisher::accepted;
use crate::sender_links::{SendFailure, stops_the_session};
use crate::session::{Ended, Watch, session_end};

mod owned;

pub use owned::AmqpTransaction;

/// The publish policy for [`AmqpTxnPublisher`]: names the transactional publishing mode as a
/// distinct policy type, so the plain publisher carries no transactional surface at all.
///
/// # Examples
///
/// In the prelude it is `TransactionalPublish`. The three invoices below become visible together,
/// on the commit:
///
/// ```
/// # mod demo {
/// use std::io;
///
/// use ruststream_amqp::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, Serialize, Outgoing)]
/// #[outgoing(name = "invoices")]
/// struct Invoice {
///     id: u64,
/// }
///
/// #[subscriber(AmqpAddress::queue("invoices"))]
/// async fn handle(invoice: &Invoice) -> HandlerOutcome {
///     tracing::info!(invoice.id, "received");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(
///         AmqpBroker::new("amqp://localhost:5672"),
///         |b| {
///             b.after_startup(
///                 TransactionalPublish,
///                 async move |publisher| -> io::Result<()> {
///                     publisher.begin_transaction().await.map_err(io::Error::other)?;
///                     for id in 1..=3_u64 {
///                         if let Err(error) = publisher.message(&Invoice { id }).publish().await {
///                             publisher.abort().await.map_err(io::Error::other)?;
///                             return Err(io::Error::other(error));
///                         }
///                     }
///                     publisher.commit().await.map_err(io::Error::other)
///                 },
///             )
///             .include(handle)
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, Default)]
#[must_use]
pub struct AmqpTransactionalPublish;

impl PublishPolicy<ConnectedAmqpBroker> for AmqpTransactionalPublish {
    type Live = AmqpTxnPublisher;

    fn pair(
        self,
        connected: &ConnectedAmqpBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(connected.transactional_publisher()))
    }

    /// The sender link this policy attaches puts its target on the destination the document
    /// reports, and the extension names that node address.
    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        bindings::target(channel)
    }

    /// A send here is posted under a broker-side transaction and becomes visible on the commit,
    /// which is the one thing this operation does differently from a plain publish. How the send
    /// is posted does not vary with the destination, so the name is not read here.
    #[cfg(feature = "asyncapi")]
    fn operation_bindings(&self, _channel: &str) -> Bindings {
        bindings::transactional_posting()
    }

    #[cfg(feature = "asyncapi")]
    fn reply_address_location(&self) -> Option<&'static str> {
        Some(bindings::REPLY_ADDRESS_LOCATION)
    }
}

impl ConnectedAmqpBroker {
    /// A transactional publisher from the connected form; synchronous, the transaction is
    /// declared by `begin_transaction`.
    #[must_use]
    pub fn transactional_publisher(&self) -> AmqpTxnPublisher {
        let transport = match &self.link {
            Link::Amqp(core) => Transport::Amqp(AmqpTxn {
                core: Arc::clone(core),
                txn: Mutex::new(None),
            }),
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => Transport::InProcess(TxnBuffer::new(Arc::clone(bus))),
        };
        AmqpTxnPublisher {
            transport: Arc::new(transport),
        }
    }
}

/// A publisher whose messages between `begin_transaction` and `commit` become visible
/// atomically, over the protocol's transactional state.
///
/// `begin_transaction`, `commit` and `abort` are the borrowed transaction kind: the handle carries
/// at most one broker-side transaction, a second `begin_transaction` while one is open errors,
/// and `commit`/`abort` with no open transaction error - never a silent no-op. Workers that share
/// the handle open owned transactions instead: each
/// [`transaction`](ruststream::OwnedTransactions::transaction) call returns an
/// [`AmqpTransaction`] of its own.
///
/// A clone is the same handle: it shares the connection and the borrowed transaction, so a
/// message a clone publishes between `begin_transaction` and `commit` joins the open one.
///
/// # Cancel safety
///
/// A dropped publish may still arrive, whatever its size. Inside a transaction it may be part of
/// the commit, and publishing the message again may then deliver it twice.
#[derive(Clone)]
pub struct AmqpTxnPublisher {
    // Shared so that a clone, which a handler makes to carry the publisher into a continuation,
    // sees the transaction the handle opened. Cloning costs a reference count, never a publish.
    transport: Arc<Transport>,
}

/// What a transactional publisher posts over: a controller on the live connection, or, under the
/// `testing` feature, the in-process transport's buffer.
///
/// Without the feature there is one variant, so the type is the live state itself.
// The live state is the larger variant on purpose: it is the one a production build has, and
// boxing it would put an allocation on the service's own path to shrink a test build.
#[cfg_attr(feature = "testing", allow(clippy::large_enum_variant))]
enum Transport {
    Amqp(AmqpTxn),
    #[cfg(feature = "testing")]
    InProcess(TxnBuffer),
}

#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<Transport>() == size_of::<AmqpTxn>());

/// The live state: the connection, and the broker-side transaction open on it.
struct AmqpTxn {
    core: Arc<AmqpCore>,
    txn: Mutex<Option<Declaration>>,
}

impl fmt::Debug for AmqpTxnPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AmqpTxnPublisher").finish_non_exhaustive()
    }
}

impl Publisher for AmqpTxnPublisher {
    /// The `AMQP` 1.0 body owns its bytes: the `data` section is a `Binary`, which is a vector
    /// the client keeps until the transfer is settled.
    type Payload = Take;
    type Error = AmqpError;

    /// The same empty settings as the plain publisher: a transactional post carries the message
    /// and the transactional state, and this crate adds no `header` section to either.
    type Options = ();

    /// A refusal before the client takes the message hands it back, as on [`AmqpPublisher`].
    ///
    /// [`AmqpPublisher`]: crate::AmqpPublisher
    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Take>,
        _options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> PublishOutcome<'msg, AmqpError, Take> {
        let live = match &*self.transport {
            Transport::Amqp(live) => live,
            #[cfg(feature = "testing")]
            Transport::InProcess(buffer) => return buffer.publish(msg),
        };
        let ((), msg) = keep(live.core.ensure_open(), msg)?;
        let address = msg.name();
        let (mut message, msg) = keep(framed(&msg, None), msg)?;
        let (sender, msg) = keep(live.core.sender_for(address).await, msg)?;
        let txn = live.txn.lock().await;
        let alive = txn.as_ref().map_or(Ok(()), |txn| txn.ensure_alive(address));
        let ((), msg) = keep(alive, msg)?;
        fill(&mut message, msg);

        if let Some(txn) = txn.as_ref() {
            // A post keeps the link until its outcome has come, unlike a plain publish: the
            // transaction's lock holds one post at a time anyway, so there is nothing to overlap.
            let outcome = sender
                .send(address, async |sender| {
                    let outcome = txn.txn.post(sender, message).await.map_err(post_failure)?;
                    Ok(ready(Ok(outcome)))
                })
                .await?;
            Ok(accepted(outcome, address)?)
        } else {
            drop(txn);
            Ok(crate::publisher::send_message(&sender, address, message).await?)
        }
    }
}

/// A transaction the broker has declared, with the word of its session's end.
struct Declaration {
    txn: OwnedTransaction,
    ended: Ended,
    /// Set once the session that carried the transaction is over.
    lost: Arc<AtomicBool>,
}

impl Declaration {
    /// Refuses a post once the transaction is gone with its session: the link a publish gets by
    /// then is on another session, where the transaction's id means nothing.
    fn ensure_alive(&self, address: &str) -> Result<(), AmqpError> {
        if self.lost.load(Ordering::Acquire) {
            return Err(AmqpError::Publish {
                address: address.to_owned(),
                source: Box::from("the transaction was lost with the session that carried it"),
            });
        }
        Ok(())
    }

    async fn commit(mut self) -> Result<(), AmqpError> {
        until_ended(self.txn.commit(), &mut self.ended, discharge_stopped).await
    }

    async fn rollback(mut self) -> Result<(), AmqpError> {
        until_ended(self.txn.rollback(), &mut self.ended, discharge_stopped).await
    }
}

fn discharge_stopped(error: &OwnedDischargeError) -> bool {
    match error {
        OwnedDischargeError::ControllerSendError(error) => send_stopped(error),
        OwnedDischargeError::DetachError(error) => {
            matches!(error, DetachError::SessionStopped(_))
        }
    }
}

fn send_stopped(error: &ControllerSendError) -> bool {
    match error {
        ControllerSendError::LinkStateError(e) => stops_the_session(e.recovery()),
        ControllerSendError::Detached(e) => matches!(e, DetachError::SessionStopped(_)),
        _ => false,
    }
}

/// Runs a round trip on a control link until the broker answers or the session ends. A failure
/// `stopped` recognises as the session's end returns once the session's owner has told of it, as a
/// publish does.
async fn until_ended<T, E>(
    call: impl Future<Output = Result<T, E>>,
    ended: &mut Ended,
    stopped: impl FnOnce(&E) -> bool,
) -> Result<T, AmqpError>
where
    E: fmt::Display,
{
    let failed = tokio::select! {
        biased;
        answer = call => match answer {
            Ok(value) => return Ok(value),
            Err(failed) => failed,
        },
        why = session_end(ended) => return Err(AmqpError::Transaction(
            LinkStateError::SessionStopped(why).to_string(),
        )),
    };
    if stopped(&failed) {
        session_end(ended).await;
    }
    Err(AmqpError::Transaction(failed.to_string()))
}

/// Why a post failed, and whether the link it went over is gone with it.
fn post_failure(error: PostError) -> SendFailure {
    let recovery = match &error {
        PostError::LinkStateError(e) => e.recovery(),
        PostError::Detached(e) => e.recovery(),
        _ => ErrorRecovery::UseLink,
    };
    SendFailure::new(error, recovery)
}

/// Declares a broker-side transaction on a control link of its own, which the transaction owns
/// and closes when it is discharged.
///
/// That close, and the one of an undischarged transaction being dropped, are the client's: it does
/// not look whether the broker has detached the control link, and the crate cannot do it for it.
async fn declare(core: &AmqpCore) -> Result<Declaration, AmqpError> {
    let (controller, Watch { mut ended, lost }) = core
        .session
        .attach_controller(core.link_name("txn"))
        .await
        .map_err(|e| AmqpError::Transaction(e.to_string()))?;
    let mut txn = until_ended(
        OwnedTransaction::declare_with_controller(controller, None),
        &mut ended,
        send_stopped,
    )
    .await?;
    // The client rolls back a transaction dropped undischarged from its destructor, waiting on
    // the outcome with a blocking sleep of up to seconds, on whichever runtime thread drops it.
    // Here that happens when a discharge failed and no outcome comes, or when a publisher goes
    // away holding an open transaction, so the rollback is sent without the wait.
    txn.set_rollback_on_drop_trials(0);
    Ok(Declaration { txn, ended, lost })
}

impl TransactionalPublisher for AmqpTxnPublisher {
    // The slot guard intentionally spans the declare so two begins cannot race an open slot.
    #[allow(clippy::significant_drop_tightening)]
    async fn begin_transaction(&self) -> Result<(), Self::Error> {
        let live = match &*self.transport {
            Transport::Amqp(live) => live,
            #[cfg(feature = "testing")]
            Transport::InProcess(buffer) => return buffer.begin(),
        };
        live.core.ensure_open()?;
        let mut slot = live.txn.lock().await;
        if slot.is_some() {
            // A rejected begin leaves the open transaction untouched, per the trait contract.
            return Err(AmqpError::Transaction(
                "a transaction is already open on this publisher".into(),
            ));
        }
        let txn = declare(&live.core).await?;
        *slot = Some(txn);
        Ok(())
    }

    async fn commit(&self) -> Result<(), Self::Error> {
        let live = match &*self.transport {
            Transport::Amqp(live) => live,
            #[cfg(feature = "testing")]
            Transport::InProcess(buffer) => return buffer.commit(),
        };
        let txn = live.txn.lock().await.take().ok_or_else(|| {
            AmqpError::Transaction("no transaction is open on this publisher".into())
        })?;
        // A failed discharge has still consumed the transaction: the slot stays empty and the
        // next begin_transaction starts fresh, so the handle never wedges.
        txn.commit().await
    }

    async fn abort(&self) -> Result<(), Self::Error> {
        let live = match &*self.transport {
            Transport::Amqp(live) => live,
            #[cfg(feature = "testing")]
            Transport::InProcess(buffer) => return buffer.abort(),
        };
        let txn = live.txn.lock().await.take().ok_or_else(|| {
            AmqpError::Transaction("no transaction is open on this publisher".into())
        })?;
        txn.rollback().await
    }
}
