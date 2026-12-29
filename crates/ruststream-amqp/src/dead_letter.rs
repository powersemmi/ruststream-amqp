//! The addresses a service gives messages up to, made queues before the first send to them.
//!
//! A broker that creates addresses on demand may create what a sender names as a topic, and a
//! topic nobody listens to keeps nothing. A receiver that asks for a queue makes such an address
//! one. A sender never asks: on a topic that exists, `ActiveMQ` Artemis takes what such a sender
//! sends and delivers it to nobody, while a receiver asking the same is refused and changes
//! nothing.

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex, PoisonError};

use fe2o3_amqp::connection::ConnectionHandle;
use fe2o3_amqp::link::receiver::CreditMode;
use fe2o3_amqp::link::{ReceiverAttachError, SessionStopReason};
use fe2o3_amqp::session::BeginError;
use fe2o3_amqp::{Receiver, Session};
use fe2o3_amqp_types::definitions::{AmqpError as Condition, ErrorCondition};
use fe2o3_amqp_types::messaging::Source;
use fe2o3_amqp_types::primitives::{Array, Symbol};
use tokio::sync::{Mutex, oneshot, watch};
use tokio::time::timeout;

use crate::broker::{AmqpCore, CLOSE_LIMIT, PumpGuard};
use crate::error::AmqpError;

/// The lock that gives the publishes to one address their turn while no sender link is attached.
pub(crate) type Turns = Arc<Mutex<()>>;

/// How the addresses of `RabbitMQ` begin. It creates none on demand, so there is nothing to ask
/// for, and the ask would do harm: a queue declared `auto_delete` that nobody has read yet goes,
/// with all it holds, when the receiver that asked detaches.
const RABBITMQ: [&str; 2] = ["/queues/", "/exchanges/"];

/// The dead-letter destinations the registrations on one connection declared, each with its turns.
#[derive(Debug, Default)]
pub(crate) struct DeadLetters(StdMutex<HashMap<String, Turns>>);

impl DeadLetters {
    /// Registers `address`, unless it is one of `RabbitMQ`'s. One declared again keeps its lock,
    /// which a publish may hold.
    pub(crate) fn expect(&self, address: &str) {
        if RABBITMQ.iter().any(|prefix| address.starts_with(prefix)) {
            return;
        }
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(address.to_owned())
            .or_default();
    }

    /// The lock of `address`, or `None` where none is registered.
    pub(crate) fn turns(&self, address: &str) -> Option<Turns> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(address)
            .cloned()
    }
}

/// The receiver that asked for a queue, kept attached until this is dropped: a queue nobody
/// consumes may be removed before the sender is on it.
pub(crate) struct Asked {
    _release: oneshot::Sender<()>,
}

impl AmqpCore {
    /// Asks the broker for a queue at `address`, and returns once it has answered. Whatever it
    /// answered, the sender's own attach decides what a publish there meets.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::NotConnected`] once shutdown has begun.
    ///
    /// # Cancel safety
    ///
    /// A future dropped at any point leaves nothing open: the task that holds the receiver ends
    /// it and its session.
    pub(crate) async fn ask_for_queue(&self, address: &str) -> Result<Asked, AmqpError> {
        // Held by the task until its session has ended, so a shutdown waits for that.
        let guard = self.pumps.guard()?;
        let (answer, answered) = oneshot::channel();
        let (release, released) = oneshot::channel();
        // On the connection's runtime, for the reason a subscription's session is begun there.
        drop(self.runtime.spawn(hold_receiver(Ask {
            conn: Arc::clone(&self.conn),
            link: self.link_name("queue"),
            address: address.to_owned(),
            guard,
            answer,
            released,
        })));
        match timeout(CLOSE_LIMIT, answered).await {
            Ok(Ok(Answer::Refused(refusal))) if is_unauthorized(&refusal) => tracing::warn!(
                address,
                error = %refusal,
                "no permission to read the dead-letter address, so a letter to it may be lost \
                 if it is new"
            ),
            Ok(Ok(Answer::Refused(refusal))) => {
                tracing::debug!(address, error = %refusal, "no queue was made for dead letters");
            }
            // The task gives the ask up only for a shutdown, which the caller's own check reports.
            Ok(Ok(Answer::Attached) | Err(_)) => {}
            Ok(Ok(Answer::NoSession(error))) => tracing::warn!(
                address,
                %error,
                "no session to ask for a dead-letter queue on, so a letter to the address may be \
                 lost if it is new"
            ),
            Err(_) => tracing::warn!(
                address,
                "the broker did not answer the ask for a dead-letter queue, so a letter to the \
                 address may be lost if it is new"
            ),
        }
        Ok(Asked { _release: release })
    }
}

/// What became of the ask.
enum Answer {
    Attached,
    Refused(ReceiverAttachError),
    /// Nothing was asked: the connection has no session left, or is gone.
    NoSession(BeginError),
}

struct Ask {
    conn: Arc<Mutex<ConnectionHandle<()>>>,
    link: String,
    address: String,
    guard: PumpGuard,
    answer: oneshot::Sender<Answer>,
    released: oneshot::Receiver<()>,
}

/// Attaches the receiver on a session of its own, so a broker that ends the session with its
/// refusal takes no other link with it, and ends both once the sender is attached.
async fn hold_receiver(ask: Ask) {
    let Ask {
        conn,
        link,
        address,
        mut guard,
        answer,
        released,
    } = ask;
    let begun = Session::begin(&mut *conn.lock().await).await;
    let mut session = match begun {
        Ok(session) => session,
        Err(error) => {
            drop(answer.send(Answer::NoSession(error)));
            return;
        }
    };
    let mut source = Source::builder().address(address).build();
    source.capabilities = Some(Array::from(vec![Symbol::from("queue")]));
    // No credit is ever given, so the receiver takes no message.
    let attached = tokio::select! {
        attached = Receiver::builder()
            .name(link)
            .source(source)
            .credit_mode(CreditMode::Manual)
            .attach(&mut session) => Some(attached),
        () = stopped(&mut guard.stop) => None,
    };
    match attached {
        Some(Ok(receiver)) => {
            drop(answer.send(Answer::Attached));
            tokio::select! {
                _ = released => {}
                () = stopped(&mut guard.stop) => {}
            }
            drop(timeout(CLOSE_LIMIT, receiver.close()).await);
        }
        Some(Err(refusal)) => drop(answer.send(Answer::Refused(refusal))),
        None => {}
    }
    drop(timeout(CLOSE_LIMIT, session.end()).await);
    drop(guard);
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stop| *stop).await;
}

/// Whether the broker refused the receiver for want of permission, on the link or by ending its
/// session.
fn is_unauthorized(refusal: &ReceiverAttachError) -> bool {
    let condition = match refusal {
        ReceiverAttachError::RemoteClosedWithError(error)
        | ReceiverAttachError::SessionStopped(SessionStopReason::RemoteEndedWithError(error)) => {
            &error.condition
        }
        _ => return false,
    };
    matches!(
        condition,
        ErrorCondition::AmqpError(Condition::UnauthorizedAccess)
    )
}
