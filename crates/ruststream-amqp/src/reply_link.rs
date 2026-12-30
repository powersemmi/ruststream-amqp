//! The reply link the requests of a connection share: one private address, on a session of its
//! own, owned by one task that hands each answer to the request with its correlation id.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use fe2o3_amqp::connection::ConnectionHandle;
use fe2o3_amqp::link::{ReceiverAttachError, RecvError, SessionStopReason};
use fe2o3_amqp::session::{BeginError, SessionHandle};
use fe2o3_amqp::{Receiver, Session};
use fe2o3_amqp_types::definitions::SenderSettleMode;
use fe2o3_amqp_types::messaging::{Body, Message, Source, TerminusExpiryPolicy};
use fe2o3_amqp_types::primitives::{Symbol, Value};
use ruststream::HeaderMap;
use tokio::runtime::Handle;
use tokio::sync::{Mutex as AsyncMutex, Notify, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::broker::CLOSE_LIMIT;
use crate::error::AmqpError;
use crate::message::{AmqpMessage, Read, payload_from_body, read_amqp};
use crate::session::{detach_receiver, stop_reason};
use crate::subscriber::is_per_message;

/// What stands for the address of the link in an error: the broker names it, at the attach.
const DYNAMIC: &str = "(dynamic)";

/// The capability the reply address is asked for, and the only one.
///
/// Why alone: offered `rabbitmq:volatile-queue` as well, `RabbitMQ` from 4.2 on answers with a
/// direct reply, which drops an answer that finds no credit on the link while the responder sees
/// it accepted. On 4.4.2, with the requester 500 ms away, 200 of 1000 answers arrived.
const TEMPORARY_QUEUE: &str = "temporary-queue";

type Waiter = oneshot::Sender<Result<AmqpMessage, AmqpError>>;

/// Why a reply link is over. Every request the link fails names the same one.
#[derive(Debug, thiserror::Error)]
enum Cause {
    #[error("the connection is shutting down")]
    Shutdown,
    #[error(transparent)]
    Begin(BeginError),
    #[error(transparent)]
    Attach(ReceiverAttachError),
    #[error("the broker named no reply address")]
    NoAddress,
    #[error(transparent)]
    Receive(RecvError),
    #[error("the reply link's session ended: {0:?}")]
    SessionEnded(SessionStopReason),
}

/// The source of the error of one request among those that share a [`Cause`].
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
struct LinkEnded(Arc<Cause>);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The requests that wait on a link.
#[derive(Default)]
struct Waiting {
    /// Each request, by the correlation id generated for it.
    by_id: HashMap<String, Waiter>,
    /// The correlation id of the request that owns a `message-id` of its caller's: a responder may
    /// correlate its response by either. The first request with an id owns it.
    by_message_id: HashMap<Bytes, String>,
}

impl Waiting {
    /// Takes the request the response with `headers` answers.
    fn claim(&mut self, headers: &HeaderMap) -> Option<Waiter> {
        let generated = headers
            .correlation_id()
            .and_then(|id| self.by_id.remove(id));
        if generated.is_some() || self.by_message_id.is_empty() {
            return generated;
        }
        let owner = self.by_message_id.get(headers.get("correlation-id")?)?;
        self.by_id.remove(owner)
    }
}

/// What a link's requests find it in.
enum State {
    Open(Waiting),
    Over(Arc<Cause>),
}

/// One attach of the reply link, from its first request to its end.
pub(crate) struct ReplyLink {
    /// The reply address, once the attach has been answered.
    address: watch::Sender<Option<String>>,
    state: Mutex<State>,
    stop: Notify,
}

/// Takes the request's entries away when the request is over, answered or not.
pub(crate) struct Registration {
    link: Arc<ReplyLink>,
    id: String,
    /// The `message-id` this request owns.
    message_id: Option<Bytes>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let State::Open(waiting) = &mut *lock(&self.link.state) {
            waiting.by_id.remove(&self.id);
            if let Some(message_id) = &self.message_id {
                waiting.by_message_id.remove(message_id);
            }
        }
    }
}

/// The connection is shutting down, as a request that waits on its link reports it.
#[cfg(feature = "testing")]
pub(crate) fn shut_down() -> AmqpError {
    ReplyLink::failed(Arc::new(Cause::Shutdown))
}

impl ReplyLink {
    fn new() -> Self {
        Self {
            address: watch::Sender::new(None),
            state: Mutex::new(State::Open(Waiting::default())),
            stop: Notify::new(),
        }
    }

    fn cause(&self) -> Option<Arc<Cause>> {
        match &*lock(&self.state) {
            State::Open(_) => None,
            State::Over(cause) => Some(Arc::clone(cause)),
        }
    }

    fn failed(cause: Arc<Cause>) -> AmqpError {
        let attach = matches!(
            *cause,
            Cause::Begin(_) | Cause::Attach(_) | Cause::NoAddress
        );
        let (address, source) = (DYNAMIC.to_owned(), Box::new(LinkEnded(cause)));
        if attach {
            AmqpError::Attach { address, source }
        } else {
            AmqpError::Receive { address, source }
        }
    }

    /// The reply address, waiting for the attach to be answered.
    ///
    /// # Errors
    ///
    /// Returns why the link never got one. A link that had one and is over still names it:
    /// [`register`](Self::register) is where that shows.
    pub(crate) async fn address(&self) -> Result<String, AmqpError> {
        let mut address = self.address.subscribe();
        // The sender lives in `self`, and `end` wakes this wait without an address.
        let named = address
            .wait_for(|address| address.is_some() || self.cause().is_some())
            .await
            .ok()
            .and_then(|address| address.clone());
        named.ok_or_else(|| self.ended())
    }

    /// The error of a request the end of this link leaves without an answer.
    pub(crate) fn ended(&self) -> AmqpError {
        Self::failed(self.cause().unwrap_or_else(|| Arc::new(Cause::Shutdown)))
    }

    /// Has the answer to `id`, or to the caller's `message_id` if this request is the first with
    /// it, handed to the returned receiver until the registration is dropped; `None` once the link
    /// is over. The receiver fails when the link ends.
    pub(crate) fn register(
        self: &Arc<Self>,
        id: String,
        message_id: Option<Bytes>,
    ) -> Option<(
        oneshot::Receiver<Result<AmqpMessage, AmqpError>>,
        Registration,
    )> {
        let (answer, waiting_for) = oneshot::channel();
        let message_id = match &mut *lock(&self.state) {
            State::Open(waiting) => {
                waiting.by_id.insert(id.clone(), answer);
                message_id.filter(|message_id| {
                    match waiting.by_message_id.entry(message_id.clone()) {
                        Entry::Vacant(entry) => {
                            entry.insert(id.clone());
                            true
                        }
                        Entry::Occupied(_) => false,
                    }
                })
            }
            State::Over(_) => return None,
        };
        let registration = Registration {
            link: Arc::clone(self),
            id,
            message_id,
        };
        Some((waiting_for, registration))
    }

    /// Ends the link: every request that waits on it fails with `cause` at once. The first cause
    /// stays.
    fn end(&self, cause: Cause) {
        let waiting = {
            let mut state = lock(&self.state);
            if matches!(*state, State::Over(_)) {
                return;
            }
            let cause = Arc::new(cause);
            match std::mem::replace(&mut *state, State::Over(Arc::clone(&cause))) {
                State::Open(waiting) => Some((waiting, cause)),
                State::Over(_) => None,
            }
        };
        if let Some((waiting, cause)) = waiting {
            for waiter in waiting.by_id.into_values() {
                drop(waiter.send(Err(Self::failed(Arc::clone(&cause)))));
            }
        }
        // Wakes the requests still waiting for the address.
        self.address.send_modify(|_| {});
    }

    /// Hands an answer to the request it correlates with.
    fn hand_over(&self, message: Message<Body<Value>>) {
        let (headers, reply_id) = read_amqp(&message);
        let waiter = match &mut *lock(&self.state) {
            State::Open(waiting) => waiting.claim(&headers),
            State::Over(_) => None,
        };
        let Some(waiter) = waiter else {
            tracing::debug!(
                correlation_id = headers.correlation_id(),
                "amqp reply nobody waits for, discarded"
            );
            return;
        };
        // A reply is a message of its own, with no prior attempt to count.
        let answer = payload_from_body(message.body, DYNAMIC).map(|payload| {
            let read = Read {
                payload,
                headers,
                reply_id,
            };
            AmqpMessage::settled(read, None)
        });
        drop(waiter.send(answer));
    }
}

/// The reply link of one connection: attached by the first request, and anew by the first one
/// after it has ended.
#[derive(Default)]
pub(crate) struct ReplyHub {
    links: Mutex<Links>,
}

#[derive(Default)]
struct Links {
    current: Option<Arc<ReplyLink>>,
    /// The tasks of the current link and of those still closing behind it.
    tasks: JoinSet<()>,
    /// Set by the shutdown, after which no link is attached.
    stopped: bool,
}

impl ReplyHub {
    /// The live link, or a new one, whose attach a task of its own runs to the end whatever
    /// becomes of the request that started it.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::NotConnected`] once the shutdown has begun.
    // The guard spans the check and the new link, so two requests cannot attach two.
    #[allow(clippy::significant_drop_tightening)]
    pub(crate) fn link(
        &self,
        conn: &Arc<AsyncMutex<ConnectionHandle<()>>>,
        name: impl FnOnce() -> String,
        runtime: &Handle,
    ) -> Result<Arc<ReplyLink>, AmqpError> {
        let mut links = lock(&self.links);
        if links.stopped {
            return Err(AmqpError::NotConnected);
        }
        if let Some(link) = &links.current
            && link.cause().is_none()
        {
            return Ok(Arc::clone(link));
        }
        while links.tasks.try_join_next().is_some() {}
        let link = Arc::new(ReplyLink::new());
        let task = serve(Ending(Arc::clone(&link)), Arc::clone(conn), name());
        links.tasks.spawn_on(task, runtime);
        links.current = Some(Arc::clone(&link));
        Ok(link)
    }

    /// Fails what waits on the link and closes it. Dropping this future, which the shutdown does
    /// past its limit, ends the tasks where they are.
    pub(crate) async fn stop(&self) {
        let mut tasks = {
            let mut links = lock(&self.links);
            links.stopped = true;
            if let Some(link) = links.current.take() {
                link.end(Cause::Shutdown);
                link.stop.notify_one();
            }
            std::mem::take(&mut links.tasks)
        };
        while tasks.join_next().await.is_some() {}
    }
}

#[cfg(test)]
impl ReplyHub {
    /// How many entries the requests of this connection hold on the current link.
    pub(crate) fn waiting(&self) -> usize {
        let current = lock(&self.links).current.clone();
        current.map_or(0, |link| match &*lock(&link.state) {
            State::Open(waiting) => waiting.by_id.len() + waiting.by_message_id.len(),
            State::Over(_) => 0,
        })
    }
}

/// Ends the link with its task, however the task ends.
struct Ending(Arc<ReplyLink>);

impl Drop for Ending {
    fn drop(&mut self) {
        self.0.end(Cause::Shutdown);
    }
}

/// Attaches the link on a session of its own.
async fn attach(
    conn: &AsyncMutex<ConnectionHandle<()>>,
    name: String,
) -> Result<(SessionHandle<()>, Receiver, String), Cause> {
    let begun = Session::begin(&mut *conn.lock().await).await;
    let mut session = begun.map_err(Cause::Begin)?;
    let mut source = Source::builder().dynamic(true).build();
    // The address lives as long as the link does, and goes with it.
    source.expiry_policy = TerminusExpiryPolicy::LinkDetach;
    source.capabilities = Some(vec![Symbol::from(TEMPORARY_QUEUE)].into());
    let attached = Receiver::builder()
        .name(name)
        .source(source)
        .sender_settle_mode(SenderSettleMode::Settled)
        .auto_accept(true)
        .attach(&mut session)
        .await;
    let cause = match attached {
        Ok(receiver) => {
            let named = receiver
                .source()
                .as_ref()
                .and_then(|source| source.address.clone());
            match named {
                Some(address) => return Ok((session, receiver, address)),
                None => Cause::NoAddress,
            }
        }
        Err(err) => Cause::Attach(err),
    };
    drop(timeout(CLOSE_LIMIT, session.end()).await);
    Err(cause)
}

/// Owns one link: attaches it, hands its answers out until it ends, and closes it.
async fn serve(link: Ending, conn: Arc<AsyncMutex<ConnectionHandle<()>>>, name: String) {
    let link = &link.0;
    let (mut session, mut receiver, address) = match attach(&conn, name).await {
        Ok(attached) => attached,
        Err(cause) => return link.end(cause),
    };
    link.address.send_replace(Some(address));

    let mut session_over = false;
    let cause = loop {
        tokio::select! {
            biased;
            () = link.stop.notified() => break Cause::Shutdown,
            delivery = receiver.recv::<Body<Value>>() => match delivery {
                Ok(delivery) => link.hand_over(delivery.into_message()),
                // Nothing says whose answer it was, so its request runs to its limit.
                Err(err) if is_per_message(&err) => {
                    tracing::warn!(error = %err, "amqp reply that cannot be read, discarded");
                }
                Err(err) => break Cause::Receive(err),
            },
            outcome = session.on_end() => {
                session_over = true;
                break Cause::SessionEnded(stop_reason(&mut session, outcome).await);
            }
        }
    };
    link.end(cause);
    match timeout(CLOSE_LIMIT, detach_receiver(receiver)).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => tracing::debug!(error = %err, "amqp reply link detach failed"),
        Err(_) => tracing::debug!("amqp reply link detach timed out"),
    }
    if !session_over {
        drop(timeout(CLOSE_LIMIT, session.end()).await);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn waiting(link: &ReplyLink) -> usize {
        match &*lock(&link.state) {
            State::Open(waiting) => waiting.by_id.len() + waiting.by_message_id.len(),
            State::Over(_) => panic!("the link is open"),
        }
    }

    #[test]
    fn the_error_of_a_waiting_request_says_why_the_link_ended() {
        let link = ReplyLink::new();
        link.end(Cause::NoAddress);
        let error = link.ended().to_string();
        assert!(
            error.contains("the broker named no reply address"),
            "{error}"
        );
    }

    #[test]
    fn a_dropped_request_leaves_no_entry() {
        let link = Arc::new(ReplyLink::new());
        let first = link
            .register("first".to_owned(), None)
            .expect("the link is open");
        let second = link
            .register("second".to_owned(), None)
            .expect("the link is open");
        assert_eq!(waiting(&link), 2);

        drop(first);
        assert_eq!(waiting(&link), 1);
        drop(second);
        assert_eq!(waiting(&link), 0);
    }

    #[test]
    fn a_message_id_leaves_with_the_request_that_owns_it() {
        let link = Arc::new(ReplyLink::new());
        let id = || Some(Bytes::from_static(b"order-42"));
        let first = link
            .register("first".to_owned(), id())
            .expect("the link is open");
        let second = link
            .register("second".to_owned(), id())
            .expect("the link is open");
        // Two requests and one owned id.
        assert_eq!(waiting(&link), 3);

        drop(second);
        assert_eq!(waiting(&link), 2);
        drop(first);
        assert_eq!(waiting(&link), 0);
    }
}
