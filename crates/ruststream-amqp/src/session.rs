//! The session the publishers share, owned by one task, which attaches links on it for them,
//! tells what waits for an outcome when the session has ended, and begins another at the next
//! attach while the connection lives. Once the connection is gone, every attach is answered with
//! that.

use std::error::Error as StdError;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use fe2o3_amqp::connection::ConnectionHandle;
use fe2o3_amqp::link::{
    DetachError, LinkStateError, ReceiverAttachError, SenderAttachError, SessionStopReason,
};
use fe2o3_amqp::session::{BeginError, Error as SessionError, SessionHandle};
#[cfg(feature = "transaction")]
use fe2o3_amqp::transaction::Controller;
use fe2o3_amqp::{Receiver, Sender, Session};
#[cfg(feature = "transaction")]
use fe2o3_amqp_types::definitions::SenderSettleMode;
use fe2o3_amqp_types::messaging::{Body, Source};
use fe2o3_amqp_types::primitives::Value;
#[cfg(feature = "transaction")]
use fe2o3_amqp_types::transaction::Coordinator;
use futures::FutureExt;
use tokio::runtime::Handle;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::unconstrained;

use crate::error::box_err;
use crate::sender_links::close_sender;
use crate::subscriber::is_per_message;

/// Resolves, with the reason, once the shared session has ended and the connection with it or
/// without it.
///
/// Why it has to be told: the client keeps the sender of a pending outcome in the link's own map,
/// which outlives the session, so a publish whose session has ended would wait for ever. Each link
/// holds one of these beside itself and polls it next to the outcome, which costs no lock and no
/// allocation per publish.
pub(crate) type Ended = oneshot::Receiver<SessionStopReason>;

/// What [`Ended`] resolved to. A dropped sender means the task owning the session is gone, so
/// nothing serves the session any more.
pub(crate) fn reason(
    ended: Result<SessionStopReason, oneshot::error::RecvError>,
) -> SessionStopReason {
    ended.unwrap_or(SessionStopReason::Ended)
}

/// What a link holds to hear that the session it is attached on has ended.
pub(crate) struct Watch {
    /// Resolves with the reason. A link polls it next to the outcome it waits for.
    pub(crate) ended: Ended,
    /// Set, before `ended` resolves, once the session is over while the connection lives: the link
    /// is of no further use, and the next publish to its address attaches another on a new session.
    pub(crate) lost: Arc<AtomicBool>,
}

type Reply<T, E> = oneshot::Sender<Result<T, E>>;

enum Request {
    Sender {
        name: String,
        address: String,
        reply: Reply<(Sender, Watch), SenderAttachError>,
    },
    ReplyReceiver {
        name: String,
        reply: Reply<Receiver, ReceiverAttachError>,
    },
    #[cfg(feature = "transaction")]
    Controller {
        name: String,
        reply: Reply<(Controller, Watch), SenderAttachError>,
    },
    End {
        reply: Reply<(), Box<dyn StdError + Send + Sync>>,
    },
}

impl Request {
    /// Whether this is an attach whose caller has gone, which is then not begun.
    fn is_abandoned(&self) -> bool {
        match self {
            Self::Sender { reply, .. } => reply.is_closed(),
            Self::ReplyReceiver { reply, .. } => reply.is_closed(),
            #[cfg(feature = "transaction")]
            Self::Controller { reply, .. } => reply.is_closed(),
            Self::End { .. } => false,
        }
    }

    /// Answers an attach with why no session can serve it.
    fn refuse(self, why: SessionStopReason) {
        match self {
            Self::Sender { reply, .. } => {
                drop(reply.send(Err(SenderAttachError::SessionStopped(why))));
            }
            Self::ReplyReceiver { reply, .. } => {
                drop(reply.send(Err(ReceiverAttachError::SessionStopped(why))));
            }
            #[cfg(feature = "transaction")]
            Self::Controller { reply, .. } => {
                drop(reply.send(Err(SenderAttachError::SessionStopped(why))));
            }
            Self::End { .. } => {}
        }
    }
}

/// How many deliveries are read off a reply link on the way to its detach: more than the client's
/// credit lets be queued.
const QUEUED_REPLIES: usize = 256;

/// Detaches a reply link, having first read what is queued on it.
///
/// A detach of the broker's is among that, and has to be applied before ours is sent: the client
/// would otherwise detach under a handle the session may have given to another link (the window
/// that stays is the one [`close_sender`] names). The client has no way to ask a receiver for the
/// detach alone, so the deliveries ahead of it are read, accepted and handed to nobody: the
/// request they answer is over. Dropping the receiver instead ends the session when deliveries are
/// on their way.
pub(crate) async fn detach_receiver(mut receiver: Receiver) -> Result<(), DetachError> {
    for _ in 0..QUEUED_REPLIES {
        // Unconstrained for the reason `close_sender` gives.
        let queued = unconstrained(receiver.recv::<Body<Value>>()).now_or_never();
        match queued {
            Some(Ok(_)) => {}
            // The link outlives a reply that cannot be read, so the detach can be behind it.
            Some(Err(err)) if is_per_message(&err) => {}
            _ => break,
        }
    }
    receiver.detach().await.map(drop).map_err(|(_, err)| err)
}

/// The handle of the task that owns the shared publisher session.
pub(crate) struct SharedSession {
    requests: mpsc::Sender<Request>,
}

impl SharedSession {
    /// Hands `session`, begun on `conn`, to a task of its own on `runtime`.
    pub(crate) fn own(
        conn: Arc<Mutex<ConnectionHandle<()>>>,
        session: SessionHandle<()>,
        runtime: &Handle,
    ) -> Self {
        let (requests, inbox) = mpsc::channel(1);
        let owner = Owner {
            conn,
            session,
            watching: Watching::default(),
            closing: false,
        };
        drop(runtime.spawn(owner.serve(inbox)));
        Self { requests }
    }

    /// Sends the request `build` makes and waits for its answer; `None` once the task is gone.
    async fn ask<T, E>(&self, build: impl FnOnce(Reply<T, E>) -> Request) -> Option<Result<T, E>> {
        let (reply, answer) = oneshot::channel();
        self.requests.send(build(reply)).await.ok()?;
        answer.await.ok()
    }

    /// Attaches a sender link for `address`.
    pub(crate) async fn attach_sender(
        &self,
        name: String,
        address: &str,
    ) -> Result<(Sender, Watch), SenderAttachError> {
        let address = address.to_owned();
        self.ask(|reply| Request::Sender {
            name,
            address,
            reply,
        })
        .await
        .unwrap_or(Err(SenderAttachError::SessionStopped(
            SessionStopReason::Ended,
        )))
    }

    /// Attaches a receiver whose source the broker names.
    pub(crate) async fn attach_reply_receiver(
        &self,
        name: String,
    ) -> Result<Receiver, ReceiverAttachError> {
        self.ask(|reply| Request::ReplyReceiver { name, reply })
            .await
            .unwrap_or(Err(ReceiverAttachError::SessionStopped(
                SessionStopReason::Ended,
            )))
    }

    /// Attaches a transaction control link.
    #[cfg(feature = "transaction")]
    pub(crate) async fn attach_controller(
        &self,
        name: String,
    ) -> Result<(Controller, Watch), SenderAttachError> {
        self.ask(|reply| Request::Controller { name, reply })
            .await
            .unwrap_or(Err(SenderAttachError::SessionStopped(
                SessionStopReason::Ended,
            )))
    }

    /// Ends the session. A session that ended with its connection has nothing left to end.
    pub(crate) async fn end(&self) -> Result<(), Box<dyn StdError + Send + Sync>> {
        self.ask(|reply| Request::End { reply })
            .await
            .unwrap_or(Ok(()))
    }
}

/// The links that are waiting to hear of the session's end.
#[derive(Default)]
struct Watching {
    links: Vec<(oneshot::Sender<SessionStopReason>, Arc<AtomicBool>)>,
    ended: Option<SessionStopReason>,
}

impl Watching {
    fn add(&mut self) -> Watch {
        let (tell, ended) = oneshot::channel();
        let lost = Arc::new(AtomicBool::new(false));
        if let Some(reason) = &self.ended {
            Self::hear(tell, &lost, reason);
        } else {
            // Every transaction adds one, so those whose link is gone are cleared out before the
            // list would grow.
            if self.links.len() == self.links.capacity() {
                self.links.retain(|(tell, _)| !tell.is_closed());
            }
            self.links.push((tell, Arc::clone(&lost)));
        }
        Watch { ended, lost }
    }

    fn tell(&mut self, reason: SessionStopReason) {
        for (tell, lost) in self.links.drain(..) {
            Self::hear(tell, &lost, &reason);
        }
        self.ended = Some(reason);
    }

    /// The flag goes first: whoever hears the reason finds every link of the session marked. A
    /// connection that is gone marks nothing, since no session can follow on it.
    fn hear(
        tell: oneshot::Sender<SessionStopReason>,
        lost: &AtomicBool,
        reason: &SessionStopReason,
    ) {
        if outlived_by_the_connection(reason) {
            lost.store(true, Ordering::Release);
        }
        let _ = tell.send(reason.clone());
    }
}

const fn outlived_by_the_connection(reason: &SessionStopReason) -> bool {
    !matches!(reason, SessionStopReason::ConnectionStopped(_))
}

/// What the task that owns the session holds.
struct Owner {
    conn: Arc<Mutex<ConnectionHandle<()>>>,
    session: SessionHandle<()>,
    watching: Watching,
    /// Set by the shutdown, after which no session is begun.
    closing: bool,
}

impl Owner {
    async fn serve(mut self, mut requests: mpsc::Receiver<Request>) {
        loop {
            let request = tokio::select! {
                biased;
                outcome = self.session.on_end(), if self.watching.ended.is_none() => {
                    self.ended(outcome).await;
                    continue;
                }
                request = requests.recv() => match request {
                    Some(request) => request,
                    None => break,
                },
            };
            self.handle(request).await;
        }
    }

    async fn ended(&mut self, outcome: Result<(), SessionError>) {
        let why = stop_reason(&mut self.session, outcome).await;
        self.watching.tell(why);
    }

    /// Begins another session if this one has ended and the connection has not. One attempt for one
    /// attach: a server that ends every session at once is asked again only by the next publish.
    async fn renew(&mut self) {
        let over = self
            .watching
            .ended
            .as_ref()
            .is_some_and(outlived_by_the_connection);
        if !over || self.closing {
            return;
        }
        // Never given up half way: the server's answer to a begin nobody waits for would find
        // nobody. A silent peer is ended by the shutdown, which drops the connection.
        let begun = Session::begin(&mut *self.conn.lock().await).await;
        match begun {
            Ok(session) => {
                self.session = session;
                self.watching = Watching::default();
            }
            Err(err) => {
                tracing::warn!(error = %err, "amqp publishers' session was not reopened");
                // Nothing reconnects, so this is final: recorded, no session is asked for again.
                // Any other failure leaves the old session's end to be reported by the attach that
                // follows, and the next one asks anew.
                if let BeginError::ConnectionStopped(reason) = err {
                    self.watching
                        .tell(SessionStopReason::ConnectionStopped(reason));
                }
            }
        }
    }

    /// An attach that failed because the session stopped is answered only once every link of that
    /// session has been told, so the caller's next publish finds none of them.
    async fn after_attach(&mut self, stopped: bool) {
        if stopped && self.watching.ended.is_none() {
            let outcome = self.session.on_end().await;
            self.ended(outcome).await;
        }
    }

    async fn handle(&mut self, request: Request) {
        // An attach that has begun is always finished. The client keeps a half-attached link, and
        // the peer's answer to one that was given up finds nobody, which ends the whole session.
        // So a request whose caller has gone is not begun, and a link nobody takes in the end is
        // detached on the side.
        if request.is_abandoned() {
            return;
        }
        if !matches!(request, Request::End { .. }) {
            self.renew().await;
            // The client is not asked for a link on a connection that is gone: its answer would
            // name the end of the session, when that came first.
            if let Some(why @ SessionStopReason::ConnectionStopped(_)) = &self.watching.ended {
                request.refuse(why.clone());
                return;
            }
        }
        match request {
            Request::Sender {
                name,
                address,
                reply,
            } => {
                let attached = Sender::attach(&mut self.session, name, address).await;
                let stopped = matches!(attached, Err(SenderAttachError::SessionStopped(_)));
                self.after_attach(stopped).await;
                let attached = attached.map(|sender| (sender, self.watching.add()));
                if let Err(Ok((sender, _))) = reply.send(attached) {
                    drop(tokio::spawn(close_sender(sender)));
                }
            }
            Request::ReplyReceiver { name, reply } => {
                let attached = Receiver::builder()
                    .name(name)
                    .source(Source::builder().dynamic(true).build())
                    .auto_accept(true)
                    .attach(&mut self.session)
                    .await;
                let stopped = matches!(attached, Err(ReceiverAttachError::SessionStopped(_)));
                self.after_attach(stopped).await;
                if let Err(Ok(receiver)) = reply.send(attached) {
                    drop(tokio::spawn(detach_receiver(receiver)));
                }
            }
            #[cfg(feature = "transaction")]
            Request::Controller { name, reply } => {
                // The control link is attached with snd-settle-mode Mixed rather than through
                // `OwnedTransaction::declare`, which hardcodes Unsettled: the client requires the
                // broker to echo the mode verbatim, and ActiveMQ Artemis answers Mixed. Declare
                // and discharge transfers are still sent unsettled per transfer, as the spec
                // requires.
                let attached = Controller::builder()
                    .name(name)
                    .coordinator(Coordinator::default())
                    .sender_settle_mode(SenderSettleMode::Mixed)
                    .attach(&mut self.session)
                    .await;
                let stopped = matches!(attached, Err(SenderAttachError::SessionStopped(_)));
                self.after_attach(stopped).await;
                let attached = attached.map(|controller| (controller, self.watching.add()));
                // A control link nobody takes is dropped, not closed: the client cannot be asked
                // whether the broker has detached it, and its destructor looks for that itself.
                drop(reply.send(attached));
            }
            Request::End { reply } => {
                self.closing = true;
                let _ = reply.send(self.end().await);
            }
        }
    }

    /// A session the peer ended, or lost with its connection, has nothing left to end, and what
    /// failed with it has been reported by the calls it failed.
    async fn end(&mut self) -> Result<(), Box<dyn StdError + Send + Sync>> {
        match &self.watching.ended {
            None => match self.session.end().await {
                Err(SessionError::RemoteEnded | SessionError::RemoteEndedWithError(_)) => Ok(()),
                ended => ended.map_err(box_err),
            },
            Some(
                SessionStopReason::ConnectionStopped(_)
                | SessionStopReason::RemoteEnded
                | SessionStopReason::RemoteEndedWithError(_),
            ) => Ok(()),
            Some(why) => Err(box_err(LinkStateError::SessionStopped(why.clone()))),
        }
    }
}

/// Why the session ended. The client reports a session that ended with its connection as a clean
/// end, and keeps the reason for what is asked of the session afterwards, so it is asked for a
/// link: the request never leaves the process.
async fn stop_reason(
    session: &mut SessionHandle<()>,
    outcome: Result<(), SessionError>,
) -> SessionStopReason {
    if let Err(SenderAttachError::SessionStopped(reason)) =
        Sender::attach(session, "ended", "ended").await
    {
        return reason;
    }
    tracing::debug!(?outcome, "amqp shared session ended without a stop reason");
    SessionStopReason::Ended
}

#[cfg(test)]
mod tests {
    use fe2o3_amqp::connection::ConnectionStopReason;

    use super::*;

    #[test]
    fn a_link_is_marked_before_it_hears_that_the_session_ended() {
        let mut watching = Watching::default();
        let mut before = watching.add();

        watching.tell(SessionStopReason::RemoteEnded);
        let mut after = watching.add();

        for watch in [&mut before, &mut after] {
            assert!(watch.lost.load(Ordering::Acquire));
            assert_eq!(watch.ended.try_recv(), Ok(SessionStopReason::RemoteEnded));
        }
    }

    #[test]
    fn a_link_of_a_lost_connection_is_not_marked() {
        let mut watching = Watching::default();
        let mut watch = watching.add();

        watching.tell(SessionStopReason::ConnectionStopped(
            ConnectionStopReason::Closed,
        ));

        assert!(!watch.lost.load(Ordering::Acquire));
        assert!(watch.ended.try_recv().is_ok());
    }
}
