//! The session the publishers share, owned by one task, which attaches links on it for them and
//! tells what waits for an outcome when the session has ended.

use std::error::Error as StdError;

use fe2o3_amqp::link::{LinkStateError, ReceiverAttachError, SenderAttachError, SessionStopReason};
use fe2o3_amqp::session::{Error as SessionError, SessionHandle};
#[cfg(feature = "transaction")]
use fe2o3_amqp::transaction::Controller;
use fe2o3_amqp::{Receiver, Sender};
#[cfg(feature = "transaction")]
use fe2o3_amqp_types::definitions::SenderSettleMode;
use fe2o3_amqp_types::messaging::Source;
#[cfg(feature = "transaction")]
use fe2o3_amqp_types::transaction::Coordinator;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};

use crate::error::box_err;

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

type Reply<T, E> = oneshot::Sender<Result<T, E>>;

enum Request {
    Sender {
        name: String,
        address: String,
        reply: Reply<(Sender, Ended), SenderAttachError>,
    },
    ReplyReceiver {
        name: String,
        reply: Reply<Receiver, ReceiverAttachError>,
    },
    #[cfg(feature = "transaction")]
    Controller {
        name: String,
        reply: Reply<(Controller, Ended), SenderAttachError>,
    },
    End {
        reply: Reply<(), Box<dyn StdError + Send + Sync>>,
    },
}

/// The handle of the task that owns the shared publisher session.
pub(crate) struct SharedSession {
    requests: mpsc::Sender<Request>,
}

impl SharedSession {
    /// Hands `session` to a task of its own on `runtime`.
    pub(crate) fn own(session: SessionHandle<()>, runtime: &Handle) -> Self {
        let (requests, inbox) = mpsc::channel(1);
        drop(runtime.spawn(serve(session, inbox)));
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
    ) -> Result<(Sender, Ended), SenderAttachError> {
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
    ) -> Result<(Controller, Ended), SenderAttachError> {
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
    links: Vec<oneshot::Sender<SessionStopReason>>,
    ended: Option<SessionStopReason>,
}

impl Watching {
    fn add(&mut self) -> Ended {
        let (tell, ended) = oneshot::channel();
        if let Some(reason) = &self.ended {
            let _ = tell.send(reason.clone());
            return ended;
        }
        // Every transaction adds one, so those whose link is gone are cleared out before the list
        // would grow.
        if self.links.len() == self.links.capacity() {
            self.links.retain(|link| !link.is_closed());
        }
        self.links.push(tell);
        ended
    }

    fn tell(&mut self, reason: SessionStopReason) {
        for link in self.links.drain(..) {
            let _ = link.send(reason.clone());
        }
        self.ended = Some(reason);
    }
}

async fn serve(mut session: SessionHandle<()>, mut requests: mpsc::Receiver<Request>) {
    let mut watching = Watching::default();
    loop {
        let request = tokio::select! {
            biased;
            outcome = session.on_end(), if watching.ended.is_none() => {
                let why = stop_reason(&mut session, outcome).await;
                watching.tell(why);
                continue;
            }
            request = requests.recv() => match request {
                Some(request) => request,
                None => break,
            },
        };
        // An attach that has begun is always finished. The client keeps a half-attached link, and
        // the peer's answer to one that was given up finds nobody, which ends the whole session.
        // So a request whose caller has gone is not begun, and a link nobody takes in the end is
        // detached on the side.
        match request {
            Request::Sender {
                name,
                address,
                reply,
            } => {
                if reply.is_closed() {
                    continue;
                }
                let attached = Sender::attach(&mut session, name, address)
                    .await
                    .map(|sender| (sender, watching.add()));
                if let Err(Ok((sender, _))) = reply.send(attached) {
                    drop(tokio::spawn(sender.close()));
                }
            }
            Request::ReplyReceiver { name, reply } => {
                if reply.is_closed() {
                    continue;
                }
                let attached = Receiver::builder()
                    .name(name)
                    .source(Source::builder().dynamic(true).build())
                    .auto_accept(true)
                    .attach(&mut session)
                    .await;
                if let Err(Ok(receiver)) = reply.send(attached) {
                    drop(tokio::spawn(receiver.detach()));
                }
            }
            #[cfg(feature = "transaction")]
            Request::Controller { name, reply } => {
                if reply.is_closed() {
                    continue;
                }
                // The control link is attached with snd-settle-mode Mixed rather than through
                // `OwnedTransaction::declare`, which hardcodes Unsettled: the client requires the
                // broker to echo the mode verbatim, and ActiveMQ Artemis answers Mixed. Declare
                // and discharge transfers are still sent unsettled per transfer, as the spec
                // requires.
                let attached = Controller::builder()
                    .name(name)
                    .coordinator(Coordinator::default())
                    .sender_settle_mode(SenderSettleMode::Mixed)
                    .attach(&mut session)
                    .await
                    .map(|controller| (controller, watching.add()));
                if let Err(Ok((controller, _))) = reply.send(attached) {
                    drop(tokio::spawn(controller.close()));
                }
            }
            Request::End { reply } => {
                let ended = match &watching.ended {
                    None => session.end().await.map_err(box_err),
                    Some(SessionStopReason::ConnectionStopped(_)) => Ok(()),
                    Some(why) => Err(box_err(LinkStateError::SessionStopped(why.clone()))),
                };
                let _ = reply.send(ended);
            }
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
