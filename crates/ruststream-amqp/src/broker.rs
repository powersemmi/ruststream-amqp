//! The broker ladder: [`AmqpBroker`] -> [`ConnectedAmqpBroker`].
//!
//! Construction is synchronous and I/O-free; all network work happens in the consuming
//! [`Broker::connect`], and the connected form holds the live connection directly. One shared
//! cell remains so publishers can be handed out while the application is still being assembled,
//! before `connect` runs.

// Without the `testing` feature a connection link has one variant, so a `match` on it has a
// single arm; the matches stay so that the in-process arm has its place when the feature is on.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

#[cfg(feature = "testing")]
use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::fmt;
#[cfg(feature = "testing")]
use std::future::{Future, ready};
use std::hash::{BuildHasher, Hasher};
use std::mem;
use std::panic::resume_unwind;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::task::Poll;
use std::time::Duration;

use fe2o3_amqp::connection::{Connection, ConnectionHandle, Error as ConnectionError};
#[cfg(any(feature = "rustls", feature = "native-tls"))]
use fe2o3_amqp::sasl_profile::SaslProfile;
use fe2o3_amqp::session::Session;
use fe2o3_amqp_types::messaging::Source;
use fe2o3_amqp_types::primitives::{Array, Symbol};
use futures::poll;
#[cfg(feature = "testing")]
use ruststream::testing::{Coordinator, InProcess, TestableBroker};
use ruststream::{
    AddressedCopies, Broker, ConnectedBroker, DeclareRetryError, DefaultPublish, DescribeServer,
    RetryDeclaration, ServerSpec, Subscribe,
};
#[cfg(feature = "testing")]
use ruststream::{OutgoingMessage, RawMessage};
use tokio::net::TcpStream;
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::sync::{Mutex, OnceCell, mpsc, watch};
use tokio::task::unconstrained;
use tokio::time::timeout;
use url::Url;

#[cfg(feature = "testing")]
use crate::address::Routing;
use crate::address::{AmqpAddress, SettleMode};
#[cfg(feature = "asyncapi")]
use crate::bindings;
use crate::config::{Sasl, sasl_profile};
use crate::dead_letter::DeadLetters;
use crate::error::{AmqpError, box_err};
#[cfg(feature = "testing")]
use crate::in_process::{self, Bus};
use crate::publisher::{AmqpPublish, AmqpPublisher};
use crate::reply_link::ReplyHub;
use crate::requester::{AmqpRequest, AmqpRequester};
use crate::sender_links::{SenderLink, SenderLinks};
use crate::session::SharedSession;
use crate::socket::Socket;
use crate::subscriber::AmqpSubscriber;
#[cfg(any(feature = "rustls", feature = "native-tls"))]
use crate::tls::{self, Tls};

/// The AMQP ports a URL that names none falls back to, as the specification assigns them.
const AMQP_PORT: u16 = 5672;
const AMQPS_PORT: u16 = 5671;

/// How long closing waits for the peer: the whole shutdown, and a subscription or a reply link
/// closed while the service runs.
// Every step of it is a round trip to a peer that answers each at once, so a peer that has taken
// seconds is not going to.
pub(crate) const CLOSE_LIMIT: Duration = Duration::from_secs(5);

/// Connects the socket the connection will run on, with Nagle's algorithm off.
///
/// The client opens a socket of its own when given a URL, and leaves that option at the kernel's
/// default. AMQP is small-write-then-wait on both sides - a publish waits for its disposition, a
/// reply waits for the request - which is the pattern Nagle's algorithm holds back until the
/// peer's delayed acknowledgement arrives. That is tens of milliseconds per exchange on an idle
/// local network, and nothing in a log names it. So the socket is opened here and handed over
/// configured.
///
/// # Errors
///
/// Returns [`AmqpError::Connect`] when the URL names no reachable address, when the connection is
/// refused, or when the option cannot be set on the socket.
async fn open_socket(url: &Url) -> Result<TcpStream, AmqpError> {
    let addresses = url
        .socket_addrs(|| match url.scheme() {
            "amqps" => Some(AMQPS_PORT),
            _ => Some(AMQP_PORT),
        })
        .map_err(|e| AmqpError::Connect(box_err(e)))?;
    let stream = TcpStream::connect(&*addresses)
        .await
        .map_err(|e| AmqpError::Connect(box_err(e)))?;
    stream
        .set_nodelay(true)
        .map_err(|e| AmqpError::Connect(box_err(e)))?;
    Ok(stream)
}

/// The live connection state shared by the connected form and every handle derived from it.
///
/// Why runtime checks exist here at all: publishers may be handed out before `connect` and may
/// outlive `shutdown` (aliasing), so the dead-connection path must be a runtime error - the
/// typed ladder covers only the owner's handle.
pub(crate) struct AmqpCore {
    /// Shared with the task that owns the publishers' session, which begins another on it.
    pub(crate) conn: Arc<Mutex<ConnectionHandle<()>>>,
    /// The shared session publishers attach their links on. Subscriptions get their own session
    /// each, so one slow consumer cannot exhaust the shared flow window.
    pub(crate) session: SharedSession,
    /// The sender links attached on that session, owned here rather than by the publisher handle
    /// that attached them. See [`SenderLink`] for why the connection has to own them.
    senders: Mutex<SenderLinks>,
    /// The addresses a sender link to which is preceded by an ask for a queue.
    pub(crate) dead_letters: DeadLetters,
    /// The pump tasks of the subscriptions on this connection, each ending a session of its own.
    pub(crate) pumps: Pumps,
    /// The reply link the requests share.
    pub(crate) replies: ReplyHub,
    /// Tells the client's socket to end; taken by the shutdown.
    abandon: StdMutex<Option<oneshot::Sender<()>>>,
    pub(crate) closed: AtomicBool,
    pub(crate) container_id: String,
    link_seq: AtomicU64,
    /// Tells the ids of this connection's requests from those of every other connection.
    request_token: u64,
    /// The runtime the connection was opened on, which runs every task the connection starts
    /// afterwards: a subscription's session and its pump. A subscription opened from another
    /// runtime (a handler on a dedicated thread) would otherwise leave both there, behind that
    /// thread's work and gone once its runtime stops, while the connection they serve lives on.
    pub(crate) runtime: Handle,
}

impl AmqpCore {
    pub(crate) fn ensure_open(&self) -> Result<(), AmqpError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(AmqpError::NotConnected);
        }
        Ok(())
    }

    /// The sender link for `address`, attached on first use and shared by every publisher on this
    /// connection for as long as the cache keeps it.
    // The map guard intentionally spans the attach so two callers cannot race a double-attach
    // for the same address.
    #[allow(clippy::significant_drop_tightening)]
    pub(crate) async fn sender_for(&self, address: &str) -> Result<Arc<SenderLink>, AmqpError> {
        let mut senders = self.senders.lock().await;
        // Publishes still waiting for their turn were started earlier, so this one goes behind them.
        if let Some(link) = senders.get(address)
            && !link.is_waited_for()
        {
            return Ok(link);
        }
        let mut asked = None;
        let turns = self.dead_letters.turns(address);
        let _turn;
        if let Some(turns) = &turns {
            // The place in the queue is taken under the lock, and the wait is outside it: publishes
            // to other addresses do not wait for this answer. Those to this one wait for their
            // turn, which keeps their order and makes one ask serve all. Unconstrained, because a
            // task out of its cooperative budget would be told "not yet" and given no place.
            let mut turn = pin!(unconstrained(turns.lock()));
            let taken = poll!(turn.as_mut());
            drop(senders);
            _turn = match taken {
                Poll::Ready(turn) => turn,
                Poll::Pending => turn.await,
            };
            senders = self.senders.lock().await;
            if let Some(link) = senders.get(address) {
                return Ok(link);
            }
            drop(senders);
            asked = Some(self.ask_for_queue(address).await?);
            senders = self.senders.lock().await;
        }
        // Checked again under the lock: shutdown drains the cache under it, and a link attached
        // afterwards would never be closed.
        self.ensure_open()?;
        let (sender, watch) = self
            .session
            .attach_sender(self.link_name("sender"), address)
            .await
            .map_err(|e| AmqpError::Attach {
                address: address.to_owned(),
                source: box_err(e),
            })?;
        // Released only now that the sender is on the address.
        drop(asked);
        let link = SenderLink::new(sender, watch, turns.clone(), address);
        Ok(senders.insert(address, link, &self.runtime))
    }

    /// Closes everything inwards - the subscriptions' sessions, the links, the session carrying
    /// them, then the connection - because each layer has to still be able to route the peer's
    /// answer to the one inside it. Every step runs even after an earlier one fails, and the
    /// report is the innermost failure: the outer ones after it are its consequences, not
    /// independent faults. `step` names the one in progress.
    async fn close(&self, step: &mut &'static str) -> Result<(), AmqpError> {
        *step = "the subscriptions' sessions";
        let sessions_ended = self.pumps.stop_all().await;
        *step = "the reply link";
        self.replies.stop().await;
        *step = "the publisher links";
        let senders_result = self.close_senders().await;
        *step = "the publishers' session";
        let session_result = self.session.end().await;
        *step = "the connection";
        let conn_result = self.close_connection(sessions_ended).await;
        senders_result?;
        session_result.map_err(AmqpError::Session)?;
        conn_result.map_err(|e| AmqpError::Connect(box_err(e)))?;
        Ok(())
    }

    /// Closes the sender links, reporting the first failure once all of them have been
    /// attempted. Runs before the session ends, because the peer answers each close with a detach
    /// the session still has to route.
    async fn close_senders(&self) -> Result<(), AmqpError> {
        let senders = mem::take(&mut *self.senders.lock().await);
        senders.close().await
    }

    /// Closes the connection, which takes the proof that no subscription session is still ending:
    /// a session's end that reaches the peer after the close is answered on a connection already
    /// in `CloseSent`, and the client reports that as `IllegalState`.
    async fn close_connection(
        &self,
        _sessions_ended: SessionsEnded,
    ) -> Result<(), ConnectionError> {
        self.conn.lock().await.close().await
    }

    /// A process-unique link name; `AMQP` link names must be unique per connection.
    pub(crate) fn link_name(&self, role: &str) -> String {
        let seq = self.link_seq.fetch_add(1, Ordering::Relaxed);
        format!("{}-{role}-{seq}", self.container_id)
    }

    /// The id of one request, unique among all connections: it travels as `message-id` too, and a
    /// broker may drop a message whose `message-id` it has seen on the address. The container id is
    /// the same for every replica and after a restart, so it is not enough.
    pub(crate) fn correlation_id(&self) -> String {
        let seq = self.link_seq.fetch_add(1, Ordering::Relaxed);
        format!(
            "{}-corr-{:016x}-{seq}",
            self.container_id, self.request_token
        )
    }

    /// Begins a subscription's session and attaches its receiver; runs on [`Self::runtime`].
    async fn open_subscription(
        self: Arc<Self>,
        address: AmqpAddress,
    ) -> Result<AmqpSubscriber, AmqpError> {
        // Taken before the session begins, so a subscription opening on one handle races no
        // shutdown on another: once the guard is out, the connection waits for this session
        // before it closes, and once shutdown has begun no session begins.
        let guard = self.pumps.guard()?;

        // Each subscription runs on its own session: flow-control windows are per session, so a
        // slow consumer must not share one with the publishers or with other subscriptions.
        let session = {
            let mut conn = self.conn.lock().await;
            Session::begin(&mut conn)
                .await
                .map_err(|e| AmqpError::Session(box_err(e)))?
        };

        AmqpSubscriber::attach(&self, session, address, guard).await
    }
}

/// The subscriptions' pump tasks, as the connection sees them: a signal that stops them and a way
/// to wait until every one has ended its session.
///
/// Why this is tracked at run time: a subscription's session is ended by its pump task, and that
/// task outlives the subscriber handle that started it, because dropping a handle cannot await a
/// session end. The connection therefore cannot close when its handles are gone; it closes when
/// the tasks say they are done, and [`SessionsEnded`] is how they say it.
pub(crate) struct Pumps {
    stop: watch::Sender<bool>,
    /// Cloned into each pump and dropped when the pump has ended its session; taken out by
    /// shutdown, after which no pump can start.
    running: StdMutex<Option<mpsc::Sender<()>>>,
    ended: Mutex<mpsc::Receiver<()>>,
}

/// What a pump task holds for as long as its session is live.
pub(crate) struct PumpGuard {
    pub(crate) stop: watch::Receiver<bool>,
    /// Never sent on: its drop is the signal that the session has ended.
    _running: mpsc::Sender<()>,
}

/// Proof that every subscription session on the connection has ended, which the connection's
/// close requires. Only [`Pumps::stop_all`] makes one.
pub(crate) struct SessionsEnded(());

impl Pumps {
    fn new() -> Self {
        let (stop, _) = watch::channel(false);
        let (running, ended) = mpsc::channel(1);
        Self {
            stop,
            running: StdMutex::new(Some(running)),
            ended: Mutex::new(ended),
        }
    }

    /// The guard a new pump task holds.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::NotConnected`] once shutdown has begun.
    pub(crate) fn guard(&self) -> Result<PumpGuard, AmqpError> {
        let running = self
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or(AmqpError::NotConnected)?;
        Ok(PumpGuard {
            stop: self.stop.subscribe(),
            _running: running,
        })
    }

    /// Stops every pump and waits until each has ended its session.
    async fn stop_all(&self) -> SessionsEnded {
        let running = self
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(running);
        self.stop.send_replace(true);
        // Every guard is a sender; the channel reports its end once the last one is dropped.
        let _ = self.ended.lock().await.recv().await;
        SessionsEnded(())
    }
}

impl fmt::Debug for AmqpCore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AmqpCore")
            .field("container_id", &self.container_id)
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// What a connected broker and every handle derived from it speak over: the live connection, or,
/// under the `testing` feature, the in-process transport the test harness connected instead.
///
/// Without the feature there is one variant, so the type is the connection handle itself and
/// every `match` on it is irrefutable: a production build carries no second transport and no
/// branch to it.
#[derive(Debug, Clone)]
pub(crate) enum Link {
    Amqp(Arc<AmqpCore>),
    #[cfg(feature = "testing")]
    InProcess(Arc<Bus>),
}

// The zero-cost promise of the in-process mode, held by the compiler: a build without it gives the
// link exactly the size of the connection handle it wraps.
#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<Link>() == size_of::<Arc<AmqpCore>>());

pub(crate) type CoreCell = Arc<OnceCell<Link>>;

/// The container id a service presents when it names none of its own.
const DEFAULT_CONTAINER_ID: &str = "ruststream";

/// An `AMQP` 1.0 broker for the `RustStream` messaging framework.
///
/// `new` is synchronous and records only configuration; the runtime dials once at startup via
/// the consuming [`Broker::connect`]. That is what lets a service compose with the synchronous
/// `#[ruststream::app]` builder.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream_amqp::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[subscriber(AmqpAddress::queue("orders"))]
/// async fn fulfil(order: &Order) -> HandlerOutcome {
///     tracing::info!(order.id, "fulfilling");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
///         AmqpBroker::new("amqp://localhost:5672")
///             .sasl(Sasl::plain("svc", "secret"))
///             .container_id("orders-svc"),
///         |b| b.include(fulfil),
///     )
/// }
/// # }
/// # fn main() {}
/// ```
///
/// A test runs the app `main` runs. With the `testing` feature, `TestApp::start` connects this
/// broker in process instead of dialling the server, and the test addresses it by its production
/// type:
///
/// ```
/// # #[cfg(feature = "testing")]
/// # mod demo {
/// use std::error::Error;
///
/// use ruststream::testing::TestApp;
/// use ruststream_amqp::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Debug, Deserialize, Serialize, PartialEq, Outgoing)]
/// #[outgoing(name = "orders")]
/// pub struct Order {
///     pub id: u64,
/// }
///
/// #[subscriber(AmqpAddress::queue("orders"))]
/// async fn accept(order: &Order) -> HandlerOutcome {
///     if order.id == 0 {
///         return HandlerOutcome::drop();
///     }
///     HandlerOutcome::ack()
/// }
///
/// /// The app `main` runs.
/// pub fn app() -> RustStream {
///     RustStream::new(AppInfo::new("orders", "0.1.0"))
///         .with_broker(AmqpBroker::new("amqp://broker:5672"), |b| b.include(accept))
/// }
///
/// pub async fn accepts_an_order() -> Result<(), Box<dyn Error>> {
///     let tb = TestApp::start(app()).await?;
///
///     // The publish returns once the handler it woke has settled.
///     tb.broker::<AmqpBroker>()
///         .message(&Order { id: 7 })
///         .publish()
///         .await?;
///
///     tb.broker::<AmqpBroker>()
///         .subscriber("orders")
///         .assert_called_once()
///         .with(&Order { id: 7 })
///         .settled(HandlerOutcome::ack());
///
///     tb.shutdown().await?;
///     Ok(())
/// }
/// # }
/// # #[cfg(feature = "testing")]
/// # #[tokio::main(flavor = "multi_thread", worker_threads = 2)]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// #     demo::accepts_an_order().await
/// # }
/// # #[cfg(not(feature = "testing"))]
/// # fn main() {}
/// ```
#[derive(Debug, Clone)]
#[must_use]
pub struct AmqpBroker {
    url: String,
    container_id: Option<String>,
    sasl: Option<Sasl>,
    #[cfg(any(feature = "rustls", feature = "native-tls"))]
    tls: Option<Tls>,
    // Shared with publishers handed out before connect; the consuming connect fills it.
    cell: CoreCell,
}

impl AmqpBroker {
    /// Records the connection URL (`amqp://` or, with a TLS feature, `amqps://` on a host name or an
    /// IPv4 address). No I/O.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            container_id: None,
            sasl: None,
            #[cfg(any(feature = "rustls", feature = "native-tls"))]
            tls: None,
            cell: Arc::new(OnceCell::new()),
        }
    }

    /// Sets the SASL profile. A URL with userinfo (`amqp://user:pass@host`, percent-decoded)
    /// selects PLAIN implicitly; an explicit profile set here wins.
    pub fn sasl(mut self, sasl: Sasl) -> Self {
        self.sasl = Some(sasl);
        self
    }

    /// Sets the TLS settings of the connection: the certificate authorities that verify the
    /// broker, and the client certificate the service presents, which is what
    /// [`Sasl::external`] logs in with. They need an `amqps://` URL; on an `amqp://` URL the
    /// broker refuses to start rather than connect in the clear.
    ///
    /// Available with the `rustls` or the `native-tls` feature; with both, `native-tls` builds the
    /// connection.
    ///
    /// # Examples
    ///
    /// ```
    /// # mod demo {
    /// use std::env;
    ///
    /// use ruststream_amqp::prelude::*;
    /// # use serde::Deserialize;
    /// #
    /// # #[derive(Deserialize)]
    /// # struct Order {
    /// #     id: u64,
    /// # }
    /// #
    /// # #[subscriber(AmqpAddress::queue("orders"))]
    /// # async fn handle(order: &Order) -> HandlerOutcome {
    /// #     tracing::info!(order.id, "accepted");
    /// #     HandlerOutcome::ack()
    /// # }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let pem = |name: &str| env::var(name).unwrap_or_default();
    ///     let tls = Tls::new()
    ///         .root_certificates(pem("AMQP_CA_PEM"))
    ///         .client_identity(pem("AMQP_CERT_PEM"), pem("AMQP_KEY_PEM"));
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
    ///         AmqpBroker::new("amqps://broker.internal:5671")
    ///             .tls(tls)
    ///             .sasl(Sasl::external()),
    ///         |b| b.include(handle),
    ///     )
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    #[cfg(any(feature = "rustls", feature = "native-tls"))]
    pub fn tls(mut self, tls: Tls) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Sets the `AMQP` container id identifying this service to the broker. Defaults to
    /// `"ruststream"`.
    pub fn container_id(mut self, id: impl Into<String>) -> Self {
        self.container_id = Some(id.into());
        self
    }

    /// A publisher sharing this broker's connection cell; buildable before `connect`.
    #[must_use]
    pub fn publisher(&self) -> AmqpPublisher {
        AmqpPublisher::new(Arc::clone(&self.cell))
    }

    /// The container this service presents on the connection: the name it set, or the default.
    fn container(&self) -> &str {
        self.container_id.as_deref().unwrap_or(DEFAULT_CONTAINER_ID)
    }

    /// The host and port a client connects to, over the protocol it speaks.
    fn coordinate(&self) -> ServerSpec {
        ServerSpec::from_url(&self.url, "amqp1").protocol_version("1.0")
    }
}

impl Broker for AmqpBroker {
    type Error = AmqpError;
    type Connected = ConnectedAmqpBroker;

    async fn connect(self) -> Result<Self::Connected, Self::Error> {
        let container_id = self.container().to_owned();
        let link = self
            .cell
            .get_or_try_init(async || {
                let url =
                    Url::parse(self.url.as_str()).map_err(|e| AmqpError::Connect(box_err(e)))?;
                // Read before the socket opens, so settings that cannot work cost no connection.
                // An `amqps://` URL without settings opens TLS with the default ones.
                #[cfg(any(feature = "rustls", feature = "native-tls"))]
                let connector = match (&self.tls, url.scheme()) {
                    (Some(settings), _) => {
                        tls::check_scheme(&url)?;
                        Some(settings.connector()?)
                    }
                    (None, "amqps") => Some(Tls::new().connector()?),
                    (None, _) => None,
                };
                let profile = sasl_profile(self.sasl.as_ref(), &url)?;
                let (stream, abandon) = Socket::new(open_socket(&url).await?);

                // The client's own `open` reads these off the URL; opening the socket here means
                // reading them here. The profile is this crate's choice, not the client's: one set
                // with `sasl` wins over the URL's userinfo, which the client would apply over it.
                let mut builder = Connection::builder()
                    .container_id(container_id.clone())
                    .scheme(url.scheme());
                if let Some(hostname) = url.host_str() {
                    builder = builder.hostname(hostname).sasl_hostname(hostname);
                }
                if let Some(domain) = url.domain() {
                    builder = builder.domain(domain);
                }
                // TLS, and with it EXTERNAL, is opened here; the client then runs the connection
                // over the stream as it would over a plain socket. See `tls::establish` for why.
                #[cfg(any(feature = "rustls", feature = "native-tls"))]
                let external =
                    connector.is_some() && matches!(profile, Some(SaslProfile::External));
                #[cfg(not(any(feature = "rustls", feature = "native-tls")))]
                let external = false;
                if let Some(profile) = profile.filter(|_| !external) {
                    builder = builder.sasl_profile(profile);
                }
                #[cfg(any(feature = "rustls", feature = "native-tls"))]
                let opened = match connector {
                    Some(connector) => {
                        let stream = tls::establish(stream, &url, &connector, external).await?;
                        builder.scheme("amqp").open_with_stream(stream).await
                    }
                    None => builder.open_with_stream(stream).await,
                };
                #[cfg(not(any(feature = "rustls", feature = "native-tls")))]
                let opened = builder.open_with_stream(stream).await;
                let mut conn = opened.map_err(|e| AmqpError::Connect(box_err(e)))?;
                let session = Session::begin(&mut conn)
                    .await
                    .map_err(|e| AmqpError::Session(box_err(e)))?;
                let conn = Arc::new(Mutex::new(conn));
                Ok::<_, AmqpError>(Link::Amqp(Arc::new(AmqpCore {
                    session: SharedSession::own(Arc::clone(&conn), session, &Handle::current()),
                    conn,
                    senders: Mutex::default(),
                    dead_letters: DeadLetters::default(),
                    pumps: Pumps::new(),
                    replies: ReplyHub::default(),
                    abandon: StdMutex::new(Some(abandon)),
                    closed: AtomicBool::new(false),
                    container_id,
                    link_seq: AtomicU64::new(0),
                    // The standard library's hasher is seeded from the system's randomness.
                    request_token: RandomState::new().build_hasher().finish(),
                    runtime: Handle::current(),
                })))
            })
            .await?
            .clone();
        // A clone connected in process filled the cell with the test transport: reusing it would
        // report a live connection that never opened a socket.
        #[cfg(feature = "testing")]
        if matches!(link, Link::InProcess(_)) {
            return Err(AmqpError::Connect(Box::from(
                "a clone of this broker is connected in process already, so it cannot connect to \
                 a server",
            )));
        }
        Ok(ConnectedAmqpBroker::new(link, self.cell))
    }
}

/// The in-process mode: the connected form a test runs the production app against, carrying the
/// in-process transport in place of the connection.
///
/// The URL is read as `connect` reads it, so a broker a service could not connect is not one a
/// test can connect either. Publishers handed out by [`AmqpBroker::publisher`] before this point
/// share the broker's connection cell, so they publish in process from here on, as they publish
/// over the connection once `connect` has run.
#[cfg(feature = "testing")]
impl InProcess for AmqpBroker {
    fn connect_in_process(self) -> impl Future<Output = Result<Self::Connected, Self::Error>> {
        let connected = in_process::check_url(&self.url).and_then(|()| {
            // The URL's half of the TLS settings is checked as `connect` checks it. The
            // certificates are not read: a test runs the service's logic, and the deployment's
            // certificates are not there.
            #[cfg(any(feature = "rustls", feature = "native-tls"))]
            if self.tls.is_some() {
                tls::check_scheme(
                    &Url::parse(&self.url).map_err(|e| AmqpError::Connect(box_err(e)))?,
                )?;
            }
            let fresh = Link::InProcess(Arc::new(Bus::default()));
            // A clone of this broker connected earlier filled the cell already; its handles and
            // this connected form then share that transport, as they share a connection. A clone
            // connected live filled it with a connection the harness cannot drive.
            let link = match self.cell.set(fresh.clone()) {
                Ok(()) => fresh,
                Err(_) => match self.cell.get().cloned() {
                    Some(Link::Amqp(_)) => {
                        return Err(AmqpError::Connect(Box::from(
                            "a clone of this broker is connected to a server already, so it \
                             cannot connect in process",
                        )));
                    }
                    Some(link) => link,
                    None => fresh,
                },
            };
            Ok(ConnectedAmqpBroker::new(link, self.cell))
        });
        ready(connected)
    }
}

#[cfg(feature = "testing")]
ruststream::register_testable_broker!(AmqpBroker);

/// `DescribeServer` reports the host and port the service connects to, which is what the
/// `AsyncAPI` document records for it. Credentials in the URL are not part of that coordinate and
/// do not reach the document: `ServerSpec::from_url` drops the userinfo an `amqp://` URL may
/// carry, so no broker crate has to remember to.
///
/// The protocol is `amqp1`, which is the specification's key for `AMQP` 1.0; `amqp` is the key for
/// `AMQP` 0.9.1, a different protocol that shares the scheme and the port. Neither a reader of the
/// document nor a tool generating a client from it can tell the two apart from the host, so the
/// version is spelled out beside the key.
impl DescribeServer for AmqpBroker {
    #[cfg(not(feature = "asyncapi"))]
    fn describe_server(&self) -> ServerSpec {
        self.coordinate()
    }

    /// The server binding carries the container id this service presents on the connection, which
    /// is how an operator finds its links in the broker's own console.
    #[cfg(feature = "asyncapi")]
    fn describe_server(&self) -> ServerSpec {
        self.coordinate()
            .bindings(bindings::server(self.container()))
    }
}

/// The typed witness that `connect` succeeded: holds the live connection directly.
#[derive(Debug)]
pub struct ConnectedAmqpBroker {
    pub(crate) link: Link,
    // Keeps the cell of publishers handed out before connect alive and filled.
    cell: CoreCell,
    /// The termini this connection opened subscriptions on, per address, which is what decides
    /// whom a publish reaches. Read by the test harness only, so it exists only with `testing`.
    #[cfg(feature = "testing")]
    termini: StdMutex<HashMap<String, Termini>>,
}

/// How many subscriptions of each terminus an address carries on one connection.
#[cfg(feature = "testing")]
#[derive(Debug, Default, Clone, Copy)]
struct Termini {
    anycast: usize,
    multicast: usize,
}

impl ConnectedAmqpBroker {
    fn new(link: Link, cell: CoreCell) -> Self {
        Self {
            link,
            cell,
            #[cfg(feature = "testing")]
            termini: StdMutex::new(HashMap::new()),
        }
    }

    /// A publisher from the connected form. It rides the same cell-backed publisher type as the
    /// early path; by now `connect` has filled the cell, so it resolves immediately.
    #[must_use]
    pub fn publisher(&self) -> AmqpPublisher {
        AmqpPublisher::new(Arc::clone(&self.cell))
    }

    /// A requester on this connection, as `policy` describes it.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use ruststream::{Broker, ConnectedBroker};
    /// use ruststream_amqp::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Stock {
    ///     available: bool,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "inventory.check", response = Stock)]
    /// struct CheckStock {
    ///     sku: &'static str,
    /// }
    ///
    /// let connected = AmqpBroker::new("amqp://localhost:5672").connect().await?;
    /// let inventory = connected.requester(Request::default());
    /// let stock = inventory
    ///     .message(&CheckStock { sku: "bolt" })
    ///     .request()
    ///     .response()
    ///     .await?;
    /// println!("available: {}", stock.available);
    /// connected.shutdown().await?;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn requester(&self, policy: AmqpRequest) -> AmqpRequester {
        AmqpRequester::new(self.publisher(), policy)
    }

    /// Opens a subscription described by `address`.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError`] when the descriptor is invalid, the session cannot begin, or the
    /// link cannot attach.
    pub async fn subscribe_address(
        &self,
        address: AmqpAddress,
    ) -> Result<AmqpSubscriber, AmqpError> {
        #[cfg(feature = "testing")]
        let (at, routing) = (address.address().to_owned(), address.routing());
        let subscriber = self.open(address).await?;
        #[cfg(feature = "testing")]
        self.opened(at, routing);
        Ok(subscriber)
    }

    async fn open(&self, address: AmqpAddress) -> Result<AmqpSubscriber, AmqpError> {
        address.validate()?;
        let core = match &self.link {
            Link::Amqp(core) => core,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                let deliveries = in_process::subscribe(bus, &address)?;
                return Ok(AmqpSubscriber::in_process(deliveries, &address));
            }
        };
        core.ensure_open()?;
        // Known before the first delivery, so before the first letter.
        if let Some(dead_letter) = address.dead_letter() {
            core.dead_letters.expect(dead_letter);
        }
        // The client starts the session's task on the runtime that begins it, and the pump is a
        // task too, so the whole opening runs on the connection's runtime whoever calls it. One
        // task per subscription opened, nothing per delivery.
        let opening = Arc::clone(core);
        match core.runtime.spawn(opening.open_subscription(address)).await {
            Ok(opened) => opened,
            Err(err) if err.is_panic() => resume_unwind(err.into_panic()),
            // The connection's runtime is stopping, so the session it would run on cannot start.
            Err(err) => Err(AmqpError::Session(box_err(err))),
        }
    }
}

/// Builds the receiver source for a descriptor, advertising the queue/topic capability when the
/// descriptor names one.
pub(crate) fn source_for(address: &AmqpAddress) -> Source {
    let mut source = Source::builder().address(address.address()).build();
    if let Some(capability) = address.capability() {
        source.capabilities = Some(Array::from(vec![Symbol::from(capability)]));
    }
    source
}

impl ConnectedBroker for ConnectedAmqpBroker {
    type Error = AmqpError;
    type Closed = ();

    async fn shutdown(self) -> Result<(), Self::Error> {
        let core = match self.link {
            Link::Amqp(core) => core,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                bus.close();
                return Ok(());
            }
        };
        core.closed.store(true, Ordering::Release);
        let mut step = "";
        let closed = timeout(CLOSE_LIMIT, core.close(&mut step)).await;
        // After a close the peer answered the client has stopped and there is nothing to tell;
        // after one it did not, this is what ends the connection and everything waiting on it.
        let abandon = core
            .abandon
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(abandon) = abandon {
            // Refused once the client has closed the socket itself.
            let _ = abandon.send(());
        }
        closed.unwrap_or_else(|_| {
            Err(AmqpError::Connect(Box::from(format!(
                "{step} did not close within {CLOSE_LIMIT:?}, so the connection was dropped"
            ))))
        })
    }
}

impl Subscribe for ConnectedAmqpBroker {
    type Subscriber = AmqpSubscriber;

    /// An `AMQP` 1.0 node is one address for both roles: a receiver attaches its source to it, a
    /// sender its target. A bare name is therefore also where a deferred copy is published to
    /// reach the subscription again, which is what makes `out_retry` usable on this broker without
    /// the mount site naming a destination.
    type Copies = AddressedCopies;

    async fn subscribe(&self, name: &str) -> Result<Self::Subscriber, Self::Error> {
        self.subscribe_address(AmqpAddress::raw(name)).await
    }

    /// The runtime applies the cap and publishes the dead letters, so the one thing the
    /// connection takes from a declaration is where they go: see
    /// [`AmqpAddress`](crate::AmqpAddress).
    fn declare_retry(
        &self,
        _name: &str,
        declaration: &RetryDeclaration,
    ) -> Result<(), DeclareRetryError> {
        match &self.link {
            Link::Amqp(core) => {
                if let Some(dead_letter) = declaration.dead_letter() {
                    core.dead_letters.expect(dead_letter);
                }
            }
            #[cfg(feature = "testing")]
            Link::InProcess(_) => {}
        }
        Ok(())
    }
}

impl DefaultPublish for ConnectedAmqpBroker {
    type Policy = AmqpPublish;
}

/// The harness's view of the connected broker: what it injects, what it reads back, the
/// coordinator it counts in-flight deliveries with, and whom a publish reaches.
///
/// # Panics
///
/// `inject` and `published` panic on a broker connected with `connect`: the harness drives only
/// the transport `connect_in_process` produced, and a live connection has no log to read and no
/// synchronous way to take a message.
#[cfg(feature = "testing")]
impl TestableBroker for ConnectedAmqpBroker {
    fn install_coordinator(&self, coordinator: Coordinator) {
        if let Link::InProcess(bus) = &self.link {
            bus.install(coordinator);
        }
    }

    fn inject(&self, message: OutgoingMessage<'_>) {
        if let Err(err) = in_process::inject(self.bus("inject"), &message) {
            panic!(
                "the injected message to {:?} is not one the broker takes: {err}",
                message.name()
            );
        }
    }

    fn published(&self, name: &str) -> Vec<RawMessage> {
        self.bus("published").published(name)
    }

    /// An `AMQP` 1.0 node routes by its exact address. Among the subscriptions on the address, a
    /// topic terminus gets a copy each, and the queue termini compete, so exactly one of them
    /// takes the message; a verbatim address counts as a queue, as the in-process transport
    /// delivers it. In process the answer names the queue subscription whose turn it is, because a
    /// live `TestApp` waits on the very subscription the answer names. A live connection knows
    /// only what it opened, and names the first queue subscription.
    fn routes(&self, destination: &str, subscriptions: &[&str]) -> Vec<usize> {
        let same_name = subscriptions
            .iter()
            .enumerate()
            .filter(|(_, name)| **name == destination)
            .map(|(position, _)| position);
        // In process the router says who is attached now, and whose turn it is; a live connection
        // has only what it opened.
        let termini = match &self.link {
            Link::InProcess(bus) => {
                let recipients = bus.recipients(destination);
                // The app's subscriptions of the name are the ones attached there, in the order it
                // opened them; where the two disagree (a subscription detached), the answer falls
                // back to counting.
                if recipients.len() == same_name.clone().count() {
                    return same_name
                        .zip(recipients)
                        .filter_map(|(position, reached)| reached.then_some(position))
                        .collect();
                }
                let (anycast, multicast) = bus.termini(destination);
                Some(Termini { anycast, multicast })
            }
            Link::Amqp(_) => self
                .termini
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(destination)
                .copied(),
        };
        match termini {
            Some(Termini { anycast, multicast }) => {
                same_name.take(multicast + anycast.min(1)).collect()
            }
            None => same_name.collect(),
        }
    }
}

#[cfg(feature = "testing")]
impl ConnectedAmqpBroker {
    /// Notes a subscription this connection opened, for [`TestableBroker::routes`].
    fn opened(&self, address: String, routing: Routing) {
        let mut termini = self.termini.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = termini.entry(address).or_default();
        match routing {
            Routing::Anycast => entry.anycast += 1,
            Routing::Multicast => entry.multicast += 1,
        }
        drop(termini);
    }

    /// The in-process transport, which is all the harness drives.
    fn bus(&self, what: &str) -> &Bus {
        match &self.link {
            Link::InProcess(bus) => bus,
            Link::Amqp(_) => panic!(
                "TestableBroker::{what} reached a broker connected with `connect`; the harness \
                 drives the transport `connect_in_process` produces"
            ),
        }
    }
}

// Re-exported for the subscriber module without making SettleMode a broker concern.
pub(crate) fn is_at_most_once(settle: SettleMode) -> bool {
    matches!(settle, SettleMode::AtMostOnce)
}

#[cfg(test)]
mod tests {
    use super::{AmqpBroker, DescribeServer};
    #[cfg(any(feature = "rustls", feature = "native-tls"))]
    use super::{Sasl, Tls};

    /// The URL carries the credentials the connection needs, and the description is published in
    /// the service's `AsyncAPI` document, so the two must not be the same string. The parsing is
    /// the core's (`ServerSpec::from_url`); what this holds is that the broker goes through it.
    #[test]
    fn a_url_carrying_credentials_describes_a_server_without_them() {
        let spec = AmqpBroker::new("amqp://artemis:artemis@broker.example.com:5672/prod")
            .describe_server();

        assert_eq!(spec.host.as_deref(), Some("broker.example.com:5672"));
        assert_eq!(spec.protocol, "amqp1");
        assert_eq!(spec.protocol_version.as_deref(), Some("1.0"));

        let host = spec.host.expect("a networked broker describes a host");
        assert!(!host.contains("artemis"), "the description leaked {host:?}");
        assert!(!host.contains('@'), "the description leaked {host:?}");
    }

    /// The TLS settings carry the service's private key, and the description is published.
    #[cfg(any(feature = "rustls", feature = "native-tls"))]
    #[test]
    fn tls_settings_stay_out_of_the_description() {
        let secret = "the-private-key-of-the-service";
        let spec = AmqpBroker::new("amqps://broker.example.com:5671")
            .tls(
                Tls::new()
                    .root_certificates("the-authority")
                    .client_identity("the-certificate", secret),
            )
            .sasl(Sasl::external())
            .describe_server();

        assert_eq!(spec.host.as_deref(), Some("broker.example.com:5671"));
        let described = format!("{spec:?}");
        for setting in [secret, "the-certificate", "the-authority"] {
            assert!(
                !described.contains(setting),
                "the description leaked {described}"
            );
        }
    }
}
