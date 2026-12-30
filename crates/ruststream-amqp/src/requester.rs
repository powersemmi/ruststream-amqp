//! [`AmqpRequester`] and its [`AmqpRequest`] policy: requests over the connection's reply link.

use std::fmt;
use std::future::{Future, ready};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::{
    FromFramework, NoResponse, OutgoingFor, PairError, PendingResponse, PublishOutcome,
    PublishPolicy, Publisher, Requester, Take,
};
use tokio::sync::oneshot;
use tokio::sync::oneshot::error::TryRecvError;
use tokio::time::{Instant, timeout_at};

#[cfg(feature = "asyncapi")]
use crate::bindings;
use crate::broker::{ConnectedAmqpBroker, Link};
use crate::error::AmqpError;
#[cfg(feature = "testing")]
use crate::in_process;
use crate::message::{AmqpMessage, Refused, to_amqp_message};
use crate::publish_step::AmqpPublishOptions;
use crate::publisher::{AmqpPublisher, Outbound, accepted, open, prepare};
use crate::reply_link::{Registration, ReplyLink};

/// How long a request waits when neither the policy nor the call says.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// A message of at most this many encoded bytes travels as one transfer on any connection: the
/// smallest frame `AMQP` allows is 512 bytes, of which the frame header and the transfer take the
/// rest.
const ONE_TRANSFER: usize = 400;

const NOT_SENT: &str = "the request was not sent in time";
const UNCONFIRMED: &str = "the server did not confirm the request in time; it may have arrived";
const NO_RESPONSE: &str = "no response to the request came in time";

/// The headers the requester fills for itself.
const OWN_HEADERS: [&str; 2] = ["correlation-id", "reply-to"];

/// The request/reply policy: pure declaration, constructible anywhere, pairing into
/// [`AmqpRequester`]. In the prelude it is `Request`.
///
/// Each request waits 10 seconds for its response unless [`timeout`](Self::timeout) says
/// otherwise.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use std::time::Duration;
///
/// use ruststream_amqp::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     sku: String,
/// }
///
/// #[derive(Deserialize)]
/// struct Stock {
///     available: bool,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "inventory.check", response = Stock)]
/// struct CheckStock<'a> {
///     sku: &'a str,
/// }
///
/// #[subscriber(AmqpAddress::queue("orders"))]
/// async fn place(order: &Order, Out(inventory): Out<impl Requester>) -> HandlerOutcome {
///     let ask = CheckStock { sku: &order.sku };
///     match inventory.message(&ask).request().response().await {
///         Ok(stock) if stock.available => HandlerOutcome::ack(),
///         Ok(_) => HandlerOutcome::drop(),
///         Err(_) => HandlerOutcome::retry(),
///     }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0"))
///         .with_broker(AmqpBroker::new("amqp://localhost:5672"), |b| {
///             b.include(place)
///                 .out(DefaultSlot, Request::default().timeout(Duration::from_secs(2)))
///         })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub struct AmqpRequest {
    timeout: Duration,
}

impl Default for AmqpRequest {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_TIMEOUT,
        }
    }
}

impl AmqpRequest {
    /// How long each request waits for its response, counted from the sending. Defaults to 10
    /// seconds.
    ///
    /// One request departs from this with the publish builder's `timeout` step.
    ///
    /// # Examples
    ///
    /// ```
    /// # mod demo {
    /// use std::time::Duration;
    ///
    /// use ruststream_amqp::prelude::*;
    ///
    /// /// The requester a service publishes its requests through, outside a handler.
    /// fn requester(connected: &ConnectedAmqpBroker) -> AmqpRequester {
    ///     connected.requester(Request::default().timeout(Duration::from_secs(2)))
    /// }
    /// # use ruststream_amqp::{AmqpRequester, ConnectedAmqpBroker};
    /// # }
    /// # fn main() {}
    /// ```
    pub const fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

impl PublishPolicy<ConnectedAmqpBroker> for AmqpRequest {
    type Live = AmqpRequester;

    fn pair(
        self,
        connected: &ConnectedAmqpBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(connected.requester(self)))
    }

    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        bindings::target(channel)
    }

    #[cfg(feature = "asyncapi")]
    fn operation_bindings(&self, _channel: &str) -> Bindings {
        bindings::confirmed_posting()
    }

    #[cfg(feature = "asyncapi")]
    fn reply_address_location(&self) -> Option<&'static str> {
        Some(bindings::REPLY_ADDRESS_LOCATION)
    }
}

/// The live request/reply client: requests leave through the sender link of their address, and
/// their responses come to the one private reply address of the connection.
///
/// A request, sent through the publish builder (`.message(&value).request()`), goes to the address
/// the message names with `reply-to` set to the reply address and a generated `correlation-id`,
/// and returns once the server has accepted it. The responder publishes to the `reply-to` it
/// received, echoing the `correlation-id`, or the request's `message-id`.
///
/// A request may carry a `message-id` of its own. A retry with the same id may get the response to
/// the first attempt. A `correlation-id` or a `reply-to` of its own is refused: the requester
/// sets both.
///
/// Obtained from [`ConnectedAmqpBroker::requester`] or by pairing [`AmqpRequest`] at a mount site.
/// Like every live handle it aliases the connection and reports [`AmqpError::NotConnected`] once
/// the broker has shut down.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream_amqp::prelude::*;
/// use serde::{Deserialize, Serialize};
/// # use ruststream_amqp::{AmqpRequester, ConnectedAmqpBroker};
///
/// #[derive(Deserialize)]
/// struct Stock {
///     available: bool,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "inventory.check", response = Stock)]
/// struct CheckStock<'a> {
///     sku: &'a str,
/// }
///
/// async fn in_stock(inventory: &AmqpRequester, sku: &str) -> bool {
///     let ask = CheckStock { sku };
///     inventory
///         .message(&ask)
///         .request()
///         .response()
///         .await
///         .is_ok_and(|stock| stock.available)
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Clone)]
pub struct AmqpRequester {
    publisher: AmqpPublisher,
    timeout: Duration,
}

impl fmt::Debug for AmqpRequester {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AmqpRequester")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl AmqpRequester {
    pub(crate) const fn new(publisher: AmqpPublisher, policy: AmqpRequest) -> Self {
        Self {
            publisher,
            timeout: policy.timeout,
        }
    }
}

impl Publisher for AmqpRequester {
    type Payload = Take;
    type Error = AmqpError;
    type Options = AmqpPublishOptions;

    /// Publishes `msg` without expecting a response, as [`AmqpPublisher`] does.
    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Take>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, AmqpError, Take> {
        self.publisher.send(msg, options, by).await
    }
}

/// How far a request has got on its way out.
#[derive(Clone, Copy)]
enum Stage {
    /// The client has not been handed the message.
    Waiting,
    /// The client has it, and it has not said that the message left.
    Handing,
    /// The message left; the server has not said what it did with it.
    Sent,
}

impl Requester for AmqpRequester {
    type Pending = AmqpPendingResponse;

    /// Sends `msg` to the address it names and returns once the server has accepted it.
    ///
    /// The time of the request (`timeout`, or the policy's) starts here, so it covers attaching
    /// the links and waiting for the link's credit. A request the client had not sent by then
    /// ends in [`AmqpError::RequestTimeout`]. One it had sent, or may have, before the server
    /// confirmed it is returned as sent: the server may have it, and sending it again could
    /// deliver it twice. Its wait ends at once, with the response if it has come. Both are logged
    /// as a warning of the target `ruststream_amqp`.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::InvalidRequest`] when `msg` carries a `correlation-id` or `reply-to`
    /// of its own; [`AmqpError::RequestTimeout`] when the time ran out before the request was
    /// sent; [`AmqpError::PublishNotAccepted`] when the server refuses it;
    /// [`AmqpError::NotConnected`] once the broker has shut down; and otherwise what a publish
    /// returns.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future gives the response up. The request itself may still have been sent.
    async fn send_request(
        &self,
        msg: OutgoingFor<'_, Take>,
        options: Option<&Self::Options>,
        timeout: Option<Duration>,
        _by: FromFramework,
    ) -> Result<AmqpPendingResponse, AmqpError> {
        refuse_own_correlation(&msg, options)?;
        let timeout = timeout.unwrap_or(self.timeout);
        // A time too long for the clock is no limit.
        let until = Instant::now().checked_add(timeout);
        let core = match self.publisher.link()? {
            Link::Amqp(core) => open(core)?,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                let address = msg.name().into();
                let sent = in_process::send_request(bus, msg)?;
                return Ok(AmqpPendingResponse::new(
                    Awaited::InProcess(sent),
                    address,
                    timeout,
                    until,
                ));
            }
        };

        let address = msg.name();
        // The bytes the headers and the body take, at most, without the properties set below.
        let size = msg
            .headers()
            .iter()
            .map(|(name, value)| name.len() + value.len() + 16)
            .sum::<usize>()
            + msg.payload().len()
            + address.len();
        let correlation_id = core.correlation_id();
        // The id twice, as `correlation-id` and `message-id`, and the two section headers.
        let size = size + 2 * correlation_id.len() + 64;
        let message = to_amqp_message(msg, None).map_err(Refused::into_error)?;
        let outbound = {
            let preparing = pin!(prepare(core, address, message, correlation_id));
            before(until, preparing).await
        }
        .ok_or_else(|| {
            warn_out_of_time(NOT_SENT, address, timeout, until);
            AmqpError::RequestTimeout
        })??;
        let Outbound {
            sender,
            message,
            link,
            answer,
            registered,
        } = outbound;
        let size = size
            + message
                .properties
                .as_ref()
                .and_then(|p| p.reply_to.as_ref())
                .map_or(0, String::len);

        let mut stage = Stage::Waiting;
        // A block of its own: the send is dropped before `stage` is read.
        let sent = {
            let sending = pin!(sender.send(address, async |sender| {
                stage = Stage::Handing;
                let outcome = sender.send_batchable(message).await?;
                stage = Stage::Sent;
                Ok(async move { Ok(outcome.await?) })
            }));
            before(until, sending).await
        };
        let confirmed = match sent {
            Some(outcome) => {
                accepted(outcome?, address)?;
                true
            }
            // A transfer of one frame that the client still holds has not left.
            None if matches!(stage, Stage::Waiting)
                || (matches!(stage, Stage::Handing) && size <= ONE_TRANSFER) =>
            {
                warn_out_of_time(NOT_SENT, address, timeout, until);
                return Err(AmqpError::RequestTimeout);
            }
            None => {
                warn_out_of_time(UNCONFIRMED, address, timeout, until);
                false
            }
        };
        let awaited = Awaited::Server {
            answer,
            link,
            _registered: registered,
        };
        let shared = Arc::clone(sender.address());
        let mut pending = AmqpPendingResponse::new(awaited, shared, timeout, until);
        pending.confirmed = confirmed;
        Ok(pending)
    }
}

/// What `future` gives, unless `until` comes first.
///
/// The future is pinned by the caller: taken by value it would be held twice in this one.
async fn before<F: Future>(until: Option<Instant>, future: Pin<&mut F>) -> Option<F::Output> {
    match until {
        Some(until) => timeout_at(until, future).await.ok(),
        None => Some(future.await),
    }
}

/// Refuses a request that names its own correlation: the requester sets it.
fn refuse_own_correlation(
    msg: &OutgoingFor<'_, Take>,
    options: Option<&AmqpPublishOptions>,
) -> Result<(), AmqpError> {
    if let Some(name) = OWN_HEADERS
        .into_iter()
        .find(|name| msg.headers().get(name).is_some())
    {
        return Err(AmqpError::InvalidRequest(format!(
            "a request sets `{name}` itself; send it without that header"
        )));
    }
    if options.is_some_and(|options| options.correlation_id.is_some()) {
        return Err(AmqpError::InvalidRequest(
            "a request sets `correlation-id` itself; send it without `.correlation_id(..)`"
                .to_owned(),
        ));
    }
    Ok(())
}

/// Says which request ran out of time, once for each.
fn warn_out_of_time(what: &str, address: &str, timeout: Duration, until: Option<Instant>) {
    let waited = until.map_or(timeout, |until| timeout + until.elapsed());
    tracing::warn!(target: "ruststream_amqp", address, waited = ?waited, "{what}");
}

/// Where the response to a sent request arrives.
enum Awaited {
    Server {
        answer: oneshot::Receiver<Result<AmqpMessage, AmqpError>>,
        link: Arc<ReplyLink>,
        _registered: Registration,
    },
    #[cfg(feature = "testing")]
    InProcess(in_process::Sent),
}

impl Awaited {
    async fn answer(&mut self) -> Result<AmqpMessage, AmqpError> {
        match self {
            Self::Server { answer, link, .. } => answer.await.unwrap_or_else(|_| Err(link.ended())),
            #[cfg(feature = "testing")]
            Self::InProcess(sent) => sent.answer().await,
        }
    }

    /// The response that has come, without waiting for one.
    fn arrived(&mut self) -> Option<Result<AmqpMessage, AmqpError>> {
        match self {
            Self::Server { answer, link, .. } => match answer.try_recv() {
                Ok(answered) => Some(answered),
                Err(TryRecvError::Empty) => None,
                Err(TryRecvError::Closed) => Some(Err(link.ended())),
            },
            // Every request in process is confirmed.
            #[cfg(feature = "testing")]
            Self::InProcess(_) => None,
        }
    }
}

/// A request that is sent and waits for its response, as
/// [`send_request`](Requester::send_request) of [`AmqpRequester`] gives it back.
///
/// It owns its place on the reply link it was sent on: a response that arrives before
/// [`wait`](PendingResponse::wait) is called is kept, and dropping the value gives the response
/// up.
///
/// # Examples
///
/// ```
/// # mod demo {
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
/// struct CheckStock<'a> {
///     sku: &'a str,
/// }
///
/// /// Sends the question, records the order as waiting, then reads the answer.
/// async fn reserve<P: Requester>(inventory: &P, sku: &str) -> bool {
///     let Ok(sent) = inventory.message(&CheckStock { sku }).request().await else {
///         return false;
///     };
///     tracing::info!(sku, "waiting for the inventory");
///     sent.response().await.is_ok_and(|stock| stock.available)
/// }
/// # }
/// # fn main() {}
/// ```
pub struct AmqpPendingResponse {
    awaited: Awaited,
    address: Arc<str>,
    timeout: Duration,
    until: Option<Instant>,
    /// Whether the server accepted the request. One it has not is over.
    confirmed: bool,
}

impl AmqpPendingResponse {
    const fn new(
        awaited: Awaited,
        address: Arc<str>,
        timeout: Duration,
        until: Option<Instant>,
    ) -> Self {
        Self {
            awaited,
            address,
            timeout,
            until,
            confirmed: true,
        }
    }
}

impl fmt::Debug for AmqpPendingResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AmqpPendingResponse")
            .field("address", &self.address)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl PendingResponse for AmqpPendingResponse {
    type Response = AmqpMessage;
    type Error = AmqpError;

    /// Waits for the response until the time of the request runs out, which is logged as a
    /// warning of the target `ruststream_amqp`. A response that is already here is returned even
    /// past that time.
    async fn wait(mut self) -> Result<AmqpMessage, NoResponse<AmqpError>> {
        if !self.confirmed {
            // Said once already, when the time ran out.
            let arrived = self.awaited.arrived().ok_or(NoResponse::TimedOut)?;
            return arrived.map_err(NoResponse::Failed);
        }
        let answered = {
            let answer = pin!(self.awaited.answer());
            before(self.until, answer).await
        };
        let Some(answered) = answered else {
            warn_out_of_time(NO_RESPONSE, &self.address, self.timeout, self.until);
            return Err(NoResponse::TimedOut);
        };
        answered.map_err(NoResponse::Failed)
    }

    fn time_left(&self) -> Duration {
        if !self.confirmed {
            return Duration::ZERO;
        }
        self.until.map_or(Duration::MAX, |until| {
            until.saturating_duration_since(Instant::now())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::env;

    use ruststream::{Broker, ConnectedBroker, HeaderMap, OutgoingMessage};

    use super::*;
    use crate::broker::AmqpBroker;

    // A dropped request must not leave its entries on the link: nobody is left to reclaim them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_sent_request_leaves_no_entry() {
        let Ok(url) = env::var("AMQP_TEST_URL") else {
            assert!(
                env::var_os("RUSTSTREAM_REQUIRE_LIVE").is_none(),
                "AMQP_TEST_URL is unset"
            );
            return;
        };
        let connected = AmqpBroker::new(url).connect().await.expect("connect");
        let requester = connected.requester(AmqpRequest::default());
        let mut headers = HeaderMap::new();
        headers.insert("message-id", "order-42");
        let sent = requester
            .send_request(
                OutgoingMessage::new("requester.dropped", b"ask".as_slice()).with_headers(headers),
                None,
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("sent");
        let Ok(Link::Amqp(core)) = requester.publisher.link() else {
            unreachable!("a live connection")
        };
        assert_eq!(
            core.replies.waiting(),
            2,
            "the id and the caller's message-id"
        );

        drop(sent);

        assert_eq!(core.replies.waiting(), 0, "a dropped request left an entry");
        connected.shutdown().await.expect("shutdown");
    }
}
