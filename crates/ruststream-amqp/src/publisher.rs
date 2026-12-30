//! [`AmqpPublisher`], its [`AmqpPublish`] policy, and native request/reply.

use std::fmt;
use std::future::{Future, ready};
use std::sync::Arc;
use std::time::Duration;

use fe2o3_amqp_types::messaging::{Data, Message, Outcome, Properties};
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
// Deprecated in the core, and still served.
#[allow(deprecated)]
use ruststream::RequestReply;
use ruststream::{
    FromFramework, OutgoingFor, PairError, PublishOutcome, PublishPolicy, Publisher, Take,
};
use tokio::sync::oneshot;

#[cfg(feature = "asyncapi")]
use crate::bindings;

use crate::broker::{AmqpCore, ConnectedAmqpBroker, CoreCell, Link};
use crate::error::AmqpError;
#[cfg(feature = "testing")]
use crate::in_process;
use crate::message::{AmqpMessage, Refused, fill, framed, keep, message_id_bytes, to_amqp_message};
use crate::publish_step::AmqpPublishOptions;
use crate::reply_link::{Registration, ReplyLink};
use crate::sender_links::SenderLink;

/// Publishes messages to `AMQP` addresses, one sender link per address, attached lazily on the
/// shared publisher session.
///
/// The connection keeps up to 128 sender links; past that it closes the least recently used idle
/// one, and a later publish to its address attaches it again.
///
/// Buildable before `connect` (it resolves the connection through the broker's shared cell) and
/// usable until `shutdown`; afterwards every publish reports
/// [`AmqpError::NotConnected`] instead of silently succeeding against a dead connection.
///
/// A publish waits for the peer's disposition, and anything but `accepted` returns
/// [`AmqpError::PublishNotAccepted`], so a refusal never passes as sent.
///
/// # Cancel safety
///
/// A dropped publish may still arrive, whatever its size, so publishing the message again may
/// deliver it twice.
///
/// # Examples
///
/// A handler body reaches this publisher through a slot the mount site pairs with
/// [`Publish`](crate::AmqpPublish). Here it answers each request on the private reply address
/// the requester named, which only the request tells, so the call site names it:
///
/// ```
/// # mod demo {
/// use ruststream_amqp::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// /// Names no destination, so the call site says where it goes.
/// #[derive(Serialize, Outgoing)]
/// struct Greeting {
///     text: String,
/// }
///
/// #[subscriber(AmqpAddress::queue("greeter"))]
/// async fn greet(
///     order: &Order,
///     ctx: &mut Context<'_, AmqpContext>,
///     Ctx(correlation): Ctx<ReplyCorrelation>,
///     Out(out): Out<impl Publisher<Options = AmqpPublishOptions>>,
/// ) -> HandlerOutcome {
///     // The requester named a private reply address; the answer echoes the correlation id back.
///     let Some(reply_to) = ctx.headers().reply_to().map(str::to_owned) else {
///         return HandlerOutcome::drop();
///     };
///     let greeting = Greeting {
///         text: format!("hello, order {}", order.id),
///     };
///     if out
///         .message(&greeting)
///         .to(reply_to)
///         .correlation_id(correlation)
///         .publish()
///         .await
///         .is_err()
///     {
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("greeter", "0.1.0")).with_broker(
///         AmqpBroker::new("amqp://artemis:artemis@localhost:5672"),
///         |b| b.include(greet).out(DefaultSlot, Publish),
///     )
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Clone)]
pub struct AmqpPublisher {
    cell: CoreCell,
}

impl fmt::Debug for AmqpPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AmqpPublisher").finish_non_exhaustive()
    }
}

impl AmqpPublisher {
    pub(crate) fn new(cell: CoreCell) -> Self {
        Self { cell }
    }

    /// What this publisher speaks over, once `connect` has filled the broker's cell.
    pub(crate) fn link(&self) -> Result<&Link, AmqpError> {
        self.cell.get().ok_or(AmqpError::NotConnected)
    }
}

/// The live connection behind a link, checked open.
pub(crate) fn open(core: &Arc<AmqpCore>) -> Result<&Arc<AmqpCore>, AmqpError> {
    core.ensure_open()?;
    Ok(core)
}

/// Sends one built message over a shared sender link and maps a non-accepted outcome to an
/// error, so a broker-side reject can never pass silently.
pub(crate) async fn send_message(
    link: &SenderLink,
    address: &str,
    message: Message<Data>,
) -> Result<(), AmqpError> {
    let outcome = link
        .send(address, async |sender| {
            // Batchable only hands the outcome out apart from the send: neither `ActiveMQ`
            // Artemis nor `RabbitMQ` holds it back for that.
            let outcome = sender.send_batchable(message).await?;
            Ok(async move { Ok(outcome.await?) })
        })
        .await?;
    accepted(outcome, address)
}

pub(crate) fn accepted(outcome: Outcome, address: &str) -> Result<(), AmqpError> {
    outcome
        .accepted_or_else(|outcome| AmqpError::PublishNotAccepted {
            address: address.to_owned(),
            outcome: format!("{outcome:?}"),
        })
        .map(|_| ())
}

impl Publisher for AmqpPublisher {
    /// The `AMQP` 1.0 body owns its bytes: the `data` section is a `Binary`, which is a vector
    /// the client keeps until the transfer is settled.
    type Payload = Take;
    type Error = AmqpError;

    /// No per-message settings. `AMQP` 1.0 does define fields that would qualify - `durable`,
    /// `priority` and `ttl` in the `header` section - but this crate publishes no `header` section
    /// at all, so there is nothing for a call site to adjust and nothing for a policy to default.
    type Options = AmqpPublishOptions;

    /// `options` sets the `AMQP` properties that travel apart from the headers: the typed
    /// `correlation-id` a reply carries back to its requester.
    ///
    /// A refusal before the client takes the message hands it back: a publisher that has not
    /// connected or outlived its connection, a header no `AMQP` property holds, a sender link the
    /// peer would not attach. Once the client sends it the message is the client's, and a send the
    /// peer refuses returns none.
    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Take>,
        options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> PublishOutcome<'msg, AmqpError, Take> {
        let correlation = options.and_then(|options| options.correlation_id.as_ref());
        let (link, msg) = keep(self.link(), msg)?;
        let (core, msg) = match link {
            Link::Amqp(core) => keep(open(core), msg)?,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => return in_process::publish(bus, msg, correlation),
        };
        let address = msg.name();
        // The message is built before the link is asked for, so a header that cannot travel is
        // refused without attaching a sender; its body moves in last, once nothing else can fail.
        let (mut message, msg) = keep(framed(&msg, correlation), msg)?;
        let (sender, msg) = keep(core.sender_for(address).await, msg)?;
        fill(&mut message, msg);
        Ok(send_message(&sender, address, message).await?)
    }
}

#[allow(deprecated)] // Deprecated in the core, and still served.
impl RequestReply for AmqpPublisher {
    type Reply = AmqpMessage;

    async fn request(
        &self,
        msg: OutgoingFor<'_, Take>,
        timeout: Duration,
    ) -> Result<Self::Reply, Self::Error> {
        let core = match self.link()? {
            Link::Amqp(core) => open(core)?,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => return in_process::request(bus, msg, timeout).await,
        };

        let correlation_id = core.correlation_id();
        // The destination is the caller's string and outlives the message the conversion takes.
        let address = msg.name();
        let exchange = async {
            // The message is built before anything is attached, so one that cannot travel is
            // refused at once.
            let message = to_amqp_message(msg, None).map_err(Refused::into_error)?;
            let mut outbound = prepare(core, address, message, correlation_id).await?;
            let sent = send_message(&outbound.sender, address, outbound.message);
            let answer = &mut outbound.answer;
            // The answer, or the link's end, can be ahead of the publish's outcome.
            let answered = tokio::select! {
                biased;
                answered = &mut *answer => answered,
                sent = sent => {
                    sent?;
                    answer.await
                }
            };
            answered.unwrap_or_else(|_| Err(outbound.link.ended()))
        };

        tokio::time::timeout(timeout, exchange)
            .await
            .unwrap_or(Err(AmqpError::RequestTimeout))
    }
}

/// A request ready to be sent: its sender, the message as it travels, and its place on the reply
/// link.
pub(crate) struct Outbound {
    pub(crate) sender: Arc<SenderLink>,
    pub(crate) message: Message<Data>,
    pub(crate) link: Arc<ReplyLink>,
    pub(crate) answer: oneshot::Receiver<Result<AmqpMessage, AmqpError>>,
    pub(crate) registered: Registration,
}

/// Everything a request needs before it leaves. Nothing of the request is sent yet.
pub(crate) async fn prepare(
    core: &Arc<AmqpCore>,
    address: &str,
    mut message: Message<Data>,
    correlation_id: String,
) -> Result<Outbound, AmqpError> {
    // The sender first: a request to an address the broker refuses attaches no reply link.
    let sender = core.sender_for(address).await?;
    let link = core
        .replies
        .link(&core.conn, || core.link_name("reply"), &core.runtime)?;
    let reply_to = link.address().await?;
    let properties = message.properties.get_or_insert_with(Properties::default);
    properties.reply_to = Some(reply_to);
    properties.correlation_id = Some(correlation_id.clone().into());
    let callers_id = properties.message_id.as_ref().map(message_id_bytes);
    // A responder may name the request by either. A `message-id` of the caller's stays.
    properties
        .message_id
        .get_or_insert_with(|| correlation_id.clone().into());
    // Registered before the request leaves, so no answer can be ahead of its entry, and with no
    // await since the address, so what is over by now was never sent to.
    let Some((answer, registered)) = link.register(correlation_id, callers_id) else {
        return Err(link.ended());
    };
    Ok(Outbound {
        sender,
        message,
        link,
        answer,
        registered,
    })
}

/// The publish policy for [`AmqpPublisher`]: pure declaration, constructible anywhere, paired
/// with the connected broker by the runtime after `connect`.
///
/// # Examples
///
/// In the prelude it is `Publish`. Here it sends each order's receipt:
///
/// ```
/// # mod demo {
/// use ruststream_amqp::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "receipts")]
/// struct Receipt {
///     order_id: u64,
/// }
///
/// #[subscriber(AmqpAddress::queue("orders"), reply)]
/// async fn issue_receipt(order: &Order) -> Receipt {
///     Receipt { order_id: order.id }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0"))
///         .with_broker(AmqpBroker::new("amqp://localhost:5672"), |b| {
///             b.include(issue_receipt).out_reply(Publish)
///         })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, Default)]
#[must_use]
pub struct AmqpPublish;

impl PublishPolicy<ConnectedAmqpBroker> for AmqpPublish {
    type Live = AmqpPublisher;

    fn pair(
        self,
        connected: &ConnectedAmqpBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(connected.publisher()))
    }

    /// The sender link this policy attaches puts its target on the destination the document
    /// reports, and the extension names that node address.
    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        bindings::target(channel)
    }

    /// A publish here waits for the peer's disposition and reports anything but `accepted` as an
    /// error, which is what a reader of the document needs to know about this operation. How the
    /// send is posted does not vary with the destination, so the name is not read here.
    #[cfg(feature = "asyncapi")]
    fn operation_bindings(&self, _channel: &str) -> Bindings {
        bindings::confirmed_posting()
    }

    /// A request made through this policy carries the `AMQP` `reply-to` property, and a handler
    /// reads it as the `reply-to` header, so a reply routed per delivery is routed from there.
    #[cfg(feature = "asyncapi")]
    fn reply_address_location(&self) -> Option<&'static str> {
        Some(bindings::REPLY_ADDRESS_LOCATION)
    }
}
