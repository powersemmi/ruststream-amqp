//! The service's publish policies, in its own app under the harness.
//!
//! A routes file names policies (`.out_reply(Publish)`), and a handler body names the capability
//! its slot needs. These cases mount each of them in one app, run it through `TestApp` with the
//! broker in process, and assert the behaviour behind them: what a committed transaction
//! publishes, what an aborted one does not, and what a request gets back.
//!
//! The framework's own contract suites for the same capabilities run against this broker in
//! `conformance_amqp.rs`; what is here is the mount site, which those suites do not exercise.

#![cfg(feature = "testing")]

use std::pin::pin;
use std::time::Duration;

use futures::{Stream, StreamExt};
use ruststream::testing::{InProcess, TestApp};
use ruststream::{
    Broker, Bytes, ConnectedBroker, HeaderMap, IncomingMessage, OutgoingMessage, Settle, Subscriber,
};
use ruststream_amqp::prelude::*;
use ruststream_amqp::{AmqpMessage, AmqpPublisher};
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};

/// The broker's address; the in-process mode dials nothing.
const URL: &str = "amqp://broker.example.com:5672";

const WAIT: Duration = Duration::from_secs(1);
/// Long enough that a reply in this process would have arrived, short enough to keep the negative
/// case quick.
const MISS: Duration = Duration::from_millis(150);

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Outgoing)]
struct Order {
    id: u64,
}

#[subscriber(AmqpAddress::queue("orders"), reply("confirmations"))]
async fn confirm(order: &Order) -> Result<Order, HandlerOutcome> {
    Ok(Order { id: order.id })
}

#[subscriber(AmqpAddress::queue("orders.default"), reply("confirmations.default"))]
async fn confirm_by_default(order: &Order) -> Result<Order, HandlerOutcome> {
    Ok(Order { id: order.id })
}

/// The request payload rides the byte lane, as it does in the request/reply example.
#[derive(Deserialized)]
struct Who<'a>(&'a [u8]);

/// The reply carries its own bytes and names no destination, so the per-request reply address
/// fills the `to(..)` position.
#[derive(Outgoing, Serialized)]
struct Greeting(Vec<u8>);

#[subscriber(AmqpAddress::queue("greeter"))]
async fn greet(
    who: &Who<'_>,
    ctx: &mut Context<'_>,
    Out(out): Out<impl Publisher>,
) -> HandlerOutcome {
    let Some(reply_to) = ctx.headers().reply_to().map(str::to_owned) else {
        return HandlerOutcome::drop();
    };
    let mut headers = HeaderMap::new();
    if let Some(correlation_id) = ctx.headers().correlation_id() {
        headers.insert("correlation-id", correlation_id.to_owned());
    }
    let greeting = Greeting(format!("hello, {}", String::from_utf8_lossy(who.0)).into_bytes());
    if out
        .message(&greeting)
        .to(reply_to)
        .with_headers(headers)
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[subscriber(AmqpAddress::queue("relays"))]
async fn relay(order: &Order, Out(out): Out<impl RequestReply>) -> HandlerOutcome {
    let _ = order.id;
    // Nothing is mounted on the requested address, so this handler settles on the timeout: the
    // point is that the slot binds and the failure surfaces, in process as on a server.
    match out
        .request(OutgoingMessage::new("nobody", b"ping".as_slice()), MISS)
        .await
    {
        Ok(_) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

#[subscriber(AmqpAddress::queue("relays.live"))]
async fn relay_to_greeter(order: &Order, Out(out): Out<impl RequestReply>) -> HandlerOutcome {
    let _ = order.id;
    match out
        .request(OutgoingMessage::new("greeter", b"world".as_slice()), WAIT)
        .await
    {
        Ok(reply) if reply.payload() == b"hello, world" => HandlerOutcome::ack(),
        _ => HandlerOutcome::drop(),
    }
}

/// The service's app, on the broker it is handed.
fn app_on(broker: AmqpBroker) -> RustStream {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(broker, |b| {
        let chain = b
            .include(confirm)
            .out_reply(Publish)
            // No publisher named: the broker's default policy carries the reply.
            .include(confirm_by_default)
            .include(greet)
            .out(DefaultSlot, Publish)
            .include(relay)
            .out(DefaultSlot, Publish)
            .include(relay_to_greeter)
            .out(DefaultSlot, Publish);
        #[cfg(feature = "transaction")]
        let chain = chain
            .include(transactional::post_batch)
            .out(DefaultSlot, TransactionalPublish);
        chain
    })
}

/// The service's app, the one `main` runs.
fn app() -> RustStream {
    app_on(AmqpBroker::new(URL))
}

// The mount site a routes file writes in production.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_production_policy_carries_the_reply() {
    let tb = TestApp::start(app()).await.expect("startup failed");

    tb.broker::<AmqpBroker>()
        .message(&Order { id: 1 })
        .to("orders")
        .publish()
        .await
        .expect("publish failed");

    tb.broker::<AmqpBroker>()
        .published::<Order>("confirmations")
        .assert_called_once()
        .with(&Order { id: 1 });

    tb.shutdown().await.expect("shutdown failed");
}

// A mount site that names no publisher falls back to the broker's default policy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_default_reply_publisher_is_the_production_policy() {
    let tb = TestApp::start(app()).await.expect("startup failed");

    tb.broker::<AmqpBroker>()
        .message(&Order { id: 2 })
        .to("orders.default")
        .publish()
        .await
        .expect("publish failed");

    tb.broker::<AmqpBroker>()
        .published::<Order>("confirmations.default")
        .assert_called_once()
        .with(&Order { id: 2 });

    tb.shutdown().await.expect("shutdown failed");
}

#[cfg(feature = "transaction")]
mod transactional {
    use ruststream::testing::TestApp;
    use ruststream_amqp::prelude::*;
    use serde::{Deserialize, Serialize};

    use super::{Order, app};

    /// Whether the handler settles its batch with a commit or an abort, so one handler covers both
    /// halves of the contract from the same mount.
    #[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Outgoing)]
    pub(super) struct Batch {
        pub(super) keep: bool,
    }

    #[subscriber(AmqpAddress::queue("batches"))]
    pub(super) async fn post_batch(
        batch: &Batch,
        Out(out): Out<impl TransactionalPublisher>,
    ) -> HandlerOutcome {
        if out.begin_transaction().await.is_err() {
            return HandlerOutcome::drop();
        }
        for id in 0..2 {
            if out
                .message(&Order { id })
                .to("ledger")
                .publish()
                .await
                .is_err()
            {
                let _ = out.abort().await;
                return HandlerOutcome::drop();
            }
        }
        let settled = if batch.keep {
            out.commit().await
        } else {
            out.abort().await
        };
        if settled.is_err() {
            return HandlerOutcome::drop();
        }
        HandlerOutcome::ack()
    }

    // The handler binds the capability, the mount site binds the policy that carries it, and the
    // ledger shows only what was committed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_publishes_and_an_abort_publishes_nothing() {
        let tb = TestApp::start(app()).await.expect("startup failed");

        tb.broker::<AmqpBroker>()
            .message(&Batch { keep: true })
            .to("batches")
            .publish()
            .await
            .expect("publish failed");
        let committed: Vec<Order> = tb
            .broker::<AmqpBroker>()
            .published::<Order>("ledger")
            .decoded();
        assert_eq!(
            committed,
            vec![Order { id: 0 }, Order { id: 1 }],
            "a commit must publish the whole buffer, in publish order",
        );

        tb.broker::<AmqpBroker>()
            .message(&Batch { keep: false })
            .to("batches")
            .publish()
            .await
            .expect("publish failed");
        let after_abort: Vec<Order> = tb
            .broker::<AmqpBroker>()
            .published::<Order>("ledger")
            .decoded();
        assert_eq!(
            after_abort, committed,
            "an aborted batch must add nothing to what the ledger already had",
        );

        tb.broker::<AmqpBroker>()
            .subscriber("batches")
            .assert_called(2)
            .settled(HandlerOutcome::ack());

        tb.shutdown().await.expect("shutdown failed");
    }
}

// The requester is a publisher the test took off the service's broker before the harness
// connected it, as an external client of the service would hold one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_reaches_a_mounted_responder_and_comes_back_correlated() {
    let broker = AmqpBroker::new(URL);
    let requester = broker.publisher();
    let tb = TestApp::start(app_on(broker))
        .await
        .expect("startup failed");

    let reply = requester
        .request(OutgoingMessage::new("greeter", b"world".as_slice()), WAIT)
        .await
        .expect("the mounted responder must answer");
    assert_eq!(reply.payload(), b"hello, world");

    tb.shutdown().await.expect("shutdown failed");
}

// A handler body that binds the request capability mounts, and the timeout it settles on is the
// transport's, not a stub that always succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_binding_the_request_capability_settles_on_the_timeout() {
    let tb = TestApp::start(app()).await.expect("startup failed");

    tb.broker::<AmqpBroker>()
        .message(&Order { id: 3 })
        .to("relays")
        .publish()
        .await
        .expect("publish failed");

    tb.broker::<AmqpBroker>()
        .subscriber("relays")
        .assert_called_once()
        .settled(HandlerOutcome::drop());

    tb.shutdown().await.expect("shutdown failed");
}

// A whole exchange inside one run: a handler requests, another handler answers, and the harness
// still reaches a standstill - the reply is counted in flight and consumed like any other
// delivery, so a service doing request/reply from a handler is testable at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_can_complete_a_request_against_a_handler_next_to_it() {
    let tb = TestApp::start(app()).await.expect("startup failed");

    tb.broker::<AmqpBroker>()
        .message(&Order { id: 4 })
        .to("relays.live")
        .publish()
        .await
        .expect("the exchange must drive the run to a standstill");

    tb.broker::<AmqpBroker>()
        .subscriber("relays.live")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.broker::<AmqpBroker>()
        .subscriber("greeter")
        .assert_called_once()
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("shutdown failed");
}

// The negative half at the transport: nothing answers, so the request must fail once its timeout
// elapses rather than hang or resolve with an unrelated message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_nobody_answers_times_out() {
    let broker = AmqpBroker::new(URL)
        .connect_in_process()
        .await
        .expect("connect failed");

    let err = broker
        .publisher()
        .request(OutgoingMessage::new("nobody", b"ping".as_slice()), MISS)
        .await
        .expect_err("an unanswered request must not resolve");
    assert!(matches!(err, AmqpError::RequestTimeout), "got {err}");
}

// A clone connected in process holds the test transport in the shared cell; a live connect of
// another clone is refused rather than reported as a connection that never opened a socket.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_connect_after_an_in_process_one_is_refused() {
    let broker = AmqpBroker::new(URL);
    let live = broker.clone();
    let _in_process = broker.connect_in_process().await.expect("connect failed");

    let refused = live.connect().await;
    assert!(
        matches!(refused, Err(AmqpError::Connect(_))),
        "got {refused:?}"
    );
}

// The client takes the TLS server name from the URL's domain. For an `amqps://` URL the parser
// keeps a host name or an IPv4 address there, but a bracketed IPv6 address gives it none, and the
// live open fails on it. So that app does not start under the harness either, while the same app
// on a host name or an IPv4 address does.
#[cfg(any(feature = "rustls", feature = "native-tls"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_amqps_url_on_an_ipv6_address_does_not_start() {
    let url = "amqps://[2001:db8::10]:5671";
    let refused = TestApp::start(app_on(AmqpBroker::new(url)))
        .await
        .err()
        .unwrap_or_else(|| panic!("{url} must not start: the client finds no TLS server name"));
    assert!(
        refused.to_string().contains("IPv6 address"),
        "{url}: got {refused}"
    );

    for url in ["amqps://broker.example.com:5671", "amqps://192.0.2.10:5671"] {
        let tb = TestApp::start(app_on(AmqpBroker::new(url)))
            .await
            .unwrap_or_else(|e| panic!("{url} must start: {e}"));
        tb.shutdown().await.expect("shutdown failed");
    }
}

// The ladder makes the owner's misuse a compile error; what stays checkable at runtime is a handle
// that aliases the transport. Both ends of its life must refuse, because a live publisher does: it
// has no connection to send on before `connect`, and none after `shutdown`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aliasing_publisher_refuses_outside_the_connection() {
    let broker = AmqpBroker::new(URL);
    let early = broker.publisher();

    let before = early
        .publish(OutgoingMessage::new("orders", b"early".as_slice()), None)
        .await
        .expect_err("a publish before connect must not report success");
    assert!(
        matches!(before.error(), AmqpError::NotConnected),
        "got {before}"
    );
    let unsent = before
        .into_message()
        .expect("the refusal hands the message back");
    assert_eq!((unsent.name(), unsent.payload()), ("orders", &b"early"[..]));

    let connected = broker.connect_in_process().await.expect("connect failed");
    early
        .publish(OutgoingMessage::new("orders", b"live".as_slice()), None)
        .await
        .expect("the same handle publishes once the broker is connected");

    connected.shutdown().await.expect("shutdown failed");
    let after = early
        .publish(OutgoingMessage::new("orders", b"late".as_slice()), None)
        .await
        .expect_err("a publish after shutdown must not report success");
    assert!(
        matches!(after.error(), AmqpError::NotConnected),
        "got {after}"
    );
    let unsent = after
        .into_message()
        .expect("the refusal hands the message back");
    assert_eq!((unsent.name(), unsent.payload()), ("orders", &b"late"[..]));
}

// A sender with no target address is an anonymous one, and the peer rejects a message that names
// no destination: the in-process transport refuses it the same way rather than logging it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_to_the_empty_address_is_refused() {
    let broker = AmqpBroker::new(URL)
        .connect_in_process()
        .await
        .expect("connect failed");

    let err = broker
        .publisher()
        .publish(OutgoingMessage::new("", b"nowhere".as_slice()), None)
        .await
        .expect_err("a message to the empty address must not be accepted")
        .into_error();
    assert!(
        matches!(err, AmqpError::PublishNotAccepted { .. }),
        "got {err}"
    );
}

// `reply-to` is a string property, so bytes that are not UTF-8 have no form there: the publish
// fails naming the header, where a lossy conversion would send a reply address nobody listens on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_header_its_property_cannot_hold_fails_the_publish() {
    let broker = AmqpBroker::new(URL);
    let publisher = broker.publisher();
    let tb = TestApp::start(app_on(broker))
        .await
        .expect("startup failed");

    let mut headers = HeaderMap::new();
    headers.insert("reply-to", Bytes::from_static(&[b'r', 0xff]));
    let err = publisher
        .publish(
            OutgoingMessage::new("orders", br#"{"id":1}"#.as_slice()).with_headers(headers),
            None,
        )
        .await
        .expect_err("a reply address that is not UTF-8 must not be rewritten");
    let err = err.into_error();
    assert!(
        matches!(
            &err,
            AmqpError::UnsupportedHeader { address, header, .. }
                if address == "orders" && header == "reply-to"
        ),
        "got {err}"
    );
    tb.settle().await.expect("the run settles");
    tb.broker::<AmqpBroker>()
        .published::<Order>("confirmations")
        .assert_not_called();

    tb.shutdown().await.expect("shutdown failed");
}

/// What the last handler of the correlation chain saw as its delivery's reply correlation.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "typed.seen")]
struct Seen {
    correlation: String,
}

/// Asks with a numeric correlation id, the way a Java or .NET requester does.
#[subscriber(AmqpAddress::queue("typed.start"))]
async fn ask(
    order: &Order,
    Out(out): Out<impl Publisher<Options = AmqpPublishOptions>>,
) -> HandlerOutcome {
    let sent = out
        .message(order)
        .to("typed.orders")
        .correlation_id(AmqpId::Ulong(7))
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// Answers through the reply position, which the `Correlate` transform correlates.
#[subscriber(AmqpAddress::queue("typed.orders"), reply("typed.receipts"))]
async fn answer(order: &Order, Ctx(_id): Ctx<ReplyCorrelation>) -> Order {
    order.clone()
}

/// Reports the correlation the answer arrived with.
#[subscriber(AmqpAddress::queue("typed.receipts"), reply)]
async fn observe(_order: &Order, Ctx(correlation): Ctx<ReplyCorrelation>) -> Seen {
    Seen {
        correlation: format!("{correlation:?}"),
    }
}

// The in-process transport frames a typed correlation the way a live one does, and the reply
// position carries it back in its type.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_through_the_reply_position_keeps_the_typed_correlation() {
    let app = RustStream::new(AppInfo::new("correlation", "0.1.0")).with_broker(
        AmqpBroker::new(URL),
        |b| {
            b.include(ask)
                .out(DefaultSlot, Publish)
                .include(answer)
                .out_reply(Publish)
                .transform(Correlate)
                .include(observe)
                .out_reply(Publish)
        },
    );
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.broker::<AmqpBroker>()
        .message(&Order { id: 1 })
        .to("typed.start")
        .publish()
        .await
        .expect("publish failed");
    tb.settle().await.expect("the run settles");

    tb.broker::<AmqpBroker>()
        .published::<Seen>("typed.seen")
        .assert_called_once()
        .with(&Seen {
            correlation: "Some(Ulong(7))".to_owned(),
        });

    tb.shutdown().await.expect("shutdown failed");
}

// A transaction is declared over the connection, so one begun after the shutdown fails, as on the
// live publisher.
#[cfg(feature = "transaction")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_begun_after_shutdown_is_refused() {
    let broker = AmqpBroker::new(URL)
        .connect_in_process()
        .await
        .expect("connect failed");
    let publisher = broker.transactional_publisher();
    broker.shutdown().await.expect("shutdown failed");

    let err = publisher
        .begin_transaction()
        .await
        .expect_err("a transaction on a closed connection must not begin");
    assert!(matches!(err, AmqpError::NotConnected), "got {err}");
}

// The in-process mode reads the broker's URL as `connect` does, so a broker the service could not
// connect is not one a test connects either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_url_connect_refuses_is_refused_in_process() {
    for url in ["not a url", "http://broker.example.com:5672"] {
        let err = AmqpBroker::new(url)
            .connect_in_process()
            .await
            .expect_err("a URL the client cannot open must not connect");
        assert!(matches!(err, AmqpError::Connect(_)), "{url}: got {err}");
    }
}

// The same as against a server (`live_shutdown.rs`): the shutdown ends a waiting request at once,
// and reports that the connection is shutting down.
#[tokio::test(start_paused = true)]
async fn a_request_waiting_for_its_reply_ends_when_the_broker_shuts_down() {
    let connected = AmqpBroker::new(URL)
        .connect_in_process()
        .await
        .expect("connect failed");
    let asking = connected.publisher();
    let request = tokio::spawn(async move {
        let started = Instant::now();
        let outcome = asking
            .request(
                OutgoingMessage::new("nobody", b"ask".as_slice()),
                Duration::from_secs(30),
            )
            .await;
        (outcome.map(drop), started.elapsed())
    });
    sleep(Duration::from_millis(500)).await;
    connected.shutdown().await.expect("shutdown succeeds");

    let (outcome, waited) = request.await.expect("the request task joins");
    assert_eq!(
        outcome.expect_err("nobody answers").to_string(),
        "amqp receive error on '(dynamic)': the connection is shutting down"
    );
    assert!(waited < Duration::from_secs(5), "waited {waited:?}");
}

/// A delivery as a subscription hands it out.
type Delivered = Result<AmqpMessage, AmqpError>;

/// Sends a request under the caller's `message-id` and returns the wait, to be joined.
fn ask_as(
    publisher: AmqpPublisher,
    message_id: &'static str,
    wait: Duration,
) -> JoinHandle<Result<Vec<u8>, String>> {
    tokio::spawn(async move {
        let mut headers = HeaderMap::new();
        headers.insert("message-id", message_id);
        publisher
            .request(
                OutgoingMessage::new("asks", b"ping".as_slice()).with_headers(headers),
                wait,
            )
            .await
            .map(|reply| reply.payload().to_vec())
            .map_err(|error| error.to_string())
    })
}

/// The reply address the next request on `requests` names.
async fn reply_address(requests: &mut (impl Stream<Item = Delivered> + Unpin)) -> String {
    let request = requests
        .next()
        .await
        .expect("the stream is open")
        .expect("the delivery is ok");
    let address = request
        .headers()
        .reply_to()
        .expect("the request names a reply address")
        .to_owned();
    request.ack().await.expect("ack succeeds");
    address
}

/// Answers the request that waits at `reply_to`, correlated by `correlation_id`.
async fn respond(publisher: &AmqpPublisher, reply_to: &str, correlation_id: &'static str) {
    let mut headers = HeaderMap::new();
    headers.insert("correlation-id", correlation_id);
    publisher
        .publish(
            OutgoingMessage::new(reply_to, b"pong".as_slice()).with_headers(headers),
            None,
        )
        .await
        .expect("the reply is published");
}

#[tokio::test(start_paused = true)]
async fn a_response_correlated_by_the_callers_message_id_reaches_the_request() {
    let connected = AmqpBroker::new(URL)
        .connect_in_process()
        .await
        .expect("connect failed");
    let mut subscriber = connected
        .subscribe_address(AmqpAddress::queue("asks"))
        .await
        .expect("subscription opens");
    let mut requests = pin!(subscriber.stream());
    let publisher = connected.publisher();

    let asked = ask_as(publisher.clone(), "order-42", Duration::from_secs(5));
    let reply_to = reply_address(&mut requests).await;
    respond(&publisher, &reply_to, "order-42").await;

    assert_eq!(asked.await.expect("joins"), Ok(b"pong".to_vec()));
}

/// Of two waiting requests with one `message-id` the first owns it, as on a server, where both
/// wait at one reply address.
#[tokio::test(start_paused = true)]
async fn the_first_of_two_requests_with_one_message_id_owns_it() {
    let connected = AmqpBroker::new(URL)
        .connect_in_process()
        .await
        .expect("connect failed");
    let mut subscriber = connected
        .subscribe_address(AmqpAddress::queue("asks"))
        .await
        .expect("subscription opens");
    let mut requests = pin!(subscriber.stream());
    let publisher = connected.publisher();

    let first = ask_as(publisher.clone(), "order-42", Duration::from_secs(30));
    let first_at = reply_address(&mut requests).await;
    let second = ask_as(publisher.clone(), "order-42", Duration::from_secs(1));
    let second_at = reply_address(&mut requests).await;
    respond(&publisher, &second_at, "order-42").await;

    assert_eq!(
        second.await.expect("joins"),
        Err(AmqpError::RequestTimeout.to_string())
    );
    respond(&publisher, &first_at, "order-42").await;
    assert_eq!(first.await.expect("joins"), Ok(b"pong".to_vec()));
}
