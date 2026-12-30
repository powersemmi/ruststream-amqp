//! [`AmqpRequester`](ruststream_amqp::AmqpRequester) over the in-process transport.

#![cfg(feature = "testing")]

use std::pin::pin;
use std::time::Duration;

use futures::{FutureExt, StreamExt};
use ruststream::testing::{InProcess, TestApp};
use ruststream::{
    ConnectedBroker, FromFramework, HeaderMap, IncomingMessage, NoResponse, OutgoingMessage,
    PendingResponse, Publisher, Requester, Settle, Subscriber,
};
use ruststream_amqp::prelude::*;
use ruststream_amqp::{AmqpMessage, AmqpPendingResponse, AmqpRequester, ConnectedAmqpBroker};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep};

/// The broker's address; the in-process mode dials nothing.
const URL: &str = "amqp://broker.example.com:5672";

async fn connect() -> ConnectedAmqpBroker {
    AmqpBroker::new(URL)
        .connect_in_process()
        .await
        .expect("connect failed")
}

async fn ask(
    requester: &AmqpRequester,
    to: &str,
    headers: HeaderMap,
    options: Option<&AmqpPublishOptions>,
    wait: Duration,
) -> Result<AmqpPendingResponse, AmqpError> {
    requester
        .send_request(
            OutgoingMessage::new(to, b"ask".as_slice()).with_headers(headers),
            options,
            Some(wait),
            FromFramework::__VALUE,
        )
        .await
}

#[tokio::test]
async fn a_request_with_a_correlation_of_its_own_is_refused_before_it_is_sent() {
    let connected = connect().await;
    let mut subscriber = connected
        .subscribe_address(AmqpAddress::queue("asks"))
        .await
        .expect("subscription opens");
    let mut requests = pin!(subscriber.stream());
    let requester = connected.requester(Request::default());
    let refusal = |asked: Result<AmqpPendingResponse, AmqpError>| {
        asked.map(drop).expect_err("refused").to_string()
    };

    for name in ["correlation-id", "reply-to"] {
        let mut headers = HeaderMap::new();
        headers.insert(name, "mine");
        let asked = ask(&requester, "asks", headers, None, Duration::from_secs(1)).await;
        assert_eq!(
            refusal(asked),
            format!(
                "amqp request refused: a request sets `{name}` itself; send it without that header"
            )
        );
    }
    let mut options = AmqpPublishOptions::default();
    options.correlation_id = Some(AmqpId::Ulong(7));
    let asked = ask(
        &requester,
        "asks",
        HeaderMap::new(),
        Some(&options),
        Duration::from_secs(1),
    )
    .await;
    assert_eq!(
        refusal(asked),
        "amqp request refused: a request sets `correlation-id` itself; send it without \
         `.correlation_id(..)`"
    );

    assert!(requests.next().now_or_never().is_none(), "nothing was sent");
}

/// Answers the request at the head of `requests`, correlated by its `correlation-id`.
async fn answer(
    connected: &ConnectedAmqpBroker,
    requests: &mut (impl futures::Stream<Item = Result<AmqpMessage, AmqpError>> + Unpin),
) {
    let request = requests
        .next()
        .await
        .expect("the stream is open")
        .expect("a delivery");
    let mut headers = HeaderMap::new();
    let correlation_id = request.headers().correlation_id().expect("set").to_owned();
    headers.insert("correlation-id", correlation_id);
    let to = request.headers().reply_to().expect("set").to_owned();
    request.ack().await.expect("ack succeeds");
    connected
        .publisher()
        .publish(
            OutgoingMessage::new(&to, b"pong".as_slice()).with_headers(headers),
            None,
        )
        .await
        .expect("the response is published");
}

#[tokio::test(start_paused = true)]
async fn a_response_is_kept_past_the_time_of_the_request() {
    let connected = connect().await;
    let mut subscriber = connected
        .subscribe_address(AmqpAddress::queue("asks"))
        .await
        .expect("subscription opens");
    let mut requests = pin!(subscriber.stream());
    let requester = connected.requester(Request::default());

    let sent = ask(
        &requester,
        "asks",
        HeaderMap::new(),
        None,
        Duration::from_secs(1),
    )
    .await
    .expect("sent");
    answer(&connected, &mut requests).await;
    sleep(Duration::from_secs(2)).await;

    assert_eq!(sent.time_left(), Duration::ZERO);
    let response = sent.wait().await.expect("the response is here");
    assert_eq!(response.payload(), b"pong");
}

#[tokio::test(start_paused = true)]
async fn the_time_of_a_request_counts_from_the_sending() {
    let connected = connect().await;
    let requester = connected.requester(Request::default().timeout(Duration::from_secs(3)));

    let sent = requester
        .send_request(
            OutgoingMessage::new("nobody", b"ask".as_slice()),
            None,
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("sent");
    assert_eq!(
        sent.time_left(),
        Duration::from_secs(3),
        "the policy's time"
    );
    sleep(Duration::from_secs(3)).await;

    let waiting = Instant::now();
    let outcome = sent.wait().await.map(drop);
    assert!(matches!(outcome, Err(NoResponse::TimedOut)), "{outcome:?}");
    assert_eq!(waiting.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_shutdown_ends_a_sent_request_with_the_cause() {
    let connected = connect().await;
    let requester = connected.requester(Request::default());
    let sent = ask(
        &requester,
        "nobody",
        HeaderMap::new(),
        None,
        Duration::from_secs(30),
    )
    .await
    .expect("sent");

    let waiting = Instant::now();
    let (outcome, shut_down) = tokio::join!(sent.wait(), connected.shutdown());
    shut_down.expect("shutdown succeeds");

    let Err(NoResponse::Failed(error)) = outcome.map(drop) else {
        panic!("the broker failed before a response came");
    };
    assert_eq!(
        error.to_string(),
        "amqp receive error on '(dynamic)': the connection is shutting down"
    );
    assert_eq!(waiting.elapsed(), Duration::ZERO);

    let refused = ask(
        &requester,
        "nobody",
        HeaderMap::new(),
        None,
        Duration::from_secs(1),
    )
    .await;
    assert!(matches!(refused, Err(AmqpError::NotConnected)));
}

#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "notes", response = Priced)]
struct Note {
    id: u64,
}

#[tokio::test]
async fn a_requester_publishes_a_message_that_expects_no_response() {
    let connected = connect().await;
    let mut subscriber = connected
        .subscribe_address(AmqpAddress::queue("notes"))
        .await
        .expect("subscription opens");
    let mut notes = pin!(subscriber.stream());
    let requester = connected.requester(Request::default());

    requester
        .message(&Note { id: 7 })
        .publish()
        .await
        .expect("published");

    let note = notes.next().await.expect("open").expect("a delivery");
    assert_eq!(note.payload(), br#"{"id":7}"#);
    assert!(note.headers().reply_to().is_none(), "it asks for nothing");
    note.ack().await.expect("ack succeeds");
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "prices", response = Priced)]
struct Price {
    id: u64,
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Priced {
    amount: u64,
}

/// Sends a request and gives it up without waiting.
#[subscriber(AmqpAddress::queue("orders"))]
async fn give_up(order: &Order, Out(pricing): Out<impl Requester>) -> HandlerOutcome {
    let sent = pricing.message(&Price { id: order.id }).request().await;
    if sent.map(drop).is_err() {
        return HandlerOutcome::drop();
    }
    HandlerOutcome::ack()
}

#[subscriber(AmqpAddress::queue("prices"), reply("unrouted"))]
async fn price(request: &Price) -> Priced {
    Priced {
        amount: request.id * 10,
    }
}

#[ruststream::app]
fn pricing_app() -> impl App {
    RustStream::new(AppInfo::new("pricing", "0.1.0")).with_broker(AmqpBroker::new(URL), |b| {
        b.include(give_up)
            .out(DefaultSlot, Request::default())
            .include(price)
            .out_reply(Publish)
            .transform(ToRequester)
    })
}

/// The response to a request that is given up reaches nobody, and the harness still sees the
/// reaction end.
#[tokio::test]
async fn a_given_up_request_leaves_the_app_settled() {
    let tb = TestApp::start(pricing_app()).await.expect("the app starts");

    tb.broker::<AmqpBroker>()
        .message(&Order { id: 1 })
        .publish()
        .await
        .expect("publishes");
    tb.settle().await.expect("settles");

    tb.broker::<AmqpBroker>()
        .subscriber("prices")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.shutdown().await.expect("shutdown");
}
