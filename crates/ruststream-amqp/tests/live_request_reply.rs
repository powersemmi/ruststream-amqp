//! How fast a request/reply round trip actually is against a real broker, gated behind
//! `AMQP_TEST_URL`.
//!
//! The pattern is small-write-then-wait on both sides, which is the case Nagle's algorithm is
//! wrong for: a reply written on a connection that is also writing dispositions waits for the
//! peer's delayed acknowledgement before it leaves the kernel. That wait is tens of milliseconds
//! and nothing in a log names it, so the deadline below is what says the socket is configured the
//! way a messaging client needs.
//!
//! Start a broker with `just brokers-up` (`ActiveMQ` Artemis), then:
//! `AMQP_TEST_URL=amqp://artemis:artemis@127.0.0.1:5672 cargo test --all-features -- --test-threads=1`.

use std::pin::pin;
use std::time::{Duration, Instant};

use futures::StreamExt;
use ruststream::Settle;
use ruststream::{
    Broker, ConnectedBroker, HeaderMap, IncomingMessage, OutgoingMessage, Publisher, RequestReply,
    Subscriber,
};
use ruststream_amqp::{AmqpAddress, AmqpBroker, AmqpError, ConnectedAmqpBroker};

use crate::live;

/// Round trips the run makes. Enough that one outlier cannot carry the average, few enough that
/// the run stays under a second either way and a failure is read from the report rather than
/// waited for.
const EXCHANGES: u32 = 25;

/// What one round trip may take on an idle local broker.
///
/// The crate's own cost is under a millisecond; a delayed acknowledgement is 23 to 45. The
/// deadline sits an order of magnitude above the first and well under the second, so it separates
/// the two rather than measuring the machine.
const PER_EXCHANGE: Duration = Duration::from_millis(10);

/// How long one request may wait for its answer before the test gives up on the broker.
const WAIT: Duration = Duration::from_secs(10);

/// The broker URL, or `None` to skip. Under `RUSTSTREAM_REQUIRE_LIVE` a missing one is a failure.
fn test_url() -> Option<String> {
    live::url("AMQP_TEST_URL")
}

async fn connect(url: &str) -> ConnectedAmqpBroker {
    AmqpBroker::new(url)
        .container_id(format!("rr-{}", std::process::id()))
        .connect()
        .await
        .expect("broker connects")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_reply_round_trip_is_not_paced_by_a_tcp_timer() {
    let Some(url) = test_url() else { return };
    let address = format!("rr.pace.{}", std::process::id());

    let responder = connect(&url).await;
    let mut subscriber = responder
        .subscribe_address(AmqpAddress::queue(&address))
        .await
        .expect("subscription opens");
    let answers = responder.publisher();
    let answering = tokio::spawn(async move {
        let mut stream = pin!(subscriber.stream());
        for _ in 0..EXCHANGES {
            let request = stream
                .next()
                .await
                .expect("the stream is open")
                .expect("the delivery is ok");
            let reply_to = request
                .headers()
                .reply_to()
                .expect("the request names a reply address")
                .to_owned();
            let mut headers = HeaderMap::new();
            if let Some(correlation_id) = request.headers().correlation_id() {
                headers.insert("correlation-id", correlation_id.to_owned());
            }
            request.ack().await.expect("ack succeeds");
            answers
                .publish(
                    OutgoingMessage::new(&reply_to, b"pong".as_slice()).with_headers(headers),
                    None,
                )
                .await
                .expect("the reply is published");
        }
    });

    let requester = connect(&url).await;
    let publisher = requester.publisher();
    let started = Instant::now();
    for _ in 0..EXCHANGES {
        let reply = publisher
            .request(OutgoingMessage::new(&address, b"ping".as_slice()), WAIT)
            .await
            .expect("the responder answers");
        assert_eq!(reply.payload(), b"pong");
    }
    let per_exchange = started.elapsed() / EXCHANGES;

    answering.await.expect("the responder finishes");
    requester.shutdown().await.expect("shutdown succeeds");
    responder.shutdown().await.expect("shutdown succeeds");

    assert!(
        per_exchange < PER_EXCHANGE,
        "a round trip took {per_exchange:?}, which is a delayed acknowledgement rather than this \
         crate: the connection's socket is left with Nagle's algorithm on"
    );
}

/// The `message-id` a caller puts on its request.
const CALLER_ID: &str = "order-42";

/// Sends one request carrying the caller's `message-id` to a responder that answers with that
/// `message-id` as the response's `correlation-id`, and returns how long the wait took and what
/// it ended with.
async fn answered_by_message_id(url: &str, address: &str) -> (Duration, Result<Vec<u8>, String>) {
    let responder = connect(url).await;
    let mut subscriber = responder
        .subscribe_address(AmqpAddress::queue(address))
        .await
        .expect("subscription opens");
    let answers = responder.publisher();
    let answering = tokio::spawn(async move {
        let mut stream = pin!(subscriber.stream());
        let request = stream
            .next()
            .await
            .expect("the stream is open")
            .expect("the delivery is ok");
        let reply_to = request
            .headers()
            .reply_to()
            .expect("the request names a reply address")
            .to_owned();
        let message_id = request
            .headers()
            .get_str("message-id")
            .expect("the request has a message-id")
            .to_owned();
        request.ack().await.expect("ack succeeds");
        assert_eq!(message_id, CALLER_ID, "the caller's message-id travels");
        let mut headers = HeaderMap::new();
        headers.insert("correlation-id", message_id);
        answers
            .publish(
                OutgoingMessage::new(&reply_to, b"pong".as_slice()).with_headers(headers),
                None,
            )
            .await
            .expect("the reply is published");
    });

    let requester = connect(url).await;
    let mut headers = HeaderMap::new();
    headers.insert("message-id", CALLER_ID);
    let started = Instant::now();
    let outcome = requester
        .publisher()
        .request(
            OutgoingMessage::new(address, b"ping".as_slice()).with_headers(headers),
            Duration::from_secs(5),
        )
        .await;
    let waited = started.elapsed();

    answering.await.expect("the responder finishes");
    requester.shutdown().await.expect("shutdown succeeds");
    responder.shutdown().await.expect("shutdown succeeds");
    (
        waited,
        outcome
            .map(|reply| reply.payload().to_vec())
            .map_err(|error| error.to_string()),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_response_correlated_by_the_callers_message_id_reaches_the_requester() {
    let Some(url) = test_url() else { return };
    let address = format!("rr.message-id.{}", std::process::id());
    let (waited, outcome) = answered_by_message_id(&url, &address).await;
    eprintln!("artemis: waited {waited:?}, ended with {outcome:?}");
    assert_eq!(outcome, Ok(b"pong".to_vec()), "waited {waited:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rabbitmq_response_correlated_by_the_callers_message_id_reaches_the_requester() {
    let mut results = Vec::new();
    for name in ["AMQP_TEST_RABBITMQ_URL", "AMQP_TEST_RABBITMQ_41_URL"] {
        let Some(url) = live::url(name) else { return };
        let (waited, outcome) = answered_by_message_id(&url, "/queues/rr.echo").await;
        eprintln!("{name}: waited {waited:?}, ended with {outcome:?}");
        results.push((name, outcome));
    }
    for (name, outcome) in results {
        assert_eq!(outcome, Ok(b"pong".to_vec()), "{name}");
    }
}

/// Both requests wait at the connection's one reply address. The first owns the `message-id`: the
/// second is sent like any other, and its end leaves the first's entry where it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_of_two_requests_with_one_message_id_keeps_it_when_the_second_ends() {
    let Some(url) = test_url() else { return };
    let address = format!("rr.shared-id.{}", std::process::id());
    let responder = connect(&url).await;
    let mut subscriber = responder
        .subscribe_address(AmqpAddress::queue(&address))
        .await
        .expect("subscription opens");
    let mut requests = pin!(subscriber.stream());
    let requester = connect(&url).await;
    let ask = |wait| {
        let publisher = requester.publisher();
        let address = address.clone();
        tokio::spawn(async move {
            let mut headers = HeaderMap::new();
            headers.insert("message-id", CALLER_ID);
            publisher
                .request(
                    OutgoingMessage::new(&address, b"ping".as_slice()).with_headers(headers),
                    wait,
                )
                .await
                .map(|reply| reply.payload().to_vec())
                .map_err(|error| error.to_string())
        })
    };

    let first = ask(WAIT);
    let request = requests
        .next()
        .await
        .expect("the stream is open")
        .expect("the delivery is ok");
    let reply_to = request
        .headers()
        .reply_to()
        .expect("the request names a reply address")
        .to_owned();
    request.ack().await.expect("ack succeeds");
    // Long enough for the queue to take it, short enough to end while the first still waits.
    let second = ask(Duration::from_secs(1));
    let request = requests
        .next()
        .await
        .expect("the stream is open")
        .expect("the delivery is ok");
    request.ack().await.expect("ack succeeds");
    assert_eq!(
        second.await.expect("joins"),
        Err(AmqpError::RequestTimeout.to_string())
    );

    let mut headers = HeaderMap::new();
    headers.insert("correlation-id", CALLER_ID);
    responder
        .publisher()
        .publish(
            OutgoingMessage::new(&reply_to, b"pong".as_slice()).with_headers(headers),
            None,
        )
        .await
        .expect("the reply is published");
    assert_eq!(first.await.expect("joins"), Ok(b"pong".to_vec()));

    requester.shutdown().await.expect("shutdown succeeds");
    responder.shutdown().await.expect("shutdown succeeds");
}
