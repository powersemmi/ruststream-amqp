//! A clean shutdown reports no error, gated behind `AMQP_TEST_URL`.
//!
//! A subscription runs on a session of its own, ended by the task that pumps its deliveries. The
//! connection closes only after every such session has ended: a session that ends after the close
//! is answered on a connection already in `CloseSent`, and the client then reports the ordinary
//! stop as `IllegalState`. The race lost roughly one stop in four, so one cycle proves nothing and
//! the test runs many.
//!
//! A subscription the broker refuses has a session too, and the same holds for it: the refusal is
//! reported once that session has ended. These cases hold the broker's answer to the end back
//! through [`Proxy`], so one run decides.
//!
//! Start a broker with `just brokers-up` (`ActiveMQ` Artemis), then:
//! `AMQP_TEST_URL=amqp://artemis:artemis@127.0.0.1:5672 cargo test --all-features -- --test-threads=1`.

use std::pin::pin;
use std::time::{Duration, Instant};

use futures::StreamExt;
use ruststream::Settle;
#[cfg(feature = "testing")]
use ruststream::testing::InProcess;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutgoingMessage, Publisher, RequestReply, Subscriber,
};
use ruststream_amqp::{AmqpAddress, AmqpBroker, AmqpSubscriber, ConnectedAmqpBroker};
use tokio::time::{sleep, timeout};

use crate::live;
use crate::live_lost_connection::{HELD, answer, connect};
use crate::live_overlapping::SHUT_DOWN;
use crate::proxy::Proxy;

/// Start-and-stop cycles per test: enough that a race lost one stop in four cannot pass by luck.
const CYCLES: usize = 16;

/// Messages published per cycle. One is consumed; the rest are in flight on the link when the
/// stop begins, which is the load under which the subscription's teardown is slowest.
const IN_FLIGHT: usize = 64;

const RECV_TIMEOUT: Duration = Duration::from_secs(10);

/// The broker URL, or `None` to skip. Under `RUSTSTREAM_REQUIRE_LIVE` a missing one is a failure.
fn test_url() -> Option<String> {
    live::url("AMQP_TEST_URL")
}

/// Connects, subscribes, and consumes one delivery; the subscription is returned still open.
async fn consume_one(
    url: &str,
    address: &str,
    cycle: usize,
) -> (ConnectedAmqpBroker, AmqpSubscriber) {
    let connected = AmqpBroker::new(url)
        .container_id(format!("shutdown-{}-{cycle}", std::process::id()))
        .connect()
        .await
        .expect("broker connects");
    let mut subscriber = connected
        .subscribe_address(AmqpAddress::queue(address))
        .await
        .expect("subscription opens");
    let publisher = connected.publisher();
    for _ in 0..IN_FLIGHT {
        publisher
            .publish(OutgoingMessage::new(address, b"one".as_slice()), None)
            .await
            .expect("publish succeeds");
    }
    {
        let mut stream = pin!(subscriber.stream());
        let delivery = timeout(RECV_TIMEOUT, stream.next())
            .await
            .expect("the delivery arrives")
            .expect("the stream is open")
            .expect("the delivery is ok");
        assert_eq!(delivery.payload(), b"one");
        delivery.ack().await.expect("ack succeeds");
    }
    (connected, subscriber)
}

/// The order the runtime stops in: the subscription is dropped, then the broker shuts down.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_after_the_subscription_is_dropped_reports_no_error() {
    let Some(url) = test_url() else { return };
    let address = format!("it.shutdown.dropped.{}", std::process::id());

    for cycle in 0..CYCLES {
        let (connected, subscriber) = consume_one(&url, &address, cycle).await;
        drop(subscriber);
        if let Err(err) = connected.shutdown().await {
            panic!("cycle {cycle}: a clean shutdown reported {err}");
        }
    }
}

/// A subscription still open when the broker shuts down is ended by the shutdown, before the
/// connection closes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_under_an_open_subscription_reports_no_error() {
    let Some(url) = test_url() else { return };
    let address = format!("it.shutdown.open.{}", std::process::id());

    for cycle in 0..CYCLES {
        let (connected, mut subscriber) = consume_one(&url, &address, cycle).await;
        if let Err(err) = connected.shutdown().await {
            panic!("cycle {cycle}: a clean shutdown reported {err}");
        }
        // The shutdown ended the subscription: the stream hands over what it had already
        // received and then ends, and none of those deliveries can be settled any more.
        let mut stream = pin!(subscriber.stream());
        while let Some(next) = timeout(RECV_TIMEOUT, stream.next())
            .await
            .expect("the ended subscription does not wait")
        {
            let delivery = next.expect("the delivery is ok");
            assert!(
                delivery.ack().await.is_err(),
                "cycle {cycle}: an ack after shutdown reported success"
            );
        }
    }
}

/// The in-process transport answers a settlement after shutdown the way a server connection
/// does: the session the disposition would travel on has ended, so the ack reports an error
/// rather than success.
#[cfg(feature = "testing")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_in_process_transport_refuses_a_settlement_after_shutdown() {
    let connected = AmqpBroker::new("amqp://broker.example.com:5672")
        .connect_in_process()
        .await
        .expect("the broker connects in process");
    let mut subscriber = connected
        .subscribe_address(AmqpAddress::queue("orders"))
        .await
        .expect("subscription opens");
    connected
        .publisher()
        .publish(OutgoingMessage::new("orders", b"one".as_slice()), None)
        .await
        .expect("publish succeeds");
    let mut stream = pin!(subscriber.stream());
    let delivery = timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("the delivery arrives")
        .expect("the stream is open")
        .expect("the delivery is ok");

    connected.shutdown().await.expect("shutdown succeeds");
    assert!(
        delivery.ack().await.is_err(),
        "an ack after shutdown reported success"
    );
}

/// An address the stand does not create on first use, so an attach to it is refused.
fn missing(case: &str) -> String {
    format!("closed.{case}.{}", std::process::id())
}

/// A refused subscription is reported only once the peer has answered the end of its session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_subscription_waits_for_the_end_of_its_session() {
    let Some(url) = test_url() else { return };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "refused").await;

    proxy.hold_next_end();
    {
        let mut subscribing =
            pin!(connected.subscribe_address(AmqpAddress::queue(missing("waits"))));
        tokio::select! {
            _ = &mut subscribing => panic!("the refusal came before the session ended"),
            () = answer(proxy.end_held()) => {}
        }
        assert!(
            timeout(HELD, &mut subscribing).await.is_err(),
            "the refusal came while the end was unanswered"
        );
        proxy.release_end();
        let refused = answer(subscribing)
            .await
            .map(drop)
            .expect_err("the broker has no such address");
        assert!(refused.is_address_not_found(), "{refused}");
    }

    answer(connected.shutdown())
        .await
        .expect("shutdown succeeds");
}

/// A subscription given up while its refused session is ending still holds the shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_given_up_while_its_session_ends_holds_the_shutdown() {
    let Some(url) = test_url() else { return };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "given-up").await;

    proxy.hold_next_end();
    let subscribing = connected.subscribe_address(AmqpAddress::queue(missing("given-up")));
    assert!(
        timeout(HELD, subscribing).await.is_err(),
        "the refusal came while the end was unanswered"
    );
    answer(proxy.end_held()).await;
    let mut shutting_down = tokio::spawn(connected.shutdown());
    assert!(
        timeout(HELD, &mut shutting_down).await.is_err(),
        "the connection closed before the session ended"
    );
    proxy.release_end();
    answer(shutting_down)
        .await
        .expect("the shutdown does not panic")
        .expect("shutdown succeeds");
}

/// A peer that never answers the end holds neither the refusal nor the shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_never_ends_the_session_holds_neither_the_refusal_nor_the_shutdown() {
    let Some(url) = test_url() else { return };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "unanswered").await;

    proxy.hold_next_end();
    let refused = timeout(
        SHUT_DOWN,
        connected.subscribe_address(AmqpAddress::queue(missing("unanswered"))),
    )
    .await
    .expect("the refusal does not wait for a silent peer")
    .map(drop)
    .expect_err("the broker has no such address");
    assert!(refused.is_address_not_found(), "{refused}");

    let shut_down = timeout(SHUT_DOWN, connected.shutdown())
        .await
        .expect("the shutdown does not wait for a silent peer");
    shut_down.expect("shutdown succeeds");
}

/// A request in flight must not outlive the broker: shutting down ends the wait at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_waiting_for_its_reply_ends_when_the_broker_shuts_down() {
    let Some(url) = test_url() else { return };
    let address = format!("it.shutdown.request.{}", std::process::id());
    let connected = AmqpBroker::new(url)
        .container_id(format!("shutdown-request-{}", std::process::id()))
        .connect()
        .await
        .expect("broker connects");
    let publisher = connected.publisher();
    let asking = publisher.clone();
    let request = tokio::spawn(async move {
        let started = Instant::now();
        let outcome = asking
            .request(
                OutgoingMessage::new(&address, b"ask".as_slice()),
                Duration::from_secs(30),
            )
            .await;
        (outcome.map(drop), started.elapsed())
    });
    sleep(Duration::from_millis(500)).await;
    connected.shutdown().await.expect("shutdown succeeds");

    let (outcome, waited) = request.await.expect("the request task joins");
    eprintln!("live: waited {waited:?}, ended with {outcome:?}");
    assert!(
        waited < Duration::from_secs(5),
        "waited {waited:?}, ended with {outcome:?}"
    );
    assert_eq!(
        outcome.expect_err("nobody answers").to_string(),
        "amqp receive error on '(dynamic)': the connection is shutting down"
    );
}
