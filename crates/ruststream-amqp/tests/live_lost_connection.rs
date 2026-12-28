//! What a publish, a transaction and a whole service do when the connection to the broker is lost,
//! gated behind `AMQP_TEST_URL`. The connection under test runs through [`Proxy`]; everything else
//! talks to the broker directly.

use std::error::Error as _;
use std::pin::pin;
use std::time::Duration;

use futures::StreamExt;
use ruststream::runtime::{HealthState, RunningApp, RustStreamError, SubscriptionEnd};
use ruststream::{
    Broker, ConnectedBroker, HeaderMap, IncomingMessage, OutgoingMessage, Publisher, RequestReply,
    Settle, Subscriber,
};
use ruststream_amqp::prelude::{
    AmqpAddress as Address, AppInfo, DefaultSlot, HandlerOutcome, Out, Publish, RustStream,
    subscriber,
};
use ruststream_amqp::{AmqpBroker, AmqpError, AmqpPublisher, AmqpSubscriber, ConnectedAmqpBroker};
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::live;
use crate::proxy::Proxy;

/// The longest any call here may take to answer before a case calls it hung.
pub(crate) const HUNG: Duration = Duration::from_secs(10);
/// How long a call whose outcome is held back is watched before the connection is lost.
pub(crate) const HELD: Duration = Duration::from_secs(1);

pub(crate) fn address(case: &str) -> String {
    format!("lost.{case}.{}", std::process::id())
}

pub(crate) async fn connect(url: &str, role: &str) -> ConnectedAmqpBroker {
    timeout(
        HUNG,
        AmqpBroker::new(url)
            .container_id(format!("lost-{role}-{}", std::process::id()))
            .connect(),
    )
    .await
    .expect("connect answers")
    .expect("broker connects")
}

pub(crate) async fn publish(
    publisher: &AmqpPublisher,
    to: &str,
    payload: &[u8],
) -> Result<(), AmqpError> {
    publisher
        .publish(OutgoingMessage::new(to, payload), None)
        .await
        .map(drop)
        .map_err(|refused| refused.into_parts().0)
}

pub(crate) async fn answer<T>(call: impl Future<Output = T>) -> T {
    timeout(HUNG, call).await.expect("the call returns")
}

fn spawn_publish(publisher: AmqpPublisher, to: String) -> JoinHandle<Result<(), AmqpError>> {
    tokio::spawn(async move { publish(&publisher, &to, b"in flight").await })
}

/// The next payload on `subscriber`, acknowledged.
pub(crate) async fn take(subscriber: &mut AmqpSubscriber) -> Vec<u8> {
    let mut stream = pin!(subscriber.stream());
    let message = answer(stream.next())
        .await
        .expect("the stream is open")
        .expect("a delivery");
    let payload = message.payload().to_vec();
    message.ack().await.expect("ack succeeds");
    payload
}

pub(crate) async fn watch(connected: &ConnectedAmqpBroker, address: &str) -> AmqpSubscriber {
    connected
        .subscribe_address(Address::queue(address))
        .await
        .expect("the watching subscription opens")
}

/// The error of a publish the loss of the connection ended: a publish error naming the address,
/// whose source says why.
fn assert_ended(result: Result<(), AmqpError>, to: &str, why: &str) {
    let Err(AmqpError::Publish { address, source }) = result else {
        panic!("a publish error was expected, got {result:?}");
    };
    assert_eq!(address, to);
    let source = format!("{source:?}");
    assert!(source.contains(why), "{source}");
}

/// Every publish a lost connection finds returns: the one in flight, those waiting for its link or
/// for a link of their own, and the later ones. Shutdown returns after them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_in_flight_on_a_cut_connection_returns() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let (target, other) = (address("cut"), address("cut.other"));
    let watcher = connect(&url, "cutw").await;
    let mut arrived = watch(&watcher, &target).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "cut").await;
    let publisher = connected.publisher();
    publish(&publisher, &target, b"warm up")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"warm up");

    proxy.freeze_to_client();
    let mut first = spawn_publish(publisher.clone(), target.clone());
    assert_eq!(take(&mut arrived).await, b"in flight");
    let queued = spawn_publish(publisher.clone(), target.clone());
    let attaching = spawn_publish(publisher.clone(), address("cut.attaching"));
    assert!(timeout(HELD, &mut first).await.is_err(), "no outcome yet");

    proxy.cut();
    assert_ended(
        answer(first).await.expect("the task"),
        &target,
        "ConnectionStopped",
    );
    answer(queued)
        .await
        .expect("the task")
        .expect_err("the publish waiting for the link fails too");
    answer(attaching)
        .await
        .expect("the task")
        .expect_err("the publish waiting for its link to attach fails too");
    answer(publish(&publisher, &target, b"later"))
        .await
        .expect_err("a later publish to the address fails");
    answer(publish(&publisher, &other, b"later"))
        .await
        .expect_err("a publish to another address fails");
    // The connection is gone, so what closing it answers is not the point; returning is.
    let _ = answer(connected.shutdown()).await;
}

/// Has the broker end the publishers' session while a publish to `to` waits for its outcome, which
/// that publish then reports. Once it has, the client knows the session is over.
async fn end_the_session_under_a_publish(
    proxy: &Proxy,
    publisher: &AmqpPublisher,
    to: &str,
    arrived: &mut AmqpSubscriber,
) {
    proxy.withhold_outcomes();
    let mut waiting = spawn_publish(publisher.clone(), to.to_owned());
    assert_eq!(take(arrived).await, b"in flight");
    assert!(timeout(HELD, &mut waiting).await.is_err(), "no outcome yet");

    proxy.end_session_from_the_broker_side();
    assert_ended(answer(waiting).await.expect("the task"), to, "RemoteEnded");
    assert_eq!(proxy.server_ends(), 1, "the broker ended the session");
    proxy.thaw();
}

/// The peer may end the publishers' session and keep the connection. The publish waiting at that
/// moment returns the error, and every later one goes over a new session, to the addresses that
/// had a link on the old one as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_publishes_after_the_broker_ended_the_session_succeed() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let (target, other) = (address("end"), address("end.other"));
    let watcher = connect(&url, "endw").await;
    let mut arrived = watch(&watcher, &target).await;
    let mut arrived_other = watch(&watcher, &other).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "end").await;
    let publisher = connected.publisher();
    publish(&publisher, &other, b"warm up")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived_other).await, b"warm up");
    publish(&publisher, &target, b"warm up")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"warm up");

    end_the_session_under_a_publish(&proxy, &publisher, &target, &mut arrived).await;

    answer(publish(&publisher, &other, b"after"))
        .await
        .expect("a publish to another address succeeds");
    assert_eq!(take(&mut arrived_other).await, b"after");
    answer(publish(&publisher, &target, b"after"))
        .await
        .expect("a publish to the same address succeeds");
    assert_eq!(take(&mut arrived).await, b"after");
    answer(connected.shutdown())
        .await
        .expect("the shutdown succeeds");
}

/// The links of the ended session are not closed by the shutdown: there is nothing to close them on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_after_the_broker_ended_the_session_succeeds() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let (target, other) = (address("endshut"), address("endshut.other"));
    let watcher = connect(&url, "endshutw").await;
    let mut arrived = watch(&watcher, &target).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "endshut").await;
    let publisher = connected.publisher();
    publish(&publisher, &other, b"warm up")
        .await
        .expect("publish succeeds");
    publish(&publisher, &target, b"warm up")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"warm up");

    end_the_session_under_a_publish(&proxy, &publisher, &target, &mut arrived).await;

    answer(connected.shutdown())
        .await
        .expect("the shutdown succeeds");
}

/// The session may end while the task that owns it is attaching a link on it, to a server that
/// has not answered. Both publishes return then, and the next ones go over a new session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_ended_under_an_unanswered_attach_returns_both_publishes() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let (target, other) = (address("endattach"), address("endattach.other"));
    let watcher = connect(&url, "endattachw").await;
    let mut arrived = watch(&watcher, &target).await;
    let mut arrived_other = watch(&watcher, &other).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "endattach").await;
    let publisher = connected.publisher();
    publish(&publisher, &target, b"warm up")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"warm up");

    proxy.withhold_outcomes();
    let mut waiting = spawn_publish(publisher.clone(), target.clone());
    assert_eq!(take(&mut arrived).await, b"in flight");
    proxy.withhold_attaches();
    let mut attaching = spawn_publish(publisher.clone(), other.clone());
    assert!(
        timeout(HELD, &mut attaching).await.is_err(),
        "the attach has no answer"
    );
    assert!(timeout(HELD, &mut waiting).await.is_err(), "no outcome yet");

    proxy.end_session_from_the_broker_side();
    assert_ended(
        answer(waiting).await.expect("the task"),
        &target,
        "RemoteEnded",
    );
    let attaching = answer(attaching).await.expect("the task");
    assert!(
        matches!(&attaching, Err(AmqpError::Attach { address, .. }) if *address == other),
        "{attaching:?}"
    );
    proxy.thaw();

    answer(publish(&publisher, &other, b"after"))
        .await
        .expect("a publish to the address whose attach failed succeeds");
    assert_eq!(take(&mut arrived_other).await, b"after");
    answer(publish(&publisher, &target, b"after"))
        .await
        .expect("a publish to the address of the refused one succeeds");
    assert_eq!(take(&mut arrived).await, b"after");
    answer(connected.shutdown())
        .await
        .expect("the shutdown succeeds");
}

/// An attach the session ends under returns once every link of that session is forgotten, those of
/// publishes that never waited for anything included.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_after_a_failed_attach_finds_no_old_link() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let (target, other) = (address("endlink"), address("endlink.other"));
    let watcher = connect(&url, "endlinkw").await;
    let mut arrived = watch(&watcher, &target).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "endlink").await;
    let publisher = connected.publisher();
    publish(&publisher, &target, b"warm up")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"warm up");

    proxy.withhold_attaches();
    let mut attaching = spawn_publish(publisher.clone(), other.clone());
    assert!(
        timeout(HELD, &mut attaching).await.is_err(),
        "the attach has no answer"
    );
    proxy.end_session_from_the_broker_side();
    let attaching = answer(attaching).await.expect("the task");
    assert!(
        matches!(&attaching, Err(AmqpError::Attach { .. })),
        "{attaching:?}"
    );
    proxy.thaw();

    answer(publish(&publisher, &target, b"after"))
        .await
        .expect("a publish over the link attached before succeeds");
    assert_eq!(take(&mut arrived).await, b"after");
    answer(connected.shutdown())
        .await
        .expect("the shutdown succeeds");
}

/// The broker may end the session while no publish waits. A publish that finds it out returns the
/// error only once every link of that session is forgotten.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_publish_after_an_idle_end_leaves_no_old_link_behind() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let (target, other) = (address("endidle"), address("endidle.other"));
    let watcher = connect(&url, "endidlew").await;
    let mut arrived = watch(&watcher, &other).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "endidle").await;
    let publisher = connected.publisher();
    for to in [&other, &target] {
        publish(&publisher, to, b"warm up")
            .await
            .expect("publish succeeds");
    }
    assert_eq!(take(&mut arrived).await, b"warm up");

    proxy.end_session_from_the_broker_side();
    timeout(HUNG, proxy.broker_ended_a_session())
        .await
        .expect("the broker ends the session");

    // It may go out before or after the client has heard: it fails only in the first case.
    if let Err(refused) = answer(publish(&publisher, &target, b"first")).await {
        assert_ended(Err(refused), &target, "RemoteEnded");
    }
    answer(publish(&publisher, &other, b"after"))
        .await
        .expect("a publish to another address succeeds");
    assert_eq!(take(&mut arrived).await, b"after");
    answer(connected.shutdown())
        .await
        .expect("the shutdown succeeds");
}

/// A full cache of links is dropped with its session: nothing is closed one by one on a distant
/// broker, and the shutdown right after stays within its limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_cache_of_an_ended_session_costs_the_shutdown_nothing() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "endfull").await;
    let publisher = connected.publisher();
    let to = |index: usize| address(&format!("endfull.{index}"));
    for index in 0..128 {
        publish(&publisher, &to(index), b"kept")
            .await
            .expect("publish succeeds");
    }

    proxy.delay(Duration::from_millis(100));
    proxy.end_session_from_the_broker_side();
    timeout(HUNG, proxy.broker_ended_a_session())
        .await
        .expect("the broker ends the session");
    if let Err(refused) = answer(publish(&publisher, &to(0), b"first")).await {
        assert_ended(Err(refused), &to(0), "RemoteEnded");
    }
    answer(publish(&publisher, &to(1), b"after"))
        .await
        .expect("a publish over the new session succeeds");
    answer(connected.shutdown())
        .await
        .expect("the shutdown succeeds");
}

/// The end of the publishers' session leaves requests working.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_after_the_broker_ended_the_session_is_answered() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let (target, requests) = (address("endreq"), address("endreq.requests"));
    let watcher = connect(&url, "endreqw").await;
    let mut arrived = watch(&watcher, &target).await;
    let responding = responder(&url, &requests).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "endreq").await;
    let publisher = connected.publisher();
    publish(&publisher, &target, b"warm up")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"warm up");

    end_the_session_under_a_publish(&proxy, &publisher, &target, &mut arrived).await;

    let reply =
        answer(publisher.request(OutgoingMessage::new(&requests, b"ping".as_slice()), HUNG))
            .await
            .expect("the request is answered");
    assert_eq!(reply.payload(), b"pong");
    responding.abort();
    answer(connected.shutdown())
        .await
        .expect("the shutdown succeeds");
}

/// Has the client close the connection by itself, once the broker has ended a session and before
/// another is begun.
pub(crate) async fn give_up_the_connection(proxy: &Proxy) {
    proxy.repeat_the_session_end();
    answer(proxy.client_gone()).await;
}

/// Holds the source of `failed` to naming the loss of the connection.
pub(crate) fn assert_names_the_connection(failed: &AmqpError) {
    let mut sources = std::iter::successors(failed.source(), |&source| source.source());
    assert!(
        sources.any(|source| format!("{source:?}").contains("ConnectionStopped")),
        "{failed:?}"
    );
}

/// The session ends first and the connection after it: every later publish and request names the
/// connection, not the session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_after_a_session_and_then_the_connection_names_the_connection() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let (target, other) = (address("gone"), address("gone.other"));
    let watcher = connect(&url, "gonew").await;
    let mut arrived = watch(&watcher, &target).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "gone").await;
    let publisher = connected.publisher();
    publish(&publisher, &target, b"warm up")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"warm up");

    end_the_session_under_a_publish(&proxy, &publisher, &target, &mut arrived).await;
    give_up_the_connection(&proxy).await;

    for _ in 0..2 {
        for to in [&target, &other] {
            let failed = answer(publish(&publisher, to, b"later"))
                .await
                .expect_err("a later publish fails");
            assert_names_the_connection(&failed);
        }
        let failed =
            answer(publisher.request(OutgoingMessage::new(&target, b"ping".as_slice()), HELD))
                .await
                .expect_err("a later request fails");
        assert_names_the_connection(&failed);
    }
    // The connection is gone, so what closing it answers is not the point; returning is.
    let _ = answer(connected.shutdown()).await;
}

#[derive(Debug, Serialize, Deserialize, ruststream_amqp::prelude::Outgoing)]
struct Order(u32);

/// A service that issues a receipt for every order, on addresses of its own: an order a cut
/// connection left unsettled comes back to whoever reads its queue next.
macro_rules! receipts_service {
    ($name:ident) => {
        mod $name {
            use super::*;

            pub(super) fn orders() -> String {
                address(concat!(stringify!($name), ".orders"))
            }

            pub(super) fn receipts() -> String {
                address(concat!(stringify!($name), ".receipts"))
            }

            #[subscriber(Address::queue(orders()))]
            pub(super) async fn issue_receipt(
                order: &Order,
                Out(out): Out<impl Publisher>,
            ) -> HandlerOutcome {
                if out.message(order).to(receipts()).publish().await.is_err() {
                    return HandlerOutcome::drop();
                }
                HandlerOutcome::ack()
            }
        }
    };
}

receipts_service!(shut_down);
receipts_service!(fail_fast);
receipts_service!(stays_up);
receipts_service!(fail_fast_closed);
receipts_service!(stays_up_closed);

/// How the connection under a service is lost.
#[derive(Clone, Copy)]
enum Loss {
    /// The sockets close.
    Cut,
    /// The broker ends the publishers' session, and the client then gives up the connection.
    Closed,
}

impl Loss {
    /// Makes ready, before the order whose receipt stays without an outcome is published.
    fn prepare(self, proxy: &Proxy) {
        match self {
            // The delivery gets through, and nothing after it.
            Self::Cut => proxy.freeze_after_next_transfer_to_client(),
            // The delivery gets through, and no outcome after it.
            Self::Closed => proxy.withhold_outcomes_after_next_transfer_to_client(),
        }
    }

    /// Loses the connection while the handler waits for that outcome.
    async fn happen(self, proxy: &Proxy) {
        match self {
            Self::Cut => proxy.cut(),
            Self::Closed => {
                proxy.end_session_from_the_broker_side();
                answer(proxy.broker_ended_a_session()).await;
                give_up_the_connection(proxy).await;
            }
        }
    }
}

/// Starts `app` on a connection through a proxy and loses it while the handler waits for the
/// outcome of its publish.
macro_rules! lose_while_the_handler_publishes {
    ($url:expr, $service:ident, $end:expr, $loss:expr) => {{
        let watcher = connect($url, stringify!($service)).await;
        let mut issued = watch(&watcher, &$service::receipts()).await;
        let proxy = Proxy::start($url).await;
        let app = answer(
            RustStream::new(AppInfo::new("receipts", "0.1.0"))
                .on_subscription_end($end)
                .with_broker(AmqpBroker::new(proxy.url()), |b| {
                    b.include($service::issue_receipt).out(DefaultSlot, Publish)
                })
                .start(),
        )
        .await
        .expect("the service starts");
        let sender = watcher.publisher();
        publish(&sender, &$service::orders(), b"1")
            .await
            .expect("publish succeeds");
        assert_eq!(take(&mut issued).await, b"1");

        // The handler's outcome never arrives.
        $loss.prepare(&proxy);
        publish(&sender, &$service::orders(), b"2")
            .await
            .expect("publish succeeds");
        assert_eq!(take(&mut issued).await, b"2");
        $loss.happen(&proxy).await;
        app
    }};
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_whose_handler_was_publishing_at_the_cut_shuts_down() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let app = lose_while_the_handler_publishes!(&url, shut_down, SubscriptionEnd::Log, Loss::Cut);

    let _ = answer(app.shutdown()).await;
}

/// Holds `app`, built to fail fast, to stopping by itself with the dispatch error.
// The running service is not `Sync`, and each of these is awaited by the test that started it.
#[allow(clippy::future_not_send)]
async fn assert_fails_fast(app: RunningApp) {
    let health = app.health();

    answer(app.stopping()).await;
    let ended = answer(app.shutdown()).await;

    assert!(
        matches!(ended, Err(RustStreamError::Dispatch(_))),
        "{ended:?}"
    );
    assert!(
        matches!(health.state(), HealthState::Failed { .. }),
        "{:?}",
        health.state()
    );
}

/// The default: the subscription is over and leaves the probe's count, and the service stays up.
// The running service is not `Sync`, and each of these is awaited by the test that started it.
#[allow(clippy::future_not_send)]
async fn assert_stays_up(app: RunningApp) {
    let health = app.health();
    answer(async {
        while health.subscriptions().active != 0 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await;

    assert!(
        timeout(HELD, app.stopping()).await.is_err(),
        "the service stays up"
    );
    assert!(
        matches!(health.state(), HealthState::Running),
        "{:?}",
        health.state()
    );
    let _ = answer(app.shutdown()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_that_fails_fast_stops_by_itself_when_the_connection_is_lost() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let app =
        lose_while_the_handler_publishes!(&url, fail_fast, SubscriptionEnd::FailFast, Loss::Cut);
    assert_fails_fast(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_stays_up_without_its_subscription_when_the_connection_is_lost() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let app = lose_while_the_handler_publishes!(&url, stays_up, SubscriptionEnd::Log, Loss::Cut);
    assert_stays_up(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_that_fails_fast_stops_by_itself_when_the_client_gives_up_the_connection() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let app = lose_while_the_handler_publishes!(
        &url,
        fail_fast_closed,
        SubscriptionEnd::FailFast,
        Loss::Closed
    );
    assert_fails_fast(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_stays_up_without_its_subscription_when_the_client_gives_up_the_connection() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let app = lose_while_the_handler_publishes!(
        &url,
        stays_up_closed,
        SubscriptionEnd::Log,
        Loss::Closed
    );
    assert_stays_up(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_works_again_after_the_peer_detached_the_sender_link() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let target = address("detach");
    let watcher = connect(&url, "detachw").await;
    let mut arrived = watch(&watcher, &target).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "detach").await;
    let publisher = connected.publisher();
    publish(&publisher, &target, b"before")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"before");

    proxy.detach_sender_from_the_broker_side();
    // A publish sent before the client has read the detach would reach the broker on a link it
    // has closed.
    answer(proxy.client_answered_the_detach()).await;
    assert_eq!(proxy.server_detaches(), 1, "the broker detached the link");

    answer(publish(&publisher, &target, b"finds the link gone"))
        .await
        .expect_err("the publish that finds the detached link fails");
    answer(publish(&publisher, &target, b"after"))
        .await
        .expect("the next publish attaches anew");
    assert_eq!(take(&mut arrived).await, b"after");
    answer(connected.shutdown())
        .await
        .expect("shutdown succeeds");
}

/// The limit the requests below are given.
const LIMIT: Duration = Duration::from_secs(2);

/// Answers every request on `address`.
pub(crate) async fn responder(url: &str, address: &str) -> JoinHandle<()> {
    let connected = connect(url, "responder").await;
    let mut requests = watch(&connected, address).await;
    tokio::spawn(async move {
        let answers = connected.publisher();
        let mut stream = pin!(requests.stream());
        while let Some(Ok(request)) = stream.next().await {
            let mut headers = HeaderMap::new();
            if let Some(id) = request.headers().correlation_id() {
                headers.insert("correlation-id", id.to_owned());
            }
            let reply_to = request
                .headers()
                .reply_to()
                .expect("a reply address")
                .to_owned();
            request.ack().await.expect("ack succeeds");
            answers
                .publish(
                    OutgoingMessage::new(&reply_to, b"pong".as_slice()).with_headers(headers),
                    None,
                )
                .await
                .expect("the reply is published");
        }
    })
}

/// Sends one request through a proxy that `silence` has been told how to silence, and returns
/// what it answered.
async fn request_through(
    case: &str,
    url: &str,
    silence: impl FnOnce(&Proxy),
) -> Result<Vec<u8>, AmqpError> {
    let target = address(case);
    let answering = responder(url, &target).await;
    let proxy = Proxy::start(url).await;
    let connected = connect(&proxy.url(), case).await;
    silence(&proxy);
    let answered = answer(
        connected
            .publisher()
            .request(OutgoingMessage::new(&target, b"ping".as_slice()), LIMIT),
    )
    .await;
    answering.abort();
    answered.map(|reply| reply.payload().to_vec())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_keeps_its_limit_when_the_peer_is_silent_before_it() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let answered = request_through("request.silent", &url, Proxy::freeze_to_client).await;
    assert!(
        matches!(answered, Err(AmqpError::RequestTimeout)),
        "{answered:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_answers_when_the_peer_goes_silent_after_the_reply() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let answered = request_through(
        "request.replied",
        &url,
        Proxy::freeze_after_next_transfer_to_client,
    )
    .await;
    assert_eq!(answered.expect("the reply arrived"), b"pong");
}

/// A request that gives up on a slow attach leaves the reply link to the next one, and the
/// publishers' session lives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_works_after_a_request_gave_up_on_a_slow_attach() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let target = address("attach.request");
    let watcher = connect(&url, "slowreqw").await;
    let mut arrived = watch(&watcher, &target).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "slowreq").await;
    let publisher = connected.publisher();
    // The sender link is attached ahead, so the reply link's attach is what the request waits for.
    answer(publish(&publisher, &target, b"warm up"))
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"warm up");

    proxy.freeze_to_client();
    let answered =
        answer(publisher.request(OutgoingMessage::new(&target, b"ping".as_slice()), HELD)).await;
    assert!(
        matches!(answered, Err(AmqpError::RequestTimeout)),
        "{:?}",
        answered.map(|reply| reply.payload().to_vec())
    );
    proxy.thaw();
    // Nobody consumes the request, so the link's attach is all this one waits for.
    let answering = responder(&url, &address("attach.request.answered")).await;
    let reply = answer(publisher.request(
        OutgoingMessage::new(&address("attach.request.answered"), b"ping".as_slice()),
        HUNG,
    ))
    .await
    .expect("the kept link takes the answer");
    assert_eq!(reply.payload(), b"pong");
    assert_eq!(proxy.receivers_attached(), 1, "the link is kept");
    answering.abort();

    answer(publish(&publisher, &target, b"after"))
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"after");
    answer(connected.shutdown()).await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_works_after_a_publish_was_dropped_at_a_slow_attach() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let target = address("attach.publish");
    let watcher = connect(&url, "slowpubw").await;
    let mut arrived = watch(&watcher, &target).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "slowpub").await;
    let publisher = connected.publisher();

    proxy.freeze_to_client();
    let dropped = timeout(HELD, publish(&publisher, &target, b"dropped")).await;
    assert!(dropped.is_err(), "the attach is held back: {dropped:?}");
    proxy.thaw();
    // The broker detaches only in answer to the client's detach, which the client sends once it
    // has taken the late attach.
    answer(proxy.broker_detached()).await;
    assert_eq!(
        proxy.server_detaches(),
        1,
        "the link nobody took is detached"
    );

    answer(publish(&publisher, &target, b"after"))
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"after");
    answer(connected.shutdown()).await.expect("shutdown");
}

/// A client that gives the connection up on its own leaves no socket open behind it, though the
/// service and its publishers are still there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_the_client_gives_up_is_closed() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "garbled").await;
    let publisher = connected.publisher();
    publish(&publisher, &address("garbled"), b"warm up")
        .await
        .expect("publish succeeds");

    proxy.garble();
    timeout(Duration::from_secs(2), proxy.client_gone())
        .await
        .expect("the client's socket closes");
    drop(connected);
}

/// A publish still waiting for its link to attach returns with the shutdown too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_ends_an_attach_a_silent_peer_never_answers() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "silentattach").await;

    proxy.freeze_to_client();
    let mut attaching = spawn_publish(connected.publisher(), address("silent.attach"));
    assert!(
        timeout(HELD, &mut attaching).await.is_err(),
        "no answer yet"
    );

    timeout(HUNG, connected.shutdown())
        .await
        .expect("shutdown returns")
        .expect_err("the peer never answered");
    answer(attaching)
        .await
        .expect("the task")
        .expect_err("the publish fails with the dropped connection");
}

/// A shutdown that a silent peer holds up ends by dropping the connection, which also returns the
/// publish still waiting for its outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_returns_when_the_peer_is_silent() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let target = address("silent.shutdown");
    let watcher = connect(&url, "silentw").await;
    let mut arrived = watch(&watcher, &target).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "silent").await;
    let publisher = connected.publisher();
    publish(&publisher, &target, b"warm up")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"warm up");

    proxy.freeze_to_client();
    let first = spawn_publish(publisher, target.clone());
    assert_eq!(take(&mut arrived).await, b"in flight");

    let closed = timeout(HUNG, connected.shutdown())
        .await
        .expect("shutdown returns");
    let Err(AmqpError::Connect(why)) = closed else {
        panic!("a connection error was expected, got {closed:?}");
    };
    let why = why.to_string();
    assert!(why.contains("the publisher links did not close"), "{why}");
    answer(first)
        .await
        .expect("the task")
        .expect_err("the publish fails with the dropped connection");
}

/// A distant broker that answers everything is not a silent one, however many links the shutdown
/// has to close.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_closes_many_links_to_a_distant_broker() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "distant").await;
    let publisher = connected.publisher();
    for index in 0..64 {
        publish(&publisher, &address(&format!("distant.{index}")), b"kept")
            .await
            .expect("publish succeeds");
    }

    // One round trip after another, the 64 closes would take more than six seconds.
    proxy.delay(Duration::from_millis(50));
    answer(connected.shutdown())
        .await
        .expect("the broker answered every close");
}

/// A subscription dropped while the peer is silent gives its session up, rather than wait for the
/// peer's answer to its detach for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_subscription_gives_up_on_a_silent_peer() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "dropped").await;
    let subscriber = watch(&connected, &address("silent.subscription")).await;

    proxy.freeze_to_client();
    drop(subscriber);
    timeout(HUNG, proxy.client_ended_a_session())
        .await
        .expect("the session is given up");
}

#[cfg(feature = "transaction")]
mod transactions {
    use ruststream::{OwnedTransactions, Transaction, TransactionalPublisher};
    use ruststream_amqp::AmqpTxnPublisher;

    use super::*;

    /// A connection through a proxy, and the transactional publisher on it with one publish made,
    /// so that the link to `to` is attached.
    async fn transactional(
        url: &str,
        case: &str,
        to: &str,
    ) -> (Proxy, ConnectedAmqpBroker, AmqpTxnPublisher) {
        let proxy = Proxy::start(url).await;
        let connected = connect(&proxy.url(), case).await;
        let publisher = connected.transactional_publisher();
        publisher
            .publish(OutgoingMessage::new(to, b"warm up".as_slice()), None)
            .await
            .map_err(|refused| refused.into_parts().0)
            .expect("publish succeeds");
        (proxy, connected, publisher)
    }

    /// A commit that finds the session over returns once every link of it is forgotten.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_publish_after_a_failed_commit_finds_no_old_link() {
        let Some(url) = live::url("AMQP_TEST_URL") else {
            return;
        };
        let to = address("txn.endlink");
        let watcher = connect(&url, "txnendlinkw").await;
        let mut arrived = watch(&watcher, &to).await;
        let (proxy, connected, publisher) = transactional(&url, "txnendlink", &to).await;
        assert_eq!(take(&mut arrived).await, b"warm up");
        let plain = connected.publisher();
        publish(&plain, &to, b"warm up")
            .await
            .expect("publish succeeds");
        assert_eq!(take(&mut arrived).await, b"warm up");
        let owned = publisher.transaction().await.expect("declares");

        // The controller's attach is the latest the proxy saw, on the publishers' session.
        proxy.end_session_from_the_broker_side();
        timeout(HUNG, proxy.broker_ended_a_session())
            .await
            .expect("the broker ends the session");
        answer(Box::pin(owned.commit()))
            .await
            .expect_err("the transaction cannot commit");

        answer(publish(&plain, &to, b"after"))
            .await
            .expect("a publish over the link attached before succeeds");
        assert_eq!(take(&mut arrived).await, b"after");
        answer(connected.shutdown())
            .await
            .expect("the shutdown succeeds");
    }

    /// Loses the connection while `call` waits for the broker's outcome, and returns what `call`
    /// then answers.
    async fn cut_while_waiting<T: Send + 'static>(
        proxy: &Proxy,
        call: impl Future<Output = T> + Send + 'static,
    ) -> T {
        proxy.withhold_outcomes();
        let mut call = tokio::spawn(call);
        assert!(timeout(HELD, &mut call).await.is_err(), "no outcome yet");
        proxy.cut();
        answer(call).await.expect("the task")
    }

    fn assert_transaction_ended(result: Result<(), AmqpError>) {
        let Err(AmqpError::Transaction(reason)) = result else {
            panic!("a transaction error was expected, got {result:?}");
        };
        assert!(reason.contains("ConnectionStopped"), "{reason}");
    }

    /// A transaction open when the broker ends the session is lost with it; the next one works.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_transaction_after_the_broker_ended_the_session_succeeds() {
        let Some(url) = live::url("AMQP_TEST_URL") else {
            return;
        };
        let to = address("txn.end");
        let watcher = connect(&url, "txnendw").await;
        let mut arrived = watch(&watcher, &to).await;
        let (proxy, connected, publisher) = transactional(&url, "txnend", &to).await;
        assert_eq!(take(&mut arrived).await, b"warm up");
        publisher.begin_transaction().await.expect("begins");
        let mut owned = publisher.transaction().await.expect("declares");
        let plain = connected.publisher();
        publish(&plain, &to, b"warm up")
            .await
            .expect("publish succeeds");
        assert_eq!(take(&mut arrived).await, b"warm up");

        end_the_session_under_a_publish(&proxy, &plain, &to, &mut arrived).await;

        answer(Box::pin(
            publisher.publish(OutgoingMessage::new(&to, b"lost".as_slice()), None),
        ))
        .await
        .expect_err("a publish in the open transaction fails");
        answer(Box::pin(publisher.commit()))
            .await
            .expect_err("the open transaction cannot commit");
        answer(Box::pin(
            owned.publish(OutgoingMessage::new(&to, b"lost".as_slice()), None),
        ))
        .await
        .expect_err("a publish in the owned transaction fails");
        answer(Box::pin(owned.commit()))
            .await
            .expect_err("the owned transaction cannot commit");

        answer(Box::pin(publisher.begin_transaction()))
            .await
            .expect("the next transaction begins");
        answer(Box::pin(
            publisher.publish(OutgoingMessage::new(&to, b"next".as_slice()), None),
        ))
        .await
        .map_err(|refused| refused.into_parts().0)
        .expect("the publish in it succeeds");
        answer(Box::pin(publisher.commit()))
            .await
            .expect("it commits");
        assert_eq!(take(&mut arrived).await, b"next");
        answer(connected.shutdown())
            .await
            .expect("the shutdown succeeds");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_post_in_flight_on_a_cut_connection_returns() {
        let Some(url) = live::url("AMQP_TEST_URL") else {
            return;
        };
        let to = address("txn.post");
        let (proxy, _connected, publisher) = transactional(&url, "txnpost", &to).await;
        publisher.begin_transaction().await.expect("begins");
        let target = to.clone();
        let result = cut_while_waiting(&proxy, async move {
            publisher
                .publish(OutgoingMessage::new(&target, b"post".as_slice()), None)
                .await
                .map(drop)
                .map_err(|refused| refused.into_parts().0)
        })
        .await;
        assert_ended(result, &to, "ConnectionStopped");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_on_a_cut_connection_returns() {
        let Some(url) = live::url("AMQP_TEST_URL") else {
            return;
        };
        let to = address("txn.commit");
        let (proxy, _connected, publisher) = transactional(&url, "txncommit", &to).await;
        publisher.begin_transaction().await.expect("begins");
        let result = cut_while_waiting(&proxy, async move { publisher.commit().await }).await;
        assert_transaction_ended(result);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_abort_on_a_cut_connection_returns() {
        let Some(url) = live::url("AMQP_TEST_URL") else {
            return;
        };
        let to = address("txn.abort");
        let (proxy, _connected, publisher) = transactional(&url, "txnabort", &to).await;
        publisher.begin_transaction().await.expect("begins");
        let result = cut_while_waiting(&proxy, async move { publisher.abort().await }).await;
        assert_transaction_ended(result);
    }

    /// The session ends first and the connection after it: a transaction begun later, of either
    /// kind, names the connection.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_begin_after_a_session_and_then_the_connection_names_the_connection() {
        let Some(url) = live::url("AMQP_TEST_URL") else {
            return;
        };
        let to = address("txn.gone");
        let watcher = connect(&url, "txngonew").await;
        let mut arrived = watch(&watcher, &to).await;
        let (proxy, connected, publisher) = transactional(&url, "txngone", &to).await;
        assert_eq!(take(&mut arrived).await, b"warm up");
        let plain = connected.publisher();
        publish(&plain, &to, b"warm up")
            .await
            .expect("publish succeeds");
        assert_eq!(take(&mut arrived).await, b"warm up");

        end_the_session_under_a_publish(&proxy, &plain, &to, &mut arrived).await;
        give_up_the_connection(&proxy).await;

        for _ in 0..2 {
            assert_transaction_ended(answer(Box::pin(publisher.begin_transaction())).await);
            assert_transaction_ended(answer(Box::pin(publisher.transaction())).await.map(drop));
        }
        let _ = answer(connected.shutdown()).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_begin_on_a_cut_connection_returns() {
        let Some(url) = live::url("AMQP_TEST_URL") else {
            return;
        };
        let to = address("txn.begin");
        let (proxy, _connected, publisher) = transactional(&url, "txnbegin", &to).await;
        cut_while_waiting(&proxy, async move { publisher.begin_transaction().await })
            .await
            .expect_err("no transaction begins on a lost connection");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_owned_transaction_on_a_cut_connection_returns() {
        let Some(url) = live::url("AMQP_TEST_URL") else {
            return;
        };
        let to = address("txn.owned");
        let (proxy, _connected, publisher) = transactional(&url, "txnowned", &to).await;
        let mut posting = publisher.transaction().await.expect("begins");
        let committing = publisher.transaction().await.expect("begins");
        let aborting = publisher.transaction().await.expect("begins");

        proxy.withhold_outcomes();
        let target = to.clone();
        let mut post = tokio::spawn(async move {
            posting
                .publish(OutgoingMessage::new(&target, b"post".as_slice()), None)
                .await
                .map(drop)
                .map_err(|refused| refused.into_parts().0)
        });
        let mut commit = tokio::spawn(async move { committing.commit().await });
        let mut abort = tokio::spawn(async move { aborting.abort().await });
        assert!(timeout(HELD, &mut post).await.is_err(), "no outcome yet");
        assert!(timeout(HELD, &mut commit).await.is_err(), "no outcome yet");
        assert!(timeout(HELD, &mut abort).await.is_err(), "no outcome yet");
        proxy.cut();

        assert_ended(
            answer(post).await.expect("the task"),
            &to,
            "ConnectionStopped",
        );
        assert_transaction_ended(answer(commit).await.expect("the task"));
        assert_transaction_ended(answer(abort).await.expect("the task"));
    }
}
