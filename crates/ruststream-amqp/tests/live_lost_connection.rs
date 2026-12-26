//! What a publish, a transaction and a whole service do when the connection to the broker is lost,
//! gated behind `AMQP_TEST_URL`. The connection under test runs through [`Proxy`]; everything else
//! talks to the broker directly.

use std::pin::pin;
use std::time::Duration;

use futures::StreamExt;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutgoingMessage, Publisher, Settle, Subscriber,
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
const HUNG: Duration = Duration::from_secs(10);
/// How long a call whose outcome is held back is watched before the connection is lost.
const HELD: Duration = Duration::from_secs(1);

fn address(case: &str) -> String {
    format!("lost.{case}.{}", std::process::id())
}

async fn connect(url: &str, role: &str) -> ConnectedAmqpBroker {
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

async fn publish(publisher: &AmqpPublisher, to: &str, payload: &[u8]) -> Result<(), AmqpError> {
    publisher
        .publish(OutgoingMessage::new(to, payload), None)
        .await
        .map(drop)
        .map_err(|refused| refused.into_parts().0)
}

async fn answer<T>(call: impl Future<Output = T>) -> T {
    timeout(HUNG, call).await.expect("the call returns")
}

fn spawn_publish(publisher: AmqpPublisher, to: String) -> JoinHandle<Result<(), AmqpError>> {
    tokio::spawn(async move { publish(&publisher, &to, b"in flight").await })
}

/// The next payload on `subscriber`, acknowledged.
async fn take(subscriber: &mut AmqpSubscriber) -> Vec<u8> {
    let mut stream = pin!(subscriber.stream());
    let message = answer(stream.next())
        .await
        .expect("the stream is open")
        .expect("a delivery");
    let payload = message.payload().to_vec();
    message.ack().await.expect("ack succeeds");
    payload
}

async fn watch(connected: &ConnectedAmqpBroker, address: &str) -> AmqpSubscriber {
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

/// The peer may end the publishers' session and keep the connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_in_flight_returns_when_the_broker_ends_its_session() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let target = address("end");
    let watcher = connect(&url, "endw").await;
    let mut arrived = watch(&watcher, &target).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "end").await;
    let publisher = connected.publisher();
    publish(&publisher, &target, b"warm up")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"warm up");

    proxy.withhold_outcomes();
    let mut first = spawn_publish(publisher.clone(), target.clone());
    assert_eq!(take(&mut arrived).await, b"in flight");
    assert!(timeout(HELD, &mut first).await.is_err(), "no outcome yet");

    proxy.end_session_from_the_broker_side();
    assert_ended(
        answer(first).await.expect("the task"),
        &target,
        "RemoteEnded",
    );
    assert_eq!(proxy.server_ends(), 1, "the broker ended the session");
    let _ = answer(connected.shutdown()).await;
}

#[derive(Debug, Serialize, Deserialize, ruststream_amqp::prelude::Outgoing)]
struct Order(u32);

fn orders() -> String {
    address("service.orders")
}

fn receipts() -> String {
    address("service.receipts")
}

#[subscriber(Address::queue(orders()))]
async fn issue_receipt(order: &Order, Out(out): Out<impl Publisher>) -> HandlerOutcome {
    if out.message(order).to(receipts()).publish().await.is_err() {
        return HandlerOutcome::drop();
    }
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_whose_handler_was_publishing_at_the_cut_shuts_down() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let watcher = connect(&url, "servicew").await;
    let mut issued = watch(&watcher, &receipts()).await;
    let proxy = Proxy::start(&url).await;
    let app = answer(
        RustStream::new(AppInfo::new("receipts", "0.1.0"))
            .with_broker(AmqpBroker::new(proxy.url()), |b| {
                b.include(issue_receipt).out(DefaultSlot, Publish)
            })
            .start(),
    )
    .await
    .expect("the service starts");
    let sender = watcher.publisher();
    publish(&sender, &orders(), b"1")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut issued).await, b"1");

    // The delivery gets through, and nothing after it: the handler's outcome never arrives.
    proxy.freeze_after_next_transfer_to_client();
    publish(&sender, &orders(), b"2")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut issued).await, b"2");
    proxy.cut();

    let _ = answer(app.shutdown()).await;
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

/// The broker's late answer to an attach nobody waits for any more costs the publishers nothing:
/// their session stays.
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
