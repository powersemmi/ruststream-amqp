//! A large publish dropped before it completes, gated behind the stand's URLs: the server keeps
//! the link, the connection and every later publish.

use std::future::{Future, ready};
use std::time::Duration;

use futures::StreamExt;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutgoingMessage, Publisher, Settle, Subscriber,
    TransactionalPublisher,
};
use ruststream_amqp::{AmqpAddress, AmqpBroker, AmqpSubscriber, ConnectedAmqpBroker};
use tokio::task::{coop, yield_now};
use tokio::time::timeout;

use crate::live;

/// Larger than one frame by far, so it leaves in many transfers.
const LARGE: usize = 8 * 1024 * 1024;

/// Room for anything the server does promptly.
const PROMPT: Duration = Duration::from_secs(10);

/// Units of the task's cooperative budget (128 a poll in tokio) spent before the publish, as a
/// task that has been receiving from its channels has spent them.
const SPENT: usize = 100;

async fn connect(url: &str, role: &str) -> ConnectedAmqpBroker {
    AmqpBroker::new(url)
        .container_id(format!("dropped-{role}-{}", std::process::id()))
        .connect()
        .await
        .expect("broker connects")
}

async fn watch(connected: &ConnectedAmqpBroker, address: &str) -> AmqpSubscriber {
    connected
        .subscribe_address(AmqpAddress::queue(address))
        .await
        .expect("subscription opens")
}

/// What the server's answer to `publish` comes to.
async fn answered<T>(publish: impl Future<Output = T>) -> T {
    timeout(PROMPT, publish)
        .await
        .expect("the publish is answered")
}

/// Drops `publish` at the first point it gives way, with another branch of a `select!` ready.
async fn give_up(publish: impl Future) {
    yield_now().await;
    for _ in 0..SPENT {
        coop::consume_budget().await;
    }
    let dropped = tokio::select! {
        biased;
        _ = publish => false,
        () = ready(()) => true,
    };
    assert!(dropped, "the publish was to be given up");
}

/// The size and first byte of each of the next `count` messages.
async fn read(subscriber: &mut AmqpSubscriber, count: usize) -> Vec<(usize, u8)> {
    let stream = subscriber.stream();
    let mut stream = std::pin::pin!(stream);
    let mut arrived = Vec::new();
    for _ in 0..count {
        let message = timeout(PROMPT, stream.next())
            .await
            .expect("a message arrives")
            .expect("the stream goes on")
            .expect("it is read");
        arrived.push((message.payload().len(), message.payload()[0]));
        message.ack().await.expect("ack succeeds");
    }
    arrived
}

async fn a_dropped_publish_leaves_the_next_ones_whole(url: &str, addresses: [&str; 2]) {
    let [same, other] = addresses;
    let reader = connect(url, "reader").await;
    let mut on_same = watch(&reader, same).await;
    let mut on_other = watch(&reader, other).await;
    let connected = connect(url, "publisher").await;
    let publisher = connected.publisher();
    // Both links are attached first, so the large publish goes straight to its transfers.
    for address in addresses {
        answered(publisher.publish(OutgoingMessage::new(address, b"warm".as_slice()), None))
            .await
            .expect("published");
    }

    let large = vec![b'L'; LARGE];
    give_up(Box::pin(
        publisher.publish(OutgoingMessage::new(same, large.as_slice()), None),
    ))
    .await;

    answered(publisher.publish(OutgoingMessage::new(same, b"next".as_slice()), None))
        .await
        .expect("the same address");
    answered(publisher.publish(OutgoingMessage::new(other, b"other".as_slice()), None))
        .await
        .expect("another address");
    assert_eq!(
        read(&mut on_same, 3).await,
        [(4, b'w'), (LARGE, b'L'), (4, b'n')]
    );
    assert_eq!(read(&mut on_other, 2).await, [(4, b'w'), (5, b'o')]);
    connected.shutdown().await.expect("shutdown succeeds");
    reader.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_large_publish_keeps_its_link_on_artemis() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let same = format!("dropped.plain.{}", std::process::id());
    let other = format!("dropped.plain.other.{}", std::process::id());
    Box::pin(a_dropped_publish_leaves_the_next_ones_whole(
        &url,
        [&same, &other],
    ))
    .await;
}

/// Queues of this module's own: `RabbitMQ` declares nothing on demand.
const RABBITMQ_ADDRESSES: [&str; 2] = ["/queues/dropped.same", "/queues/dropped.other"];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_large_publish_keeps_its_link_on_rabbitmq_4_1() {
    let Some(url) = live::url("AMQP_TEST_RABBITMQ_41_URL") else {
        return;
    };
    Box::pin(a_dropped_publish_leaves_the_next_ones_whole(
        &url,
        RABBITMQ_ADDRESSES,
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_large_publish_keeps_its_link_on_rabbitmq_4() {
    let Some(url) = live::url("AMQP_TEST_RABBITMQ_URL") else {
        return;
    };
    Box::pin(a_dropped_publish_leaves_the_next_ones_whole(
        &url,
        RABBITMQ_ADDRESSES,
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_large_post_is_part_of_its_transaction_on_artemis() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let same = format!("dropped.posted.{}", std::process::id());
    let other = format!("dropped.posted.other.{}", std::process::id());
    let reader = connect(&url, "post-reader").await;
    let mut on_same = watch(&reader, &same).await;
    let mut on_other = watch(&reader, &other).await;
    let connected = connect(&url, "poster").await;
    let plain = connected.publisher();
    for address in [&same, &other] {
        plain
            .publish(OutgoingMessage::new(address, b"warm".as_slice()), None)
            .await
            .expect("published");
    }

    let publisher = connected.transactional_publisher();
    publisher.begin_transaction().await.expect("begins");
    let large = vec![b'L'; LARGE];
    give_up(Box::pin(
        publisher.publish(OutgoingMessage::new(&same, large.as_slice()), None),
    ))
    .await;

    answered(publisher.publish(OutgoingMessage::new(&same, b"next".as_slice()), None))
        .await
        .expect("the same address");
    answered(publisher.publish(OutgoingMessage::new(&other, b"other".as_slice()), None))
        .await
        .expect("another address");
    Box::pin(answered(publisher.commit()))
        .await
        .expect("commits");
    assert_eq!(
        read(&mut on_same, 3).await,
        [(4, b'w'), (LARGE, b'L'), (4, b'n')]
    );
    assert_eq!(read(&mut on_other, 2).await, [(4, b'w'), (5, b'o')]);
    connected.shutdown().await.expect("shutdown succeeds");
    reader.shutdown().await.expect("shutdown succeeds");
}
