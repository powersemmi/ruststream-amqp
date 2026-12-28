//! Publishes to one address overlap: the link is held for the send alone, and every publish waits
//! for its own outcome. The proxy holds or withholds the broker's outcomes to hold a publish there.

use std::pin::pin;
use std::time::Duration;

use futures::future::join_all;
use futures::{FutureExt, StreamExt};
use ruststream::{ConnectedBroker, IncomingMessage, Settle, Subscriber};
use ruststream_amqp::{AmqpError, AmqpPublisher};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::live;
use crate::live_lost_connection::{HUNG, address, answer, connect, publish, watch};
use crate::proxy::Proxy;

/// What the broker's own limit on a shutdown is, with room to spare.
pub(crate) const SHUT_DOWN: Duration = Duration::from_secs(8);
/// How many publishes wait when a link, a session or a connection is taken away.
const WAITING: usize = 20;

fn spawn(publisher: &AmqpPublisher, to: &str) -> JoinHandle<Result<(), AmqpError>> {
    let (publisher, to) = (publisher.clone(), to.to_owned());
    tokio::spawn(async move { publish(&publisher, &to, b"overlapping").await })
}

/// The reason a publish gave for failing, with the address checked.
fn reason(result: Result<(), AmqpError>, to: &str) -> String {
    let Err(AmqpError::Publish { address, source }) = result else {
        panic!("a publish error was expected, got {result:?}");
    };
    assert_eq!(address, to);
    format!("{source:?}")
}

/// Every one of `waiting` returns with `why` as its own reason.
async fn all_fail_with(waiting: Vec<JoinHandle<Result<(), AmqpError>>>, to: &str, why: &str) {
    for publish in waiting {
        let source = reason(answer(publish).await.expect("the publish ran"), to);
        assert!(source.contains(why), "{source}");
        assert!(!source.contains("earlier publish"), "{source}");
    }
}

/// A connection through a proxy, with a link to `to` already attached.
async fn attached(
    url: &str,
    to: &str,
    role: &str,
) -> (Proxy, ruststream_amqp::ConnectedAmqpBroker, AmqpPublisher) {
    let proxy = Proxy::start(url).await;
    let connected = connect(&proxy.url(), role).await;
    let publisher = connected.publisher();
    answer(publish(&publisher, to, b"first"))
        .await
        .expect("the link attaches and carries");
    (proxy, connected, publisher)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_publish_reaches_the_broker_while_the_first_waits() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let to = address("overlap-second");
    let (proxy, connected, publisher) = attached(&url, &to, "second").await;

    proxy.withhold_outcomes();
    let first = spawn(&publisher, &to);
    answer(proxy.broker_outcome_withheld()).await;
    let second = spawn(&publisher, &to);
    answer(proxy.client_transferred(3)).await;
    assert!(!first.is_finished());

    proxy.cut();
    drop(answer(first).await);
    drop(answer(second).await);
    drop(answer(connected.shutdown()).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_publish_gets_its_own_outcome() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let to = address("overlap-own");
    let (proxy, connected, publisher) = attached(&url, &to, "own").await;

    proxy.hold_next_outcome();
    let first = spawn(&publisher, &to);
    answer(proxy.outcome_held()).await;
    answer(publish(&publisher, &to, b"second"))
        .await
        .expect("the second is accepted while the first waits");
    assert!(!first.is_finished());
    proxy.release_outcome(true);

    let refused = answer(first).await.expect("the publish ran");
    assert!(
        matches!(refused, Err(AmqpError::PublishNotAccepted { .. })),
        "{refused:?}"
    );
    answer(connected.shutdown()).await.expect("shutdown");
}

/// What takes the link away from under the publishes that wait.
#[derive(Clone, Copy)]
enum Loss {
    Session,
    Detach,
    /// A detach that leaves the link open for resumption, which the client tells nobody waiting.
    DetachWithoutClosing,
    Connection,
}

async fn waiting_publishes_all_return(case: &str, loss: Loss, why: &str) {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let to = address(case);
    let (proxy, connected, publisher) = attached(&url, &to, case).await;

    proxy.withhold_outcomes();
    let mut waiting: Vec<_> = (0..WAITING).map(|_| spawn(&publisher, &to)).collect();
    answer(proxy.client_transferred(1 + WAITING)).await;
    match loss {
        Loss::Session => proxy.end_session_from_the_broker_side(),
        Loss::Detach => proxy.detach_sender_from_the_broker_side(),
        Loss::DetachWithoutClosing => {
            proxy.detach_sender_without_closing_it();
            answer(proxy.client_answered_the_detach()).await;
            // The next publish is what reads the detach.
            waiting.push(spawn(&publisher, &to));
        }
        Loss::Connection => proxy.cut(),
    }
    all_fail_with(waiting, &to, why).await;

    proxy.thaw();
    let next = answer(publish(&publisher, &to, b"next")).await;
    if matches!(loss, Loss::Connection) {
        assert!(next.is_err(), "nothing reconnects: {next:?}");
        drop(answer(connected.shutdown()).await);
    } else {
        next.expect("the next publish attaches a link of its own");
        answer(connected.shutdown()).await.expect("shutdown");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_end_reaches_every_waiting_publish() {
    waiting_publishes_all_return("overlap-session", Loss::Session, "RemoteEnded").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_detach_reaches_every_waiting_publish() {
    waiting_publishes_all_return("overlap-detach", Loss::Detach, "RemoteClosed").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_detach_that_does_not_close_reaches_them_at_the_next_publish() {
    waiting_publishes_all_return("overlap-open", Loss::DetachWithoutClosing, "RemoteDetached")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_connection_reaches_every_waiting_publish() {
    waiting_publishes_all_return("overlap-cut", Loss::Connection, "ConnectionStopped").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_publish_disturbs_no_other() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let to = address("overlap-dropped");
    let (proxy, connected, publisher) = attached(&url, &to, "dropped").await;

    proxy.hold_next_outcome();
    let dropped = spawn(&publisher, &to);
    answer(proxy.outcome_held()).await;
    dropped.abort();
    assert!(answer(dropped).await.is_err_and(|e| e.is_cancelled()));
    proxy.release_outcome(false);

    answer(publish(&publisher, &to, b"after"))
        .await
        .expect("the link still carries");
    answer(connected.shutdown()).await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_waits_for_the_outcomes_still_due() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let to = address("overlap-shutdown");
    let (proxy, connected, publisher) = attached(&url, &to, "shutdown").await;

    proxy.hold_next_outcome();
    let due = spawn(&publisher, &to);
    answer(proxy.outcome_held()).await;
    let mut shutdown = tokio::spawn(connected.shutdown());
    // A shutdown that does not wait ends here, and takes the outcome with it.
    assert!(
        timeout(Duration::from_secs(1), &mut shutdown)
            .await
            .is_err()
    );
    proxy.release_outcome(false);

    answer(due)
        .await
        .expect("the publish ran")
        .expect("its outcome arrived");
    answer(shutdown)
        .await
        .expect("the shutdown ran")
        .expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_with_a_silent_peer_ends_within_its_limit() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let to = address("overlap-silent");
    let (proxy, connected, publisher) = attached(&url, &to, "silent").await;

    proxy.withhold_outcomes();
    let waiting: Vec<_> = (0..3).map(|_| spawn(&publisher, &to)).collect();
    answer(proxy.client_transferred(4)).await;
    proxy.freeze_to_client();
    let shutdown = timeout(SHUT_DOWN, connected.shutdown())
        .await
        .expect("the shutdown ends within its limit");
    assert!(shutdown.is_err(), "{shutdown:?}");
    for publish in waiting {
        reason(answer(publish).await.expect("the publish ran"), &to);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publishes_started_one_after_another_arrive_in_order() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let to = address("overlap-order");
    let connected = connect(&url, "order").await;
    let mut subscriber = watch(&connected, &to).await;
    let publisher = connected.publisher();

    let numbers: Vec<String> = (0..200).map(|n| n.to_string()).collect();
    let all = join_all(
        numbers
            .iter()
            .map(|n| publish(&publisher, &to, n.as_bytes()).boxed()),
    );
    for outcome in answer(all).await {
        outcome.expect("accepted");
    }

    let mut arrived = Vec::new();
    {
        let mut stream = pin!(subscriber.stream());
        while arrived.len() < numbers.len() {
            let message = answer(stream.next())
                .await
                .expect("the stream is open")
                .expect("a delivery");
            arrived.push(String::from_utf8_lossy(message.payload()).into_owned());
            message.ack().await.expect("ack");
        }
    }
    assert_eq!(arrived, numbers);
    drop(subscriber);
    answer(connected.shutdown()).await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_link_with_an_outcome_due_is_not_evicted() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let to = address("overlap-evict");
    let (proxy, connected, publisher) = attached(&url, &to, "evict").await;

    proxy.hold_next_outcome();
    let due = spawn(&publisher, &to);
    answer(proxy.outcome_held()).await;
    // One more address than the connection keeps links for, all idle but the oldest.
    for index in 0..129 {
        let other = address(&format!("overlap-evict-{index}"));
        answer(publish(&publisher, &other, b"filling"))
            .await
            .expect("accepted");
    }
    // An eviction detaches in a task of its own; give a wrong one the time to happen.
    sleep(Duration::from_millis(500)).await;
    proxy.release_outcome(false);

    answer(due)
        .await
        .expect("the publish ran")
        .expect("the link was kept for its outcome");
    timeout(HUNG, connected.shutdown())
        .await
        .expect("shutdown ends")
        .expect("shutdown");
}
