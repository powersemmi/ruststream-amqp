//! The reply link the requests of a connection share, under a peer that detaches it, ends its
//! session, goes silent or is lost.

use std::time::Duration;

use ruststream::{ConnectedBroker, IncomingMessage, OutgoingMessage, RequestReply};
use ruststream_amqp::{AmqpError, AmqpPublisher};
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::live;
use crate::live_lost_connection::{
    HELD, HUNG, address, answer, assert_names_the_connection, connect, give_up_the_connection,
    publish, responder, take, watch,
};
use crate::proxy::Proxy;

/// A limit no request here is meant to reach: what ends one is the link's end.
const PATIENT: Duration = Duration::from_secs(60);

/// Sends `count` requests nobody answers, and returns once the peer holds all of them.
async fn waiting_requests(
    url: &str,
    publisher: &AmqpPublisher,
    case: &str,
    count: usize,
) -> JoinSet<Result<(), AmqpError>> {
    let target = address(case);
    let watcher = connect(url, &format!("{case}w")).await;
    let mut arrived = watch(&watcher, &target).await;
    let mut requests = JoinSet::new();
    for _ in 0..count {
        let (publisher, target) = (publisher.clone(), target.clone());
        requests.spawn(async move {
            publisher
                .request(OutgoingMessage::new(&target, b"ping".as_slice()), PATIENT)
                .await
                .map(drop)
        });
    }
    for _ in 0..count {
        assert_eq!(take(&mut arrived).await, b"ping");
    }
    requests
}

/// Every request fails with the end of the reply link, long before its limit.
async fn all_fail(mut requests: JoinSet<Result<(), AmqpError>>) {
    while let Some(request) = answer(requests.join_next()).await {
        let failed = request.expect("the task").expect_err("the request fails");
        assert!(matches!(failed, AmqpError::Receive { .. }), "{failed:?}");
    }
}

async fn the_next_request_is_answered(url: &str, publisher: &AmqpPublisher, case: &str) {
    let target = address(case);
    let answering = responder(url, &target).await;
    let reply = answer(publisher.request(OutgoingMessage::new(&target, b"ping".as_slice()), HUNG))
        .await
        .expect("the request is answered");
    assert_eq!(reply.payload(), b"pong");
    answering.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_detached_reply_link_fails_every_waiting_request() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "replydetach").await;
    let publisher = connected.publisher();
    let requests = waiting_requests(&url, &publisher, "replydetach", 10).await;

    proxy.detach_receiver_from_the_broker_side();
    all_fail(requests).await;

    the_next_request_is_answered(&url, &publisher, "replydetach.next").await;
    answer(connected.shutdown()).await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ended_reply_session_fails_every_waiting_request() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "replyend").await;
    let publisher = connected.publisher();
    let requests = waiting_requests(&url, &publisher, "replyend", 10).await;

    proxy.end_receiving_session_from_the_broker_side();
    all_fail(requests).await;

    the_next_request_is_answered(&url, &publisher, "replyend.next").await;
    answer(connected.shutdown()).await.expect("shutdown");
}

/// The reply link dies with the connection, and a later request says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_after_the_reply_link_died_with_the_connection_names_the_connection() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let target = address("replygone");
    let watcher = connect(&url, "replygonew").await;
    let mut arrived = watch(&watcher, &target).await;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "replygone").await;
    let publisher = connected.publisher();
    let requests = waiting_requests(&url, &publisher, "replygone.waiting", 1).await;
    publish(&publisher, &target, b"warm up")
        .await
        .expect("publish succeeds");
    assert_eq!(take(&mut arrived).await, b"warm up");

    proxy.withhold_outcomes();
    let publishing = {
        let (publisher, target) = (publisher.clone(), target.clone());
        tokio::spawn(async move { publish(&publisher, &target, b"in flight").await })
    };
    assert_eq!(take(&mut arrived).await, b"in flight");
    proxy.end_session_from_the_broker_side();
    answer(publishing)
        .await
        .expect("the task")
        .expect_err("the publish fails with its session");
    proxy.thaw();
    give_up_the_connection(&proxy).await;
    all_fail(requests).await;

    for _ in 0..2 {
        let failed =
            answer(publisher.request(OutgoingMessage::new(&target, b"ping".as_slice()), HELD))
                .await
                .expect_err("a later request fails");
        assert_names_the_connection(&failed);
    }
    let _ = answer(connected.shutdown()).await;
}

/// The attach a request gave up on goes on, and the next request takes its link.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_keeps_its_limit_when_the_attach_is_never_answered() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "replysilent").await;
    let publisher = connected.publisher();
    // The sender link is attached ahead, so the reply link's attach is what a request waits for.
    let target = address("replysilent");
    publish(&publisher, &target, b"warm up")
        .await
        .expect("publish succeeds");

    proxy.withhold_attaches();
    for _ in 0..2 {
        let failed =
            answer(publisher.request(OutgoingMessage::new(&target, b"ping".as_slice()), HELD))
                .await
                .map(|reply| reply.payload().to_vec());
        assert!(
            matches!(failed, Err(AmqpError::RequestTimeout)),
            "{failed:?}"
        );
    }
    timeout(HUNG, connected.shutdown())
        .await
        .expect("shutdown returns")
        .expect_err("the peer never answered");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_ends_a_request_whose_attach_a_silent_peer_never_answers() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "replyshut").await;
    let publisher = connected.publisher();
    // The sender link is attached ahead, so the reply link's attach is what the request waits for.
    let target = address("replyshut");
    publish(&publisher, &target, b"warm up")
        .await
        .expect("publish succeeds");

    proxy.freeze_to_client();
    let mut requesting = tokio::spawn(async move {
        publisher
            .request(OutgoingMessage::new(&target, b"ping".as_slice()), PATIENT)
            .await
            .map(drop)
    });
    assert!(
        timeout(HELD, &mut requesting).await.is_err(),
        "no answer yet"
    );

    timeout(HUNG, connected.shutdown())
        .await
        .expect("shutdown returns")
        .expect_err("the peer never answered");
    answer(requesting)
        .await
        .expect("the task")
        .expect_err("the request fails with the shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_fails_the_waiting_requests_and_succeeds() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let connected = connect(&url, "replystop").await;
    let publisher = connected.publisher();
    let requests = waiting_requests(&url, &publisher, "replystop", 10).await;

    answer(connected.shutdown()).await.expect("shutdown");
    all_fail(requests).await;

    let refused = answer(publisher.request(
        OutgoingMessage::new(&address("replystop"), b"ping".as_slice()),
        HELD,
    ))
    .await
    .map(|reply| reply.payload().to_vec());
    assert!(
        matches!(refused, Err(AmqpError::NotConnected)),
        "{refused:?}"
    );
}

/// `RabbitMQ` from 4.2 on refuses a link to a queue that does not exist, so the request is over
/// before it needs a reply address.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_to_a_missing_address_attaches_no_reply_link() {
    let Some(url) = live::url("AMQP_TEST_RABBITMQ_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "missing").await;

    let failed = answer(connected.publisher().request(
        OutgoingMessage::new("/queues/rr.missing", b"ping".as_slice()),
        HUNG,
    ))
    .await
    .map(drop)
    .expect_err("there is no such queue");
    assert!(failed.is_address_not_found(), "{failed}");
    assert_eq!(proxy.receivers_attached(), 0, "no reply link is attached");
    answer(connected.shutdown()).await.expect("shutdown");
}
