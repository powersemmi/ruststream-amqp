//! [`AmqpRequester`](ruststream_amqp::AmqpRequester) against the stand, gated behind
//! `AMQP_TEST_URL`. The faults of a connection are made by the frame proxy.

use std::pin::pin;
use std::time::{Duration, Instant};

use futures::StreamExt;
use ruststream::runtime::{PublishExt, RequestError};
use ruststream::{
    Broker, ConnectedBroker, FromFramework, HeaderMap, IncomingMessage, Outgoing, OutgoingMessage,
    PendingResponse, Publisher, Requester, Settle, Subscriber,
};
use ruststream_amqp::{
    AmqpAddress, AmqpBroker, AmqpError, AmqpMessage, AmqpPendingResponse, AmqpRequest,
    AmqpRequester, AmqpSubscriber, ConnectedAmqpBroker,
};
use serde::{Deserialize, Serialize};
use tokio::time::timeout;

use crate::live;
use crate::live_dead_letter::Warnings;
use crate::live_shared_reply::{finish, respond, stands};
use crate::proxy::Proxy;

/// Room for anything the broker does promptly.
const LIMIT: Duration = Duration::from_secs(20);

/// The time of a request that is meant to run out.
const SHORT: Duration = Duration::from_secs(2);

async fn connect(url: &str, role: &str) -> ConnectedAmqpBroker {
    AmqpBroker::new(url)
        .container_id(format!("requester-{role}-{}", std::process::id()))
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

async fn ask(
    requester: &AmqpRequester,
    to: &str,
    payload: &[u8],
    wait: Duration,
) -> Result<AmqpPendingResponse, AmqpError> {
    requester
        .send_request(
            OutgoingMessage::new(to, payload),
            None,
            Some(wait),
            FromFramework::__VALUE,
        )
        .await
}

async fn response(sent: AmqpPendingResponse) -> Result<Vec<u8>, String> {
    timeout(LIMIT, sent.wait())
        .await
        .expect("the wait ends")
        .map(|response| response.payload().to_vec())
        .map_err(|error| error.to_string())
}

/// Sends `request`'s payload back to it.
async fn answer(connected: &ConnectedAmqpBroker, request: AmqpMessage) {
    let mut headers = HeaderMap::new();
    let id = request.headers().correlation_id().expect("set").to_owned();
    headers.insert("correlation-id", id);
    let to = request.headers().reply_to().expect("set").to_owned();
    connected
        .publisher()
        .publish(
            OutgoingMessage::new(&to, request.payload()).with_headers(headers),
            None,
        )
        .await
        .expect("the response is published");
    request.ack().await.expect("ack succeeds");
}

async fn next(
    requests: &mut (impl futures::Stream<Item = Result<AmqpMessage, AmqpError>> + Unpin),
) -> AmqpMessage {
    timeout(LIMIT, requests.next())
        .await
        .expect("a request arrives")
        .expect("the stream is open")
        .expect("a delivery")
}

/// The one warning the request left, which names it.
fn warned(warnings: &Warnings, what: &str, address: &str) {
    let lines = warnings.lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    for part in ["target=ruststream_amqp ", what, address, "waited="] {
        assert!(lines[0].contains(part), "no {part:?} in {:?}", lines[0]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_requests_at_once_on_a_fresh_connection_are_both_answered() {
    for stand in stands() {
        let responder = respond(&stand, "rr.answered", "correlation-id").await;
        let connected = connect(&stand.url, "two").await;
        let requester = connected.requester(AmqpRequest::default());
        let to = stand.queue("rr.answered");

        let (first, second) = tokio::join!(
            ask(&requester, &to, b"first", LIMIT),
            ask(&requester, &to, b"second", LIMIT),
        );
        let (first, second) = tokio::join!(
            response(first.expect("sent")),
            response(second.expect("sent")),
        );
        assert_eq!(first, Ok(b"first".to_vec()));
        assert_eq!(second, Ok(b"second".to_vec()));
        finish(connected, responder).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_ends_a_sent_request_with_the_cause() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let connected = connect(&url, "shutdown").await;
    let requester = connected.requester(AmqpRequest::default());
    let address = format!("requester.shutdown.{}", std::process::id());
    let sent = ask(&requester, &address, b"ask", LIMIT)
        .await
        .expect("sent");

    let (outcome, shut_down) = tokio::join!(response(sent), connected.shutdown());
    shut_down.expect("shutdown succeeds");

    assert_eq!(
        outcome,
        Err(
            "the broker failed before a response came: amqp receive error on '(dynamic)': \
             the connection is shutting down"
                .to_owned()
        )
    );
    let refused = ask(&requester, &address, b"ask", SHORT).await;
    assert!(matches!(refused, Err(AmqpError::NotConnected)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_detached_reply_link_ends_a_sent_request_and_the_next_one_is_answered() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), "detach").await;
    let requester = connected.requester(AmqpRequest::default());
    let address = format!("requester.detach.{}", std::process::id());
    let responder = connect(&url, "detach-responder").await;
    let mut subscriber = watch(&responder, &address).await;
    let mut requests = pin!(subscriber.stream());

    let sent = ask(&requester, &address, b"lost", LIMIT)
        .await
        .expect("sent");
    let lost = next(&mut requests).await;
    proxy.detach_receiver_from_the_broker_side();
    let outcome = response(sent).await.expect_err("the link is gone");
    assert!(outcome.contains("amqp receive error"), "{outcome}");
    lost.ack().await.expect("ack succeeds");

    let sent = ask(&requester, &address, b"next", LIMIT)
        .await
        .expect("sent");
    let request = next(&mut requests).await;
    answer(&responder, request).await;
    assert_eq!(response(sent).await, Ok(b"next".to_vec()));
    connected.shutdown().await.expect("shutdown succeeds");
    responder.shutdown().await.expect("shutdown succeeds");
}

/// What a request that was never sent looks like, and the one warning it leaves.
async fn not_sent(requester: &AmqpRequester, address: &str, body: &[u8]) {
    let warnings = Warnings::default();
    let _set = tracing::subscriber::set_default(warnings.clone());
    let started = Instant::now();
    let asked = ask(requester, address, body, SHORT).await;
    assert!(
        matches!(asked, Err(AmqpError::RequestTimeout)),
        "{:?}",
        asked.map(drop)
    );
    assert!(started.elapsed() >= SHORT);
    warned(&warnings, "the request was not sent in time", address);
}

/// A connection through a proxy, its requester, and an address of this run.
async fn behind_a_proxy(case: &str) -> Option<(Proxy, ConnectedAmqpBroker, AmqpRequester, String)> {
    let url = live::url("AMQP_TEST_URL")?;
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url(), case).await;
    let requester = connected.requester(AmqpRequest::default());
    let address = format!("requester.{case}.{}", std::process::id());
    Some((proxy, connected, requester, address))
}

#[tokio::test]
async fn a_request_whose_sender_link_is_never_attached_is_not_sent() {
    let Some((proxy, connected, requester, address)) = behind_a_proxy("nosender").await else {
        return;
    };
    proxy.withhold_attaches();
    not_sent(&requester, &address, b"ask").await;
    proxy.cut();
    drop(connected.shutdown().await);
}

#[tokio::test]
async fn a_request_whose_reply_link_is_never_attached_is_not_sent() {
    let Some((proxy, connected, requester, address)) = behind_a_proxy("noreply").await else {
        return;
    };
    // The sender link is up, so only the reply link is missing.
    requester
        .publish(OutgoingMessage::new(&address, b"warm".as_slice()), None)
        .await
        .expect("published");
    proxy.withhold_attaches();
    not_sent(&requester, &address, b"ask").await;
    proxy.cut();
    drop(connected.shutdown().await);
}

#[tokio::test]
async fn a_request_the_link_has_no_credit_for_is_not_sent() {
    let Some((proxy, connected, requester, address)) = behind_a_proxy("nocredit").await else {
        return;
    };
    proxy.withhold_flows();
    not_sent(&requester, &address, b"ask").await;
    proxy.cut();
    drop(connected.shutdown().await);
}

/// A request larger than one frame, so of several transfers, that the client still holds never
/// arrives either.
#[tokio::test]
async fn a_large_request_the_client_holds_is_not_sent() {
    let Some((proxy, connected, requester, address)) = behind_a_proxy("large").await else {
        return;
    };
    proxy.withhold_flows();
    // The servers of the stand take frames of 128 KiB.
    not_sent(&requester, &address, &vec![7; 512 * 1024]).await;
    proxy.cut();
    drop(connected.shutdown().await);
}

/// A request that was answered, so the links are up and have their credit.
async fn warm_up(
    requester: &AmqpRequester,
    responder: &ConnectedAmqpBroker,
    requests: &mut (impl futures::Stream<Item = Result<AmqpMessage, AmqpError>> + Unpin),
    address: &str,
) {
    let sent = ask(requester, address, b"warm", LIMIT).await.expect("sent");
    let request = next(requests).await;
    answer(responder, request).await;
    assert_eq!(response(sent).await, Ok(b"warm".to_vec()));
}

#[tokio::test]
async fn a_request_the_server_never_confirms_is_given_back_as_sent() {
    let Some((proxy, connected, requester, address)) = behind_a_proxy("unconfirmed").await else {
        return;
    };
    let url = live::url("AMQP_TEST_URL").expect("checked above");
    let responder = connect(&url, "unconfirmed-responder").await;
    let mut subscriber = watch(&responder, &address).await;
    let mut requests = pin!(subscriber.stream());
    warm_up(&requester, &responder, &mut requests, &address).await;
    proxy.withhold_outcomes();
    let warnings = Warnings::default();
    let _set = tracing::subscriber::set_default(warnings.clone());

    let started = Instant::now();
    let sent = ask(&requester, &address, b"ask", SHORT)
        .await
        .expect("it may have arrived");
    assert!(started.elapsed() >= SHORT);
    let request = next(&mut requests).await;
    assert_eq!(request.payload(), b"ask", "the server has it");
    request.ack().await.expect("ack succeeds");
    assert_eq!(sent.time_left(), Duration::ZERO);
    assert_eq!(
        response(sent).await,
        Err("no response came in time".to_owned())
    );
    warned(&warnings, "it may have arrived", &address);
    proxy.thaw();
    connected.shutdown().await.expect("shutdown succeeds");
    responder.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_response_that_beats_an_unconfirmed_request_is_given() {
    let Some((proxy, connected, requester, address)) = behind_a_proxy("beats").await else {
        return;
    };
    let url = live::url("AMQP_TEST_URL").expect("checked above");
    let responder = connect(&url, "beats-responder").await;
    let mut subscriber = watch(&responder, &address).await;
    let mut requests = pin!(subscriber.stream());
    warm_up(&requester, &responder, &mut requests, &address).await;
    proxy.withhold_outcomes();

    let (sent, ()) = tokio::join!(ask(&requester, &address, b"ask", SHORT), async {
        let request = next(&mut requests).await;
        answer(&responder, request).await;
    });
    let sent = sent.expect("it may have arrived");
    assert_eq!(response(sent).await, Ok(b"ask".to_vec()));
    proxy.thaw();
    connected.shutdown().await.expect("shutdown succeeds");
    responder.shutdown().await.expect("shutdown succeeds");
}

/// The server accepts after it has delivered the response, and the response is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_response_ahead_of_the_acceptance_is_kept() {
    let Some((proxy, connected, requester, address)) = behind_a_proxy("ahead").await else {
        return;
    };
    let url = live::url("AMQP_TEST_URL").expect("checked above");
    let responder = connect(&url, "ahead-responder").await;
    let mut subscriber = watch(&responder, &address).await;
    let mut requests = pin!(subscriber.stream());
    warm_up(&requester, &responder, &mut requests, &address).await;
    proxy.hold_next_outcome();

    let (sent, ()) = tokio::join!(ask(&requester, &address, b"ask", LIMIT), async {
        let answered = proxy.broker_transfers();
        let request = next(&mut requests).await;
        answer(&responder, request).await;
        timeout(LIMIT, async {
            while proxy.broker_transfers() == answered {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the response passes");
        proxy.outcome_held().await;
        proxy.release_outcome(false);
    });
    assert_eq!(response(sent.expect("accepted")).await, Ok(b"ask".to_vec()));
    connected.shutdown().await.expect("shutdown succeeds");
    responder.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_the_server_refuses_ends_at_once() {
    let Some((proxy, connected, requester, address)) = behind_a_proxy("refused").await else {
        return;
    };
    let url = live::url("AMQP_TEST_URL").expect("checked above");
    let responder = connect(&url, "refused-responder").await;
    let mut subscriber = watch(&responder, &address).await;
    let mut requests = pin!(subscriber.stream());
    warm_up(&requester, &responder, &mut requests, &address).await;
    proxy.hold_next_outcome();

    let (sent, ()) = tokio::join!(ask(&requester, &address, b"ask", LIMIT), async {
        proxy.outcome_held().await;
        proxy.release_outcome(true);
    });
    assert!(
        matches!(sent, Err(AmqpError::PublishNotAccepted { .. })),
        "{:?}",
        sent.map(drop)
    );
    next(&mut requests).await.ack().await.expect("ack succeeds");
    connected.shutdown().await.expect("shutdown succeeds");
    responder.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test]
async fn a_request_nobody_answers_is_warned_about_once() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let connected = connect(&url, "silent").await;
    let requester = connected.requester(AmqpRequest::default());
    let address = format!("requester.silent.{}", std::process::id());
    let warnings = Warnings::default();
    let _set = tracing::subscriber::set_default(warnings.clone());

    let sent = ask(&requester, &address, b"ask", SHORT)
        .await
        .expect("sent");
    assert_eq!(
        response(sent).await,
        Err("no response came in time".to_owned())
    );
    warned(
        &warnings,
        "no response to the request came in time",
        &address,
    );
    connected.shutdown().await.expect("shutdown succeeds");
}

/// How long a request lasts in a test where something else has to end it.
const OUTLASTS: Duration = Duration::from_secs(60);

/// A request the server has and has not confirmed when `lose` takes the connection away: given
/// back as sent, and over with the reason.
async fn lost_after_the_hand_over<F: Future<Output = ()>>(
    case: &str,
    lose: impl FnOnce(Proxy, ConnectedAmqpBroker) -> F,
) {
    let Some((proxy, connected, requester, address)) = behind_a_proxy(case).await else {
        return;
    };
    let url = live::url("AMQP_TEST_URL").expect("checked above");
    let responder = connect(&url, &format!("{case}-responder")).await;
    let mut subscriber = watch(&responder, &address).await;
    let mut requests = pin!(subscriber.stream());
    warm_up(&requester, &responder, &mut requests, &address).await;
    proxy.withhold_outcomes();

    let (sent, request) = timeout(LIMIT, async {
        tokio::join!(ask(&requester, &address, b"ask", OUTLASTS), async {
            let request = next(&mut requests).await;
            lose(proxy, connected).await;
            request
        })
    })
    .await
    .expect("the sending ends with the connection");
    assert_eq!(request.payload(), b"ask", "the server has it");
    request.ack().await.expect("ack succeeds");
    let sent = sent.expect("it may have arrived");
    assert_eq!(sent.time_left(), Duration::ZERO);
    let outcome = response(sent).await.expect_err("nobody answered");
    assert!(
        outcome.starts_with("the broker failed before a response came: amqp publish"),
        "{outcome}"
    );
    responder.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_lost_with_its_connection_is_given_back_as_sent() {
    lost_after_the_hand_over("cut", async |proxy, connected| {
        proxy.cut();
        drop(connected.shutdown().await);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_a_shutdown_leaves_unconfirmed_is_given_back_as_sent() {
    lost_after_the_hand_over("closing", async |proxy, connected| {
        // The server's outcome never comes, so the shutdown gives the connection up.
        drop(connected.shutdown().await);
        drop(proxy);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_response_that_came_before_the_connection_was_lost_is_given() {
    let Some((proxy, connected, requester, address)) = behind_a_proxy("answered").await else {
        return;
    };
    let url = live::url("AMQP_TEST_URL").expect("checked above");
    let responder = connect(&url, "answered-responder").await;
    let mut subscriber = watch(&responder, &address).await;
    let mut requests = pin!(subscriber.stream());
    // A confirmed request, answered after the one under test: responses come in order on the one
    // reply link, so its response says the earlier one is here.
    let marker = ask(&requester, &address, b"marker", LIMIT)
        .await
        .expect("sent");
    let first = next(&mut requests).await;
    proxy.withhold_outcomes();

    let (sent, ()) = timeout(LIMIT, async {
        tokio::join!(ask(&requester, &address, b"ask", OUTLASTS), async {
            let request = next(&mut requests).await;
            answer(&responder, request).await;
            answer(&responder, first).await;
            assert_eq!(response(marker).await, Ok(b"marker".to_vec()));
            proxy.cut();
        })
    })
    .await
    .expect("the sending ends with the connection");

    let sent = sent.expect("it may have arrived");
    assert_eq!(response(sent).await, Ok(b"ask".to_vec()));
    drop(connected.shutdown().await);
    responder.shutdown().await.expect("shutdown succeeds");
}

#[derive(Serialize, Outgoing)]
#[outgoing(response = Told)]
struct Ask {
    n: u32,
}

#[derive(Debug, Deserialize)]
struct Told {}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_request_of_the_builder_is_not_sent() {
    let Some((proxy, connected, requester, address)) = behind_a_proxy("notsent").await else {
        return;
    };
    proxy.hold_next_outcome();
    let question = Ask { n: 1 };

    let (sent, ()) = timeout(LIMIT, async {
        tokio::join!(requester.message(&question).to(&address).request(), async {
            proxy.outcome_held().await;
            proxy.release_outcome(true);
        })
    })
    .await
    .expect("a refusal ends the sending");

    assert!(
        matches!(sent, Err(RequestError::NotSent(_))),
        "{:?}",
        sent.map(drop)
    );
    connected.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_lost_before_the_hand_over_is_an_error_of_the_sending() {
    let Some((proxy, connected, requester, address)) = behind_a_proxy("early").await else {
        return;
    };
    // No credit, so the client keeps the request.
    proxy.withhold_flows();

    let (sent, ()) = timeout(LIMIT, async {
        tokio::join!(ask(&requester, &address, b"ask", OUTLASTS), async {
            while proxy.senders_attached() == 0 {
                tokio::task::yield_now().await;
            }
            proxy.cut();
        })
    })
    .await
    .expect("the sending ends with the connection");
    assert!(
        sent.is_err() && !matches!(sent, Err(AmqpError::RequestTimeout)),
        "{:?}",
        sent.map(drop)
    );
    drop(connected.shutdown().await);
}
