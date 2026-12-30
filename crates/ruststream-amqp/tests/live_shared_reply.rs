//! Request/reply over the one reply link of a connection, on every broker of the stand that gives
//! a client a reply address: `ActiveMQ` Artemis, `RabbitMQ` 4.1 and the current `RabbitMQ` 4.x.
//!
//! Each case runs on every broker whose address is set: `AMQP_TEST_URL`,
//! `AMQP_TEST_RABBITMQ_41_URL` and `AMQP_TEST_RABBITMQ_URL`.

use std::pin::pin;
use std::time::Duration;

use futures::StreamExt;
use futures::future::join_all;
#[cfg(feature = "testing")]
use ruststream::testing::InProcess;
use ruststream::{
    Broker, ConnectedBroker, HeaderMap, IncomingMessage, OutgoingMessage, Publisher, RequestReply,
    Settle, Subscriber,
};
use ruststream_amqp::{
    AmqpAddress, AmqpBroker, AmqpError, AmqpMessage, AmqpPublisher, AmqpSubscriber,
    ConnectedAmqpBroker,
};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::live;

/// Room for a burst: the crate sends one message at a time to one address, so 300 requests and
/// their answers each take a round trip of their own, a few seconds a broker.
const LIMIT: Duration = Duration::from_secs(30);

/// A broker of the stand, and how it addresses a queue.
pub(crate) struct Stand {
    pub(crate) url: String,
    prefix: &'static str,
}

impl Stand {
    /// The address of a queue: `RabbitMQ` names a declared queue by path, Artemis creates it.
    pub(crate) fn queue(&self, name: &str) -> String {
        format!("{}{name}", self.prefix)
    }
}

pub(crate) fn stands() -> Vec<Stand> {
    [
        ("AMQP_TEST_URL", ""),
        ("AMQP_TEST_RABBITMQ_41_URL", "/queues/"),
        ("AMQP_TEST_RABBITMQ_URL", "/queues/"),
    ]
    .into_iter()
    .filter_map(|(variable, prefix)| live::url(variable).map(|url| Stand { url, prefix }))
    .collect()
}

pub(crate) async fn connect(url: &str, role: &str) -> ConnectedAmqpBroker {
    AmqpBroker::new(url)
        .container_id(format!("shared-{role}-{}", std::process::id()))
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

/// Publishes `request`'s payload back to it, naming the request by the header `id_from`.
async fn reply(answers: &AmqpPublisher, request: &AmqpMessage, id_from: &str) -> bool {
    let mut headers = HeaderMap::new();
    if let Some(id) = request.headers().get_str(id_from) {
        headers.insert("correlation-id", id.to_owned());
    }
    let to = request.headers().reply_to().expect("a reply address");
    answers
        .publish(
            OutgoingMessage::new(to, request.payload()).with_headers(headers),
            None,
        )
        .await
        .is_ok()
}

/// Answers every request with its own payload until told to stop. A queue keeps what an earlier
/// run left, whose requester is gone, so a refused reply is not a failure here.
pub(crate) async fn respond(
    stand: &Stand,
    queue: &str,
    id_from: &'static str,
) -> (oneshot::Sender<()>, JoinHandle<ConnectedAmqpBroker>) {
    let connected = connect(&stand.url, "responder").await;
    let mut requests = watch(&connected, &stand.queue(queue)).await;
    let (stop, mut stopped) = oneshot::channel::<()>();
    let responding = tokio::spawn(async move {
        let answers = connected.publisher();
        {
            let mut stream = pin!(requests.stream());
            loop {
                let request = tokio::select! {
                    _ = &mut stopped => break,
                    request = stream.next() => request.expect("open").expect("a delivery"),
                };
                reply(&answers, &request, id_from).await;
                request.ack().await.expect("ack succeeds");
            }
        }
        connected
    });
    (stop, responding)
}

async fn request(publisher: &AmqpPublisher, to: &str, payload: &[u8]) -> Vec<u8> {
    publisher
        .request(OutgoingMessage::new(to, payload), LIMIT)
        .await
        .unwrap_or_else(|error| panic!("{to} answers: {error:?}"))
        .payload()
        .to_vec()
}

pub(crate) async fn finish(
    connected: ConnectedAmqpBroker,
    (stop, responding): (oneshot::Sender<()>, JoinHandle<ConnectedAmqpBroker>),
) {
    drop(stop);
    let responding = responding.await.expect("the responder finishes");
    connected.shutdown().await.expect("shutdown succeeds");
    responding.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_is_answered() {
    for stand in stands() {
        let responder = respond(&stand, "rr.answered", "correlation-id").await;
        let connected = connect(&stand.url, "one").await;
        let answer = request(&connected.publisher(), &stand.queue("rr.answered"), b"ping").await;
        assert_eq!(answer, b"ping");
        finish(connected, responder).await;
    }
}

/// More requests at once than a session has link handles for on `RabbitMQ` (255).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_hundred_requests_at_once_are_all_answered() {
    for stand in stands() {
        let responder = respond(&stand, "rr.burst", "correlation-id").await;
        let connected = connect(&stand.url, "burst").await;
        let publisher = connected.publisher();
        let to = stand.queue("rr.burst");
        let answers = join_all((0..300_u32).map(|n| {
            let (publisher, to) = (publisher.clone(), to.clone());
            async move { request(&publisher, &to, &n.to_be_bytes()).await }
        }))
        .await;
        for (n, answer) in (0..300_u32).zip(answers) {
            assert_eq!(answer, n.to_be_bytes(), "each request gets its own answer");
        }
        finish(connected, responder).await;
    }
}

/// The answer to a request that has given up is accepted and thrown away.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_answer_disturbs_nothing() {
    for stand in stands() {
        let to = stand.queue("rr.late");
        let responding = connect(&stand.url, "late-responder").await;
        let mut requests = watch(&responding, &to).await;
        let answers = responding.publisher();
        let connected = connect(&stand.url, "late").await;
        let publisher = connected.publisher();
        let mut stream = pin!(requests.stream());

        let (gave_up, held) = tokio::join!(
            publisher.request(
                OutgoingMessage::new(&to, b"slow".as_slice()),
                Duration::from_secs(1),
            ),
            timeout(LIMIT, stream.next()),
        );
        assert!(
            matches!(gave_up, Err(AmqpError::RequestTimeout)),
            "nobody answered in time: {:?}",
            gave_up.map(|reply| reply.payload().to_vec())
        );
        let held = held.expect("arrives").expect("open").expect("a delivery");
        assert!(reply(&answers, &held, "correlation-id").await, "accepted");
        held.ack().await.expect("ack succeeds");

        let answer = tokio::join!(request(&publisher, &to, b"next"), async {
            let next = stream.next().await.expect("open").expect("a delivery");
            reply(&answers, &next, "correlation-id").await;
            next.ack().await.expect("ack succeeds");
        })
        .0;
        assert_eq!(answer, b"next");
        connected.shutdown().await.expect("shutdown succeeds");
        responding.shutdown().await.expect("shutdown succeeds");
    }
}

/// A responder of another library often returns the request's `message-id`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_responder_that_returns_the_message_id_is_understood() {
    for stand in stands() {
        let responder = respond(&stand, "rr.echo", "message-id").await;
        let connected = connect(&stand.url, "echo").await;
        let answer = request(&connected.publisher(), &stand.queue("rr.echo"), b"ping").await;
        assert_eq!(answer, b"ping");
        finish(connected, responder).await;
    }
}

/// The in-process request carries what a server's carries, so a responder that returns the
/// `message-id` is tested in process too.
#[cfg(feature = "testing")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_in_process_request_carries_its_correlation_id_as_message_id() {
    let connected = AmqpBroker::new("amqp://localhost:5672")
        .connect_in_process()
        .await
        .expect("connects in process");
    let mut requests = watch(&connected, "rr.echo").await;
    let answers = connected.publisher();
    let publisher = connected.publisher();
    let answer = tokio::join!(request(&publisher, "rr.echo", b"ping"), async {
        let mut stream = pin!(requests.stream());
        let asked = stream.next().await.expect("open").expect("a delivery");
        reply(&answers, &asked, "message-id").await;
        asked.ack().await.expect("ack succeeds");
    })
    .0;
    assert_eq!(answer, b"ping");
}

/// Takes requests until the one with `payload`, answers it, and returns the `message-id` it came
/// with. What an earlier run left on the queue is acknowledged on the way.
async fn message_id_of(
    requests: &mut AmqpSubscriber,
    answers: &AmqpPublisher,
    payload: &[u8],
) -> Option<String> {
    let mut stream = pin!(requests.stream());
    loop {
        let asked = stream.next().await.expect("open").expect("a delivery");
        let found = asked.payload() == payload;
        let id = asked.headers().get_str("message-id").map(str::to_owned);
        if found {
            reply(answers, &asked, "correlation-id").await;
        }
        asked.ack().await.expect("ack succeeds");
        if found {
            return id;
        }
    }
}

/// Sends a request whose caller set a `message-id`, and returns the one the responder read.
async fn own_message_id(
    requester: &ConnectedAmqpBroker,
    requests: &mut AmqpSubscriber,
    to: &str,
) -> Option<String> {
    let payload = format!("own-{}", std::process::id());
    let mut headers = HeaderMap::new();
    headers.insert("message-id", "order-7");
    let publisher = requester.publisher();
    let answers = requester.publisher();
    let (answer, id) = tokio::join!(
        publisher.request(
            OutgoingMessage::new(to, payload.as_bytes()).with_headers(headers),
            LIMIT,
        ),
        message_id_of(requests, &answers, payload.as_bytes()),
    );
    assert_eq!(answer.expect("answered").payload(), payload.as_bytes());
    id
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_keeps_the_message_id_the_caller_set() {
    for stand in stands() {
        let connected = connect(&stand.url, "own-id").await;
        let mut requests = watch(&connected, &stand.queue("rr.echo")).await;
        let id = own_message_id(&connected, &mut requests, &stand.queue("rr.echo")).await;
        assert_eq!(id.as_deref(), Some("order-7"), "{}", stand.url);
        connected.shutdown().await.expect("shutdown succeeds");
    }
}

#[cfg(feature = "testing")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_in_process_request_keeps_the_message_id_the_caller_set() {
    let connected = AmqpBroker::new("amqp://localhost:5672")
        .connect_in_process()
        .await
        .expect("connects in process");
    let mut requests = watch(&connected, "rr.echo").await;
    let id = own_message_id(&connected, &mut requests, "rr.echo").await;
    assert_eq!(id.as_deref(), Some("order-7"));
}

/// Two replicas of a service, or one before and after a restart, share a container id. A broker
/// may drop a message whose `message-id` it has seen on the address, so no two requests carry the
/// same one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_requests_of_two_connections_carry_different_message_ids() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let to = format!("rr.ids.{}", std::process::id());
    let responding = connect(&url, "ids-responder").await;
    let mut requests = watch(&responding, &to).await;
    let answers = responding.publisher();
    let mut ids = Vec::new();
    for payload in [b"first".as_slice(), b"second"] {
        let connected = connect(&url, "ids").await;
        let publisher = connected.publisher();
        let (answer, id) = tokio::join!(
            request(&publisher, &to, payload),
            message_id_of(&mut requests, &answers, payload),
        );
        assert_eq!(answer, payload);
        ids.push(id.expect("a message-id"));
        connected.shutdown().await.expect("shutdown succeeds");
    }
    assert_ne!(ids[0], ids[1]);
    responding.shutdown().await.expect("shutdown succeeds");
}
