//! What a long-running responder holds on the broker, gated behind `AMQP_TEST_URL`.
//!
//! Every request names a private reply address of its own, so a publisher that kept one link per
//! address for as long as it lives would hold one more open link for every request it answered.
//! The links are counted by the server, through `ActiveMQ` Artemis management over `AMQP`.

use std::collections::HashSet;
use std::pin::pin;
use std::time::Duration;

use fe2o3_amqp::{Connection, Receiver, Sender, Session};
use fe2o3_amqp_types::messaging::{
    AmqpValue, ApplicationProperties, Body, Message, Properties, Source,
};
use fe2o3_amqp_types::primitives::{SimpleValue, Value};
use futures::StreamExt;
use ruststream::{
    Broker, ConnectedBroker, HeaderMap, IncomingMessage, OutgoingMessage, Publisher, RequestReply,
    Settle, Subscriber,
};
use ruststream_amqp::{
    AmqpAddress, AmqpBroker, AmqpPublisher, AmqpSubscriber, ConnectedAmqpBroker,
};
use tokio::time::{Instant, timeout};

use crate::live;

/// Requests the responder answers, each on a reply address of its own.
const REQUESTS: usize = 200;

/// The sender links the crate keeps open at most.
const MAX_LINKS: usize = 128;

/// How long one request or management query may wait for its answer.
const WAIT: Duration = Duration::from_secs(10);

async fn connect(url: &str, role: &str) -> ConnectedAmqpBroker {
    AmqpBroker::new(url)
        .container_id(format!("links-{role}-{}", std::process::id()))
        .connect()
        .await
        .expect("broker connects")
}

/// The destination of every producer the server holds, from Artemis' `listProducersInfoAsJSON`.
async fn producer_destinations(sender: &mut Sender, replies: &mut Receiver) -> Vec<String> {
    let reply_to = replies
        .source()
        .as_ref()
        .and_then(|source| source.address.clone())
        .expect("the broker names the reply address");
    let mut application = ApplicationProperties::default();
    for (key, value) in [
        ("_AMQ_ResourceName", "broker"),
        ("_AMQ_OperationName", "listProducersInfoAsJSON"),
    ] {
        application.insert(key.to_owned(), SimpleValue::String(value.to_owned()));
    }
    let query = Message::builder()
        .properties(Properties {
            reply_to: Some(reply_to),
            ..Properties::default()
        })
        .application_properties(application)
        .value("[]".to_owned())
        .build();
    sender.send(query).await.expect("the query is sent");
    let delivery = timeout(WAIT, replies.recv::<Body<Value>>())
        .await
        .expect("management answers in time")
        .expect("the answer arrives");
    replies
        .accept(&delivery)
        .await
        .expect("the answer is accepted");
    let Body::Value(AmqpValue(Value::String(body))) = delivery.into_message().body else {
        panic!("management answers with a string body");
    };
    // The answer is the operation's result wrapped in a JSON array, and the result is itself a
    // JSON document in a string.
    let wrapped: Vec<String> = serde_json::from_str(&body).expect("a wrapped result");
    let producers: Vec<serde_json::Value> =
        serde_json::from_str(&wrapped[0]).expect("a list of producers");
    producers
        .iter()
        .map(|producer| {
            producer["destination"]
                .as_str()
                .expect("a producer names its destination")
                .to_owned()
        })
        .collect()
}

/// Answers [`REQUESTS`] requests and returns the publisher with the reply addresses it used.
async fn answer(
    mut subscriber: AmqpSubscriber,
    answers: AmqpPublisher,
) -> (AmqpPublisher, HashSet<String>) {
    let mut stream = pin!(subscriber.stream());
    let mut reply_addresses = HashSet::new();
    for _ in 0..REQUESTS {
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
        reply_addresses.insert(reply_to);
    }
    (answers, reply_addresses)
}

/// How many sender links the server holds on `addresses`.
///
/// A link is closed behind the publish that evicted it, so the server is asked until it has seen
/// the closes, or for as long as they could reasonably take.
async fn links_held_on(url: &str, addresses: &HashSet<String>) -> usize {
    let mut connection = Connection::open("links-management", url)
        .await
        .expect("the management connection opens");
    let mut session = Session::begin(&mut connection)
        .await
        .expect("the management session begins");
    let mut sender = Sender::attach(&mut session, "links-query", "activemq.management")
        .await
        .expect("the management sender attaches");
    let mut replies = Receiver::builder()
        .name("links-answer")
        .source(Source::builder().dynamic(true).build())
        .attach(&mut session)
        .await
        .expect("the management receiver attaches");

    let deadline = Instant::now() + WAIT;
    let held = loop {
        let held = producer_destinations(&mut sender, &mut replies)
            .await
            .iter()
            .filter(|destination| addresses.contains(*destination))
            .count();
        if held <= MAX_LINKS || Instant::now() >= deadline {
            break held;
        }
    };

    sender.close().await.expect("the management sender closes");
    replies
        .close()
        .await
        .expect("the management receiver closes");
    session.end().await.expect("the management session ends");
    connection
        .close()
        .await
        .expect("the management connection closes");
    held
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_responder_does_not_keep_a_link_per_reply_address() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let requests = format!("links.requests.{}", std::process::id());
    let steady = format!("links.steady.{}", std::process::id());

    let responder = connect(&url, "responder").await;
    let subscriber = responder
        .subscribe_address(AmqpAddress::queue(&requests))
        .await
        .expect("subscription opens");
    let answers = responder.publisher();
    answers
        .publish(OutgoingMessage::new(&steady, b"before".as_slice()), None)
        .await
        .expect("the steady address takes a publish");
    let answering = tokio::spawn(answer(subscriber, answers));

    let requester = connect(&url, "requester").await;
    let publisher = requester.publisher();
    for _ in 0..REQUESTS {
        publisher
            .request(OutgoingMessage::new(&requests, b"ping".as_slice()), WAIT)
            .await
            .expect("the responder answers");
    }
    let (answers, reply_addresses) = answering.await.expect("the responder finishes");
    assert_eq!(
        reply_addresses.len(),
        REQUESTS,
        "a reply address per request"
    );

    let held = links_held_on(&url, &reply_addresses).await;
    println!("sender links held on reply addresses: {held}");
    assert!(
        (1..=MAX_LINKS).contains(&held),
        "the server holds {held} sender links on {REQUESTS} reply addresses"
    );

    // Its link was the least recently used one, so this publish attaches it again.
    answers
        .publish(OutgoingMessage::new(&steady, b"after".as_slice()), None)
        .await
        .expect("the steady address still takes a publish");

    requester.shutdown().await.expect("shutdown succeeds");
    responder.shutdown().await.expect("shutdown succeeds");
}
