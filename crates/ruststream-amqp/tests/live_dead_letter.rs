//! A dead letter to an address nobody has read yet, against real brokers.
//!
//! Artemis creates what a publish names, and by default as a topic with nobody on it, so the crate
//! makes such an address a queue before the dead letter is sent. These cases hold that, and what it
//! leaves as it was: topics, queues that exist, brokers that create nothing and accounts that may
//! not read.
//!
//! Start the stand with `just brokers-up`; `just test-brokers` sets the variables.

use std::fmt::{Debug, Write as _};
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use fe2o3_amqp::connection::ConnectionHandle;
use fe2o3_amqp::session::SessionHandle;
use fe2o3_amqp::{Connection, Receiver, Sender, Session};
use fe2o3_amqp_types::definitions::{Fields, SenderSettleMode};
use fe2o3_amqp_types::messaging::{ApplicationProperties, Body, Message, Properties, Source};
use fe2o3_amqp_types::primitives::{OrderedMap, Symbol, Value};
use futures::future::{join, join_all};
use futures::{FutureExt, Stream, StreamExt};
use ruststream::runtime::RunningApp;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutgoingMessage, RetryDeclaration, Settle, Subscribe,
    Subscriber,
};
use ruststream_amqp::prelude::*;
use ruststream_amqp::{AmqpMessage, AmqpPublisher, ConnectedAmqpBroker};
use serde::{Deserialize, Serialize};
use tokio::time::timeout;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata};

use crate::live;
use crate::proxy::Proxy;

const RECV_TIMEOUT: Duration = Duration::from_secs(10);
/// What a publish or a shutdown that nothing holds is well within.
const PROMPT: Duration = Duration::from_secs(3);
const RETRY_DELAY: Duration = Duration::from_millis(200);
/// The queues of the `RabbitMQ` cases, declared by the stand: that broker creates none on demand.
const RABBIT_SOURCE: &str = "/queues/dead.source";
const RABBIT_ATTEMPTS: &str = "/queues/dead.attempts";
const RABBIT_DEAD: &str = "/queues/dead.letters";

/// Names are per process, so a stand kept running hands no run the leftovers of another.
fn name(case: &str) -> String {
    format!("{case}.{}", std::process::id())
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Outgoing)]
struct Order {
    id: u64,
    /// Where each delivery of this order is reported.
    report: String,
}

fn order(id: u64, report: &str) -> Order {
    Order {
        id,
        report: report.to_owned(),
    }
}

/// Reports the delivery and asks for another, so the cap sends it to the dead-letter address.
async fn give_up(order: &Order, out: &impl Publisher) -> HandlerOutcome {
    if out
        .message(order)
        .to(order.report.as_str())
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::drop();
    }
    HandlerOutcome::retry_after(RETRY_DELAY)
}

#[subscriber(AmqpAddress::queue(name("dl.described.orders")))]
async fn described(order: &Order, Out(out): Out<impl Publisher>) -> HandlerOutcome {
    give_up(order, out).await
}

#[subscriber("dl.named.orders")]
async fn named(order: &Order, Out(out): Out<impl Publisher>) -> HandlerOutcome {
    give_up(order, out).await
}

#[subscriber(AmqpAddress::queue(name("dl.topic.orders")))]
async fn beside_a_topic(order: &Order, Out(out): Out<impl Publisher>) -> HandlerOutcome {
    give_up(order, out).await
}

#[subscriber(AmqpAddress::queue(name("dl.waiting.orders")))]
async fn beside_a_queue(order: &Order, Out(out): Out<impl Publisher>) -> HandlerOutcome {
    give_up(order, out).await
}

#[subscriber(AmqpAddress::queue(name("dl.reaped-queue.orders")))]
async fn beside_a_reaped_queue(order: &Order, Out(out): Out<impl Publisher>) -> HandlerOutcome {
    give_up(order, out).await
}

#[subscriber(AmqpAddress::queue(name("dl.reaped-address.orders")))]
async fn beside_a_reaped_address(order: &Order, Out(out): Out<impl Publisher>) -> HandlerOutcome {
    give_up(order, out).await
}

#[subscriber(AmqpAddress::queue(RABBIT_SOURCE))]
async fn on_rabbit(order: &Order, Out(out): Out<impl Publisher>) -> HandlerOutcome {
    give_up(order, out).await
}

async fn connect(url: &str) -> ConnectedAmqpBroker {
    AmqpBroker::new(url)
        .container_id(format!("dead-letter-watch-{}", std::process::id()))
        .connect()
        .await
        .expect("broker connects")
}

/// The next message of `stream`, decoded and accepted, with the broker's count of its
/// redeliveries.
async fn next<S>(stream: &mut S, what: &str) -> (Order, Option<u64>)
where
    S: Stream<Item = Result<AmqpMessage, AmqpError>> + Unpin,
{
    let message = timeout(RECV_TIMEOUT, stream.next())
        .await
        .unwrap_or_else(|_| panic!("{what} must arrive"))
        .unwrap_or_else(|| panic!("{what}: the stream closed"))
        .unwrap_or_else(|err| panic!("{what}: {err}"));
    let value = serde_json::from_slice(message.payload())
        .unwrap_or_else(|err| panic!("{what}: the payload does not decode: {err}"));
    let redelivered = message.redelivery_count();
    message.ack().await.expect("ack succeeds");
    (value, redelivered)
}

/// Sends `order` to the service's queue, waits for both deliveries the cap allows and stops the
/// service, which drains the delivery in flight: the dead letter is published by then.
// Only a test's own future awaits this.
#[allow(clippy::future_not_send)]
async fn spend<E: Debug>(
    watcher: &ConnectedAmqpBroker,
    service: impl Future<Output = Result<RunningApp, E>>,
    source: &str,
    order: Order,
) {
    let mut reports = watcher
        .subscribe_address(AmqpAddress::queue(&order.report))
        .await
        .expect("the report subscription opens");
    let app = service.await.expect("the service starts");
    watcher
        .publisher()
        .message(&order)
        .to(source)
        .publish()
        .await
        .expect("publish succeeds");
    let mut stream = pin!(reports.stream());
    for _ in 0..2 {
        assert_eq!(next(&mut stream, "an attempt").await.0, order);
    }
    app.shutdown().await.expect("the service shuts down");
}

/// What a queue reader that comes now finds first on `address`.
async fn first_on_queue(watcher: &ConnectedAmqpBroker, address: &str) -> Order {
    let mut letters = watcher
        .subscribe_address(AmqpAddress::queue(address))
        .await
        .expect("a queue subscription to the dead-letter address opens");
    next(&mut pin!(letters.stream()), "the spent delivery")
        .await
        .0
}

macro_rules! service {
    ($url:expr, $handler:ident, $dead:expr) => {
        RustStream::new(AppInfo::new("dead-letter", "0.1.0"))
            .with_broker(AmqpBroker::new($url.to_owned()), |b| {
                b.include($handler)
                    .max_attempts(nonzero!(2u32))
                    .dead_letter($dead)
                    .out(DefaultSlot, Publish)
            })
            .start()
    };
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_letter_to_a_new_address_is_kept() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let watcher = connect(&url).await;
    let dead = name("dl.described.dead");
    let letter = order(1, &name("dl.described.attempts"));
    spend(
        &watcher,
        service!(url.as_str(), described, dead.clone()),
        &name("dl.described.orders"),
        letter.clone(),
    )
    .await;
    assert_eq!(first_on_queue(&watcher, &dead).await, letter);
    watcher.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_letter_of_a_bare_name_is_kept() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let watcher = connect(&url).await;
    let dead = name("dl.named.dead");
    let letter = order(2, &name("dl.named.attempts"));
    spend(
        &watcher,
        service!(url.as_str(), named, dead.clone()),
        "dl.named.orders",
        letter.clone(),
    )
    .await;
    assert_eq!(first_on_queue(&watcher, &dead).await, letter);
    watcher.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_letter_reaches_a_topic_and_leaves_it_a_topic() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let watcher = connect(&url).await;
    let dead = name("dl.topic.dead");
    let letter = order(3, &name("dl.topic.attempts"));
    let mut listener = watcher
        .subscribe_address(AmqpAddress::topic(&dead))
        .await
        .expect("the topic subscription opens");
    spend(
        &watcher,
        service!(url.as_str(), beside_a_topic, dead.clone()),
        &name("dl.topic.orders"),
        letter.clone(),
    )
    .await;
    assert_eq!(
        next(&mut pin!(listener.stream()), "the letter on the topic")
            .await
            .0,
        letter
    );
    let refused = watcher
        .subscribe_address(AmqpAddress::queue(&dead))
        .await
        .map(drop)
        .expect_err("the address takes no queue reader");
    assert!(
        format!("{refused:?}").contains("not configured for queue support"),
        "{refused:?}"
    );
    watcher.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_waiting_on_the_dead_letter_queue_is_left_untouched() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let watcher = connect(&url).await;
    let dead = name("dl.waiting.dead");
    let letter = order(5, &name("dl.waiting.attempts"));
    let waiting = order(4, "nowhere");
    drop(
        watcher
            .subscribe_address(AmqpAddress::queue(&dead))
            .await
            .expect("the queue is made"),
    );
    watcher
        .publisher()
        .message(&waiting)
        .to(dead.as_str())
        .publish()
        .await
        .expect("publish succeeds");

    spend(
        &watcher,
        service!(url.as_str(), beside_a_queue, dead.clone()),
        &name("dl.waiting.orders"),
        letter.clone(),
    )
    .await;

    let mut letters = watcher
        .subscribe_address(AmqpAddress::queue(&dead))
        .await
        .expect("the queue subscription opens");
    let mut stream = pin!(letters.stream());
    let (first, redelivered) = next(&mut stream, "the waiting message").await;
    assert_eq!(first, waiting);
    assert_eq!(redelivered.unwrap_or(0), 0, "nothing took it before");
    assert_eq!(next(&mut stream, "the spent delivery").await.0, letter);
    watcher.shutdown().await.expect("shutdown succeeds");
}

/// The ask takes nothing off the queue, not even to give it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn asking_for_the_queue_is_handed_no_message() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let dead = name("dl.untaken.dead");
    let direct = connect(&url).await;
    drop(
        direct
            .subscribe_address(AmqpAddress::queue(&dead))
            .await
            .expect("the queue is made"),
    );
    send(&direct.publisher(), &dead)
        .await
        .expect("a message waits");

    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url()).await;
    declare(&connected, &dead);
    send(&connected.publisher(), &dead)
        .await
        .expect("publish succeeds");
    assert_eq!(proxy.broker_transfers(), 0);
    connected.shutdown().await.expect("shutdown succeeds");
    direct.shutdown().await.expect("shutdown succeeds");
}

// Only a test's own future awaits this.
#[allow(clippy::future_not_send)]
async fn kept_on_rabbit(url: String) {
    let watcher = connect(&url).await;
    let letter = order(6, RABBIT_ATTEMPTS);
    spend(
        &watcher,
        service!(url.as_str(), on_rabbit, RABBIT_DEAD),
        RABBIT_SOURCE,
        letter.clone(),
    )
    .await;
    assert_eq!(first_on_queue(&watcher, RABBIT_DEAD).await, letter);
    watcher.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_letter_to_an_existing_queue_is_kept_on_rabbitmq_4_4() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_URL") {
        kept_on_rabbit(url).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_letter_to_an_existing_queue_is_kept_on_rabbitmq_4_1() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_41_URL") {
        kept_on_rabbit(url).await;
    }
}

/// Registers `dead` as a dead-letter name, the way a mount with `dead_letter(..)` does.
fn declare(connected: &ConnectedAmqpBroker, dead: &str) {
    connected
        .declare_retry(
            &name("dl.declared.orders"),
            &RetryDeclaration::new().with_dead_letter(dead.to_owned()),
        )
        .expect("the declaration is taken");
}

async fn send(publisher: &AmqpPublisher, address: &str) -> Result<(), AmqpError> {
    publisher
        .publish(OutgoingMessage::new(address, b"letter".as_slice()), None)
        .await
        .map_err(|failed| failed.into_parts().0)
}

async fn refused_on_rabbit(url: String) {
    let connected = connect(&url).await;
    let missing = format!("/queues/{}", name("dl.missing"));
    declare(&connected, &missing);
    let publisher = connected.publisher();
    // Attached ahead of the refusal: a link attached right after one may get the number the client
    // is still detaching (fault 1 in powersemmi/ruststream#906), which is not what is tested here.
    send(&publisher, RABBIT_DEAD)
        .await
        .expect("publish succeeds");
    let refused = send(&publisher, &missing)
        .await
        .expect_err("the broker has no such queue");
    assert!(
        refused.to_string().contains("no queue 'dl.missing."),
        "{refused}"
    );
    send(&publisher, RABBIT_DEAD)
        .await
        .expect("a later publish to another address goes through");
    let mut letters = connected
        .subscribe_address(AmqpAddress::queue(RABBIT_DEAD))
        .await
        .expect("the queue subscription opens");
    {
        let mut stream = pin!(letters.stream());
        for _ in 0..2 {
            let arrived = timeout(RECV_TIMEOUT, stream.next())
                .await
                .expect("the letter must arrive")
                .expect("the stream is open")
                .expect("the delivery is read");
            arrived.ack().await.expect("ack succeeds");
        }
    }
    connected.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_dead_letter_queue_fails_as_any_missing_queue_on_rabbitmq_4_4() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_URL") {
        refused_on_rabbit(url).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_dead_letter_queue_fails_as_any_missing_queue_on_rabbitmq_4_1() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_41_URL") {
        refused_on_rabbit(url).await;
    }
}

/// Creates a queue on `RabbitMQ`, over its management on `AMQP`, so each case has a fresh one.
async fn declare_rabbit_queue(url: &str, queue: &str, auto_delete: bool, single_active: bool) {
    let mut paired = Fields::default();
    paired.insert(Symbol::from("paired"), Value::Bool(true));
    let proxy = Proxy::start(url).await;
    let mut connection = Connection::open(name("dead-letter-declaring"), proxy.url().as_str())
        .await
        .expect("the management connects");
    let mut session = Session::begin(&mut connection)
        .await
        .expect("a session begins");
    let mut requests = Sender::builder()
        .name("paired.s")
        .target("/management")
        .sender_settle_mode(SenderSettleMode::Settled)
        .properties(paired.clone())
        .attach(&mut session)
        .await
        .expect("the requests' link attaches");
    let mut answers = Receiver::builder()
        .name("paired.r")
        .source("/management")
        .properties(paired)
        .attach(&mut session)
        .await
        .expect("the answers' link attaches");
    let mut arguments = OrderedMap::new();
    if single_active {
        arguments.insert(
            Value::String("x-single-active-consumer".to_owned()),
            Value::Bool(true),
        );
    }
    let mut body = OrderedMap::new();
    for (key, value) in [
        ("durable", Value::Bool(true)),
        ("auto_delete", Value::Bool(auto_delete)),
        ("arguments", Value::Map(arguments)),
    ] {
        body.insert(Value::String(key.to_owned()), value);
    }
    let request = Message::builder()
        .properties(
            Properties::builder()
                .message_id(queue.to_owned())
                .to(format!("/queues/{queue}"))
                .subject("PUT".to_owned())
                .reply_to("$me".to_owned())
                .build(),
        )
        .value(Value::Map(body))
        .build();
    drop(requests.send(request).await.expect("the request is sent"));
    let answer = timeout(RECV_TIMEOUT, answers.recv::<Body<Value>>())
        .await
        .expect("the management answers")
        .expect("the answer is read");
    answers
        .accept(&answer)
        .await
        .expect("the answer is accepted");
    let status = answer
        .message()
        .properties
        .as_ref()
        .and_then(|properties| properties.subject.clone());
    assert_eq!(status.as_deref(), Some("201"), "{:?}", answer.body());
    requests.close().await.expect("the requests' link closes");
    answers.close().await.expect("the answers' link closes");
    session.end().await.expect("the session ends");
    connection.close().await.expect("the connection closes");
}

/// A queue the broker removes with its last reader, never read yet, and one letter waiting in it:
/// a dead letter to it under the address `prefix` gives joins that letter, and both stay.
async fn kept_in_an_unread_auto_delete_queue(url: String, case: &str, prefix: &str) {
    let queue = name(&format!("dl.unread.{case}"));
    declare_rabbit_queue(&url, &queue, true, false).await;
    let existing = format!("/queues/{queue}");
    // Over a connection of its own: a link already attached to the address asks for nothing.
    let sending = connect(&url).await;
    send(&sending.publisher(), &existing)
        .await
        .expect("a letter waits");
    sending.shutdown().await.expect("shutdown succeeds");
    let connected = connect(&url).await;
    let dead = format!("{prefix}{queue}");
    declare(&connected, &dead);
    send(&connected.publisher(), &dead)
        .await
        .expect("the dead letter is taken");
    let mut letters = connected
        .subscribe_address(AmqpAddress::queue(&existing))
        .await
        .expect("the queue is still there");
    {
        let mut stream = pin!(letters.stream());
        for _ in 0..2 {
            let arrived = timeout(RECV_TIMEOUT, stream.next())
                .await
                .expect("both letters must arrive")
                .expect("the stream is open")
                .expect("the delivery is read");
            arrived.ack().await.expect("ack succeeds");
        }
    }
    connected.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unread_queue_keeps_its_letters_at_the_queue_address_on_rabbitmq_4_1() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_41_URL") {
        kept_in_an_unread_auto_delete_queue(url, "queue", "/queue/").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unread_queue_keeps_its_letters_at_the_amq_queue_address_on_rabbitmq_4_1() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_41_URL") {
        kept_in_an_unread_auto_delete_queue(url, "amq", "/amq/queue/").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unread_queue_keeps_its_letters_at_its_bare_name_on_rabbitmq_4_1() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_41_URL") {
        kept_in_an_unread_auto_delete_queue(url, "bare", "").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unread_queue_keeps_its_letters_at_the_queues_address_on_rabbitmq_4_1() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_41_URL") {
        kept_in_an_unread_auto_delete_queue(url, "queues", "/queues/").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unread_queue_keeps_its_letters_at_the_queues_address_on_rabbitmq_4_4() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_URL") {
        kept_in_an_unread_auto_delete_queue(url, "queues", "/queues/").await;
    }
}

/// The receiver that asks is the first one on the queue, so a queue that gives its letters to one
/// reader at a time would starve every other while it stayed. The broker's answer to the ask is
/// held back, so the reader comes while that receiver would still be attached.
async fn a_reader_is_not_starved_by_the_ask(url: String) {
    let queue = name("dl.single");
    declare_rabbit_queue(&url, &queue, false, true).await;
    let dead = format!("/queues/{queue}");
    let proxy = Proxy::start(&url).await;
    let asking = connect(&proxy.url()).await;
    declare(&asking, &dead);
    proxy.hold_next_attach();
    proxy.hold_next_end();
    let letter = tokio::spawn({
        let (publisher, dead) = (asking.publisher(), dead.clone());
        async move { send(&publisher, &dead).await }
    });
    timeout(PROMPT, proxy.answer_held())
        .await
        .expect("the broker answers the ask");
    let reading = connect(&url).await;
    let mut letters = reading
        .subscribe_address(AmqpAddress::queue(&dead))
        .await
        .expect("the queue subscription opens");
    let sending = connect(&url).await;
    send(&sending.publisher(), &dead)
        .await
        .expect("publish succeeds");
    {
        let mut stream = pin!(letters.stream());
        // Well within the time the ask waits for its answer, after which its receiver may leave.
        let arrived = timeout(PROMPT, stream.next())
            .await
            .expect("the reader is given the letter")
            .expect("the stream is open")
            .expect("the delivery is read");
        assert_eq!(arrived.payload(), b"letter");
        arrived.ack().await.expect("ack succeeds");
    }
    letter.abort();
    proxy.cut();
    sending.shutdown().await.expect("shutdown succeeds");
    reading.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_active_reader_is_not_starved_on_rabbitmq_4_1() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_41_URL") {
        a_reader_is_not_starved_by_the_ask(url).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_active_reader_is_not_starved_on_rabbitmq_4_4() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_URL") {
        a_reader_is_not_starved_by_the_ask(url).await;
    }
}

/// The ask of a broker that refuses it is an ordinary thing: nothing is warned about.
async fn refused_ask_is_quiet(url: String) {
    let queue = name("dl.quiet");
    declare_rabbit_queue(&url, &queue, false, false).await;
    let dead = format!("/queues/{queue}");
    let connected = connect(&url).await;
    declare(&connected, &dead);
    let warnings = Warnings::default();
    {
        let _set = tracing::subscriber::set_default(warnings.clone());
        send(&connected.publisher(), &dead)
            .await
            .expect("the dead letter is taken");
    }
    assert!(warnings.lines().is_empty(), "{:?}", warnings.lines());
    let refusals: Vec<String> = warnings
        .debugs()
        .into_iter()
        .filter(|line| line.contains("no queue was made for dead letters"))
        .collect();
    assert_eq!(refusals.len(), 1, "{:?}", warnings.debugs());
    assert!(refusals[0].contains(&dead), "{refusals:?}");
    assert!(refusals[0].contains("rcv-settle-mode"), "{refusals:?}");
    connected.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test]
async fn a_refused_ask_is_not_warned_about_on_rabbitmq_4_1() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_41_URL") {
        refused_ask_is_quiet(url).await;
    }
}

#[tokio::test]
async fn a_refused_ask_is_not_warned_about_on_rabbitmq_4_4() {
    if let Some(url) = live::url("AMQP_TEST_RABBITMQ_URL") {
        refused_ask_is_quiet(url).await;
    }
}

/// A topic nobody is bound to keeps nothing, and the publish says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_letter_to_an_unbound_topic_is_not_taken_on_rabbitmq_4_1() {
    let Some(url) = live::url("AMQP_TEST_RABBITMQ_41_URL") else {
        return;
    };
    let connected = connect(&url).await;
    let dead = format!("/topic/{}", name("dl.unbound"));
    declare(&connected, &dead);
    let refused = send(&connected.publisher(), &dead)
        .await
        .expect_err("the broker keeps the letter nowhere");
    assert!(format!("{refused:?}").contains("Released"), "{refused:?}");
    connected.shutdown().await.expect("shutdown succeeds");
}

/// The stand creates nothing under `closed.`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_letter_to_an_address_the_broker_will_not_create_is_refused() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let connected = connect(&url).await;
    let dead = name("closed.dead");
    declare(&connected, &dead);
    let refused = send(&connected.publisher(), &dead)
        .await
        .expect_err("the broker has no such address");
    assert!(refused.is_address_not_found(), "{refused}");
    connected.shutdown().await.expect("shutdown succeeds");
}

/// The broker's management, asked over `AMQP` with the raw client: its answers are lists, which a
/// payload of this crate does not carry.
struct Management {
    connection: ConnectionHandle<()>,
    session: SessionHandle<()>,
    requests: Sender,
    answers: Receiver,
    answer_to: String,
}

impl Management {
    async fn open(url: &str) -> Self {
        let mut connection = Connection::open(name("dead-letter-management"), url)
            .await
            .expect("the management connects");
        let mut session = Session::begin(&mut connection)
            .await
            .expect("a session begins");
        let mut source = Source::builder().build();
        source.dynamic = true;
        let answers = Receiver::builder()
            .name("management-answers")
            .source(source)
            .attach(&mut session)
            .await
            .expect("the answers' link attaches");
        let answer_to = answers
            .source()
            .as_ref()
            .and_then(|source| source.address.clone())
            .expect("the broker names the node");
        let requests = Sender::attach(&mut session, "management-requests", "activemq.management")
            .await
            .expect("the requests' link attaches");
        Self {
            connection,
            session,
            requests,
            answers,
            answer_to,
        }
    }

    /// What the broker reports as `attribute` of `resource`, as the body it answers with.
    async fn read(&mut self, resource: &str, attribute: &str) -> String {
        let request = Message::builder()
            .properties(
                Properties::builder()
                    .reply_to(self.answer_to.clone())
                    .build(),
            )
            .application_properties(
                ApplicationProperties::builder()
                    .insert("_AMQ_ResourceName", resource)
                    .insert("_AMQ_Attribute", attribute)
                    .build(),
            )
            .value(Value::Null)
            .build();
        self.requests
            .send(request)
            .await
            .expect("the request is sent");
        let answer = timeout(RECV_TIMEOUT, self.answers.recv::<Body<Value>>())
            .await
            .expect("the management answers")
            .expect("the answer is read");
        self.answers
            .accept(&answer)
            .await
            .expect("the answer is accepted");
        format!("{:?}", answer.body())
    }

    /// Waits until the broker's answer satisfies `removed`, and returns it.
    async fn until(
        &mut self,
        resource: &str,
        attribute: &str,
        removed: impl Fn(&str) -> bool + Send + Sync,
    ) -> String {
        let mut last = String::new();
        timeout(RECV_TIMEOUT, async {
            loop {
                last = self.read(resource, attribute).await;
                if removed(&last) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the broker removes it, last answer: {last}"));
        last
    }

    async fn close(mut self) {
        drop(self.requests);
        drop(self.answers);
        self.session.end().await.expect("the session ends");
        self.connection
            .close()
            .await
            .expect("the connection closes");
    }
}

/// What the broker's settings let it remove.
#[derive(Clone, Copy)]
enum Gone {
    Queue,
    Address,
}

/// One letter is read and its queue removed by the broker, then another leaves through the sender
/// link the first one attached.
// Only a test's own future awaits this.
#[allow(clippy::future_not_send)]
async fn after_the_broker_removed_it<E: Debug>(
    url: &str,
    proxy: &Proxy,
    case: &str,
    service: impl Future<Output = Result<RunningApp, E>>,
    gone: Gone,
) {
    let watcher = connect(url).await;
    let mut management = Management::open(url).await;
    let dead = name(&format!("reaped.{case}.dead"));
    let resource = format!("address.{dead}");
    let source = name(&format!("dl.reaped-{case}.orders"));
    let report = name(&format!("dl.reaped-{case}.attempts"));
    let mut reports = watcher
        .subscribe_address(AmqpAddress::queue(&report))
        .await
        .expect("the report subscription opens");
    let app = service.await.expect("the service starts");
    let mut attempts = pin!(reports.stream());

    let mut links = (0, 0);
    for id in [8, 9] {
        let letter = order(id, &report);
        watcher
            .publisher()
            .message(&letter)
            .to(source.as_str())
            .publish()
            .await
            .expect("publish succeeds");
        for _ in 0..2 {
            assert_eq!(next(&mut attempts, "an attempt").await.0, letter);
        }
        if id == 8 {
            assert_eq!(first_on_queue(&watcher, &dead).await, letter);
            links = (proxy.senders_attached(), proxy.receivers_attached());
            match gone {
                Gone::Queue => {
                    let queues = management
                        .until(&resource, "queueNames", |queues| !queues.contains(&dead))
                        .await;
                    println!("{case}: queue removed, queueNames now: {queues}");
                }
                Gone::Address => {
                    management
                        .until("broker", "addressNames", |names| !names.contains(&dead))
                        .await;
                    println!("{case}: address removed");
                }
            }
        }
    }
    // Drains the delivery in flight, so the second letter is published before anyone reads: a
    // reader attached first would make the queue again and hide a lost letter.
    app.shutdown().await.expect("the service shuts down");
    assert_eq!(
        (proxy.senders_attached(), proxy.receivers_attached()),
        links,
        "the second letter left through the link the first one attached, with no second ask",
    );
    println!(
        "{case}: after the second letter, queueNames {} routingTypes {}",
        management.read(&resource, "queueNames").await,
        management.read(&resource, "routingTypes").await,
    );
    assert_eq!(first_on_queue(&watcher, &dead).await, order(9, &report));
    management.close().await;
    watcher.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_letter_after_the_broker_removed_the_queue_is_kept() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let dead = name("reaped.queue.dead");
    // The service alone is behind the proxy, which counts the links it attaches.
    let proxy = Proxy::start(&url).await;
    after_the_broker_removed_it(
        &url,
        &proxy,
        "queue",
        service!(proxy.url().as_str(), beside_a_reaped_queue, dead.clone()),
        Gone::Queue,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_letter_after_the_broker_removed_the_address_is_kept() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let dead = name("reaped.address.dead");
    // The service alone is behind the proxy, which counts the links it attaches.
    let proxy = Proxy::start(&url).await;
    after_the_broker_removed_it(
        &url,
        &proxy,
        "address",
        service!(proxy.url().as_str(), beside_a_reaped_address, dead.clone()),
        Gone::Address,
    )
    .await;
}

/// What the crate warned about, and what it noted at debug.
#[derive(Debug, Clone, Default)]
pub(crate) struct Warnings {
    warned: Arc<Mutex<Vec<String>>>,
    noted: Arc<Mutex<Vec<String>>>,
}

impl Warnings {
    pub(crate) fn lines(&self) -> Vec<String> {
        Self::read(&self.warned)
    }

    fn debugs(&self) -> Vec<String> {
        Self::read(&self.noted)
    }

    fn read(lines: &Mutex<Vec<String>>) -> Vec<String> {
        lines.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }
}

struct Line<'a>(&'a mut String);

impl Visit for Line<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() == Level::WARN
            || *metadata.level() == Level::DEBUG && metadata.target().starts_with("ruststream_amqp")
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        if !self.enabled(event.metadata()) {
            return;
        }
        let lines = if *event.metadata().level() == Level::WARN {
            &self.warned
        } else {
            &self.noted
        };
        let mut line = format!("target={} ", event.metadata().target());
        event.record(&mut Line(&mut line));
        lines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(line);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// Publishes two dead letters under `prefix`, whose permissions the stand restricts, and returns
/// what was warned about.
async fn warnings_of_two_letters(url: &str, prefix: &str) -> (String, Vec<String>) {
    let connected = connect(url).await;
    let dead = name(prefix);
    declare(&connected, &dead);
    let publisher = connected.publisher();
    let warnings = Warnings::default();
    {
        let _set = tracing::subscriber::set_default(warnings.clone());
        send(&publisher, &dead)
            .await
            .expect("the dead letter is taken as before");
        send(&publisher, &dead)
            .await
            .expect("later publishes go on");
    }
    connected.shutdown().await.expect("shutdown succeeds");
    (dead, warnings.lines())
}

/// The stand's user may send and create under `writeonly.`, and may not read.
#[tokio::test]
async fn an_account_that_may_not_read_still_sends_and_is_warned_once() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let (dead, warnings) = warnings_of_two_letters(&url, "writeonly.dead").await;
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains(&dead), "{warnings:?}");
    assert!(warnings[0].contains("may be lost"), "{warnings:?}");
}

/// The subscriptions have taken every session the connection may have, so none is left to ask on.
/// The letter goes out as before, to an address the broker makes a topic, and nothing keeps it.
#[tokio::test]
async fn a_letter_whose_queue_could_not_be_asked_for_is_warned_about() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let connected = connect(&url).await;
    let source = name("dl.sessions.orders");
    let mut subscriptions = Vec::new();
    while let Ok(subscription) = connected
        .subscribe_address(AmqpAddress::queue(&source))
        .await
    {
        subscriptions.push(subscription);
        assert!(subscriptions.len() < 1000, "the sessions run out");
    }
    let dead = name("dl.sessions.dead");
    declare(&connected, &dead);
    let warnings = Warnings::default();
    {
        let _set = tracing::subscriber::set_default(warnings.clone());
        send(&connected.publisher(), &dead)
            .await
            .expect("the dead letter is taken");
    }
    let warnings = warnings.lines();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains(&dead), "{warnings:?}");
    assert!(warnings[0].contains("may be lost"), "{warnings:?}");
    drop(subscriptions);
    connected.shutdown().await.expect("shutdown succeeds");
}

/// The broker answers everything but the ask. The letter goes out once the wait is over.
#[tokio::test]
async fn a_letter_whose_ask_was_not_answered_is_warned_about() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url()).await;
    let dead = name("dl.silent.dead");
    declare(&connected, &dead);
    let warnings = Warnings::default();
    {
        let _set = tracing::subscriber::set_default(warnings.clone());
        proxy.hold_next_attach();
        timeout(RECV_TIMEOUT, send(&connected.publisher(), &dead))
            .await
            .expect("the wait for the answer ends")
            .expect("the dead letter is taken");
    }
    let warnings = warnings.lines();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains(&dead), "{warnings:?}");
    assert!(warnings[0].contains("may be lost"), "{warnings:?}");
    connected.shutdown().await.expect("shutdown succeeds");
}

/// The stand's user may send and create addresses under `noqueue.`, and may create no queue: the
/// address is left taking queue readers only, and a letter nothing can keep is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_account_that_may_not_create_queues_is_told_its_letter_is_not_kept() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let connected = connect(&url).await;
    let dead = name("noqueue.dead");
    declare(&connected, &dead);
    let publisher = connected.publisher();
    let other = name("dl.after.noqueue");
    // Attached ahead of the refusals, for the reason `refused_on_rabbit` gives.
    send(&publisher, &other).await.expect("publish succeeds");
    for _ in 0..2 {
        let refused = send(&publisher, &dead)
            .await
            .expect_err("the broker keeps the letter nowhere");
        assert!(
            format!("{refused:?}").contains("CREATE_DURABLE_QUEUE"),
            "{refused:?}"
        );
    }
    send(&publisher, &other)
        .await
        .expect("a later publish to another address goes through");
    connected.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_dead_letter_address_is_asked_for_as_a_queue_and_only_once() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url()).await;
    let publisher = connected.publisher();
    send(&publisher, &name("dl.plain"))
        .await
        .expect("publish succeeds");
    assert_eq!(proxy.receivers_attached(), 0);
    let dead = name("dl.once");
    declare(&connected, &dead);
    for _ in 0..3 {
        send(&publisher, &dead).await.expect("publish succeeds");
    }
    assert_eq!(proxy.receivers_attached(), 1);
    connected.shutdown().await.expect("shutdown succeeds");
}

/// Letters that meet before the link is there share one ask, and go out as they were started.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn letters_started_together_ask_once_and_arrive_in_order() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url()).await;
    let dead = name("dl.together");
    declare(&connected, &dead);
    let publisher = connected.publisher();
    let bodies: Vec<String> = (0..100).map(|n| n.to_string()).collect();
    let letters =
        join_all(bodies.iter().map(|body| {
            publisher.publish(OutgoingMessage::new(dead.as_str(), body.as_bytes()), None)
        }));
    for outcome in timeout(RECV_TIMEOUT, letters)
        .await
        .expect("the publishes end")
    {
        outcome
            .map_err(|failed| failed.into_parts().0)
            .expect("publish succeeds");
    }
    assert_eq!(proxy.receivers_attached(), 1);

    let mut reader = connected
        .subscribe_address(AmqpAddress::queue(&dead))
        .await
        .expect("the queue subscription opens");
    let mut arrived = Vec::new();
    {
        let mut stream = pin!(reader.stream());
        while arrived.len() < bodies.len() {
            let message = timeout(RECV_TIMEOUT, stream.next())
                .await
                .expect("every letter must arrive")
                .expect("the stream is open")
                .expect("the delivery is read");
            arrived.push(String::from_utf8_lossy(message.payload()).into_owned());
            message.ack().await.expect("ack succeeds");
        }
    }
    assert_eq!(arrived, bodies);
    drop(reader);
    connected.shutdown().await.expect("shutdown succeeds");
}

/// The link is there once the first letter is out, and the second still waits for its turn: a third
/// goes behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_letter_does_not_overtake_one_that_waits_for_its_turn() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let connected = connect(&url).await;
    let dead = name("dl.overtaken");
    declare(&connected, &dead);
    let publisher = connected.publisher();
    let letter = |body: &'static str| {
        let sent = publisher.publish(OutgoingMessage::new(dead.as_str(), body.as_bytes()), None);
        sent.map(|sent| sent.map_err(|failed| failed.into_parts().0))
    };
    {
        let mut first = pin!(letter("first"));
        let mut second = pin!(letter("second"));
        assert!((&mut first).now_or_never().is_none());
        assert!((&mut second).now_or_never().is_none());
        first.await.expect("publish succeeds");
        // The third is polled ahead of the second.
        let (third, second) = timeout(RECV_TIMEOUT, join(letter("third"), second))
            .await
            .expect("the publishes end");
        second.expect("publish succeeds");
        third.expect("publish succeeds");
    }

    let mut reader = connected
        .subscribe_address(AmqpAddress::queue(&dead))
        .await
        .expect("the queue subscription opens");
    {
        let mut stream = pin!(reader.stream());
        for expected in ["first", "second", "third"] {
            let message = timeout(RECV_TIMEOUT, stream.next())
                .await
                .expect("every letter must arrive")
                .expect("the stream is open")
                .expect("the delivery is read");
            assert_eq!(message.payload(), expected.as_bytes());
            message.ack().await.expect("ack succeeds");
        }
    }
    drop(reader);
    connected.shutdown().await.expect("shutdown succeeds");
}

/// The broker never answers the attach that asks for the queue: publishes elsewhere go on, and a
/// shutdown ends in time with nothing to report.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_ask_holds_no_other_publish_and_no_shutdown() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = Proxy::start(&url).await;
    let connected = connect(&proxy.url()).await;
    let publisher = connected.publisher();
    let other = name("dl.other");
    send(&publisher, &other).await.expect("publish succeeds");
    let dead = name("dl.unanswered");
    declare(&connected, &dead);

    proxy.withhold_attaches();
    let letter = tokio::spawn({
        let (publisher, dead) = (publisher.clone(), dead.clone());
        async move { send(&publisher, &dead).await }
    });
    timeout(PROMPT, async {
        while proxy.receivers_attached() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the queue is asked for");
    timeout(PROMPT, send(&publisher, &other))
        .await
        .expect("a publish elsewhere is not held")
        .expect("publish succeeds");

    timeout(PROMPT, connected.shutdown())
        .await
        .expect("shutdown returns in time")
        .expect("shutdown succeeds");
    timeout(PROMPT, letter)
        .await
        .expect("the publish ends")
        .expect("the publish does not panic")
        .expect_err("the connection is gone");
}
