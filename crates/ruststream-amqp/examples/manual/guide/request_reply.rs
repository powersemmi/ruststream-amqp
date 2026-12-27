//! The service of the Request-reply guide, written without the macros.
//!
//! ```text
//! docker compose up -d
//! cargo run --example manual_guide_request_reply --features testing -- run
//! ```

use std::error::Error;
use std::future::ready;
use std::iter;
use std::process::ExitCode;
use std::time::Duration;

use ruststream::OutgoingMessage;
use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use ruststream_amqp::prelude::*;
use serde::{Deserialize, Serialize};

#[cfg(test)]
#[path = "../../../tests/live/mod.rs"]
mod live;

// --8<-- [start:responder]
/// What the orders service asks the pricing service.
#[derive(Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Ask {
    sku: String,
}

/// The pricing service's answer, sent to the reply address of the request.
#[derive(Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Price {
    sku: String,
    cents: u64,
}

impl OutgoingDestination for Price {
    type Form = CallerName;
}

impl MessageHeaders for Price {
    type Contract = NoHeaders;
}

impl MessageInfo for Price {
    const NAME: &'static str = "Price";
}

/// The catalogue the pricing service answers from.
fn price_of(sku: &str) -> Option<u64> {
    match sku {
        "book" => Some(1250),
        "pen" => Some(150),
        _ => None,
    }
}

struct Answers;

impl OutSlot for Answers {
    const NAME: &'static str = "Answers";
    type Destination = Reads;
}

impl PublishedThrough<Answers> for Price {}

struct Quote;

impl<Sent> Handle<Ask, (), Outs<(Sent,)>, AmqpContext> for Quote
where
    Sent: OutEntry<Answers, Wire: Publisher<Options = AmqpPublishOptions>>,
{
    async fn handle(
        &self,
        ask: &Ask,
        outs: &Outs<(Sent,)>,
        ctx: &mut Context<'_, AmqpContext>,
    ) -> Result<(), HandlerOutcome> {
        let Some(reply_to) = ctx.headers().reply_to().map(str::to_owned) else {
            tracing::warn!(ask.sku, "a question without a reply address dropped");
            return Err(HandlerOutcome::drop());
        };
        let Some(cents) = price_of(&ask.sku) else {
            tracing::info!(ask.sku, "no price for the item, no answer");
            return Err(HandlerOutcome::drop());
        };
        // The requester matches the answer to its question by the correlation id, in the type
        // it wrote the id in.
        let correlation = ctx.context(ReplyCorrelation).cloned();
        let price = Price {
            sku: ask.sku.clone(),
            cents,
        };
        let sent = outs
            .get(Answers)
            .message(&price)
            .to(reply_to)
            .correlation_id(correlation)
            .publish()
            .await;
        match sent {
            Ok(()) => Ok(()),
            // The requester has gone and its reply address with it: sending again meets the same
            // answer.
            Err(err) if reply_address_is_gone(&err) => Err(HandlerOutcome::drop()),
            Err(_) => Err(HandlerOutcome::retry()),
        }
    }
}

/// Whether the broker has no such address as the reply was sent to.
fn reply_address_is_gone(err: &(dyn Error + 'static)) -> bool {
    iter::successors(Some(err), |err| (*err).source()).any(|err| {
        err.downcast_ref()
            .is_some_and(AmqpError::is_address_not_found)
    })
}
// --8<-- [end:responder]

// --8<-- [start:requester]
/// How long the orders service waits for a price.
const PRICING_TIMEOUT: Duration = Duration::from_secs(2);

/// How long an order waits before it asks for its price again.
const RETRY_DELAY: Duration = Duration::from_secs(30);

#[derive(Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Order {
    id: u64,
    sku: String,
}

impl OutgoingDestination for Order {
    type Form = FixedName;

    const DESTINATION: &'static str = "orders";
}

impl MessageHeaders for Order {
    type Contract = NoHeaders;
}

impl MessageInfo for Order {
    const NAME: &'static str = "Order";
}

#[derive(Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Priced {
    order: u64,
    cents: u64,
}

impl OutgoingDestination for Priced {
    type Form = FixedName;

    const DESTINATION: &'static str = "orders.priced";
}

impl MessageHeaders for Priced {
    type Contract = NoHeaders;
}

impl MessageInfo for Priced {
    const NAME: &'static str = "Priced";
}

struct Pricing;

impl OutSlot for Pricing {
    const NAME: &'static str = "Pricing";
    type Destination = Reads;
}

struct PriceOrder;

impl<Asks> Handle<Order, Priced, Outs<(Asks,)>> for PriceOrder
where
    Asks: OutEntry<Pricing, Wire: RequestReply>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(Asks,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<Priced, HandlerOutcome> {
        let Ok(ask) = serde_json::to_vec(&Ask {
            sku: order.sku.clone(),
        }) else {
            return Err(HandlerOutcome::drop());
        };
        let request = OutgoingMessage::new("prices.quote", ask.as_slice());
        let reply = match outs.get(Pricing).request(request, PRICING_TIMEOUT).await {
            Ok(reply) => reply,
            Err(err) => {
                tracing::warn!(order.id, %err, "no price, the order asks again later");
                return Err(HandlerOutcome::retry_after(RETRY_DELAY));
            }
        };
        let Ok(price) = serde_json::from_slice::<Price>(reply.payload()) else {
            return Err(HandlerOutcome::drop());
        };
        tracing::info!(order.id, price.cents, "order priced");
        Ok(Priced {
            order: order.id,
            cents: price.cents,
        })
    }
}

/// Shows the operator the orders that ran out of attempts.
struct OnDeadLetter;

impl Handle<Order> for OnDeadLetter {
    fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        tracing::error!(order.id, order.sku, "order left without a price");
        ready(Ok(()))
    }
}
// --8<-- [end:requester]

// --8<-- [start:app]
fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
        AmqpBroker::new("amqp://artemis:artemis@localhost:5672"),
        |b| {
            // A failed answer is retried as a copy of the question, five deliveries at most.
            // `Correlate` keeps the correlation id in the requester's type on the copy.
            b.include(subscriber(AmqpAddress::queue("prices.quote"), Quote).build())
                .max_attempts(nonzero!(5u32))
                .out(Answers, Publish)
                .out_retry(Publish)
                .transform(Correlate)
                // Ten attempts ride out about five minutes without a pricing service.
                .include(
                    subscriber(AmqpAddress::queue("orders"), PriceOrder)
                        .reply()
                        .build(),
                )
                .max_attempts(nonzero!(10u32))
                .dead_letter("orders.dead")
                .out_reply(Publish)
                .out(Pricing, Publish)
                .include(subscriber(AmqpAddress::queue("orders.dead"), OnDeadLetter).build())
        },
    )
}

fn main() -> ExitCode {
    run_main(app)
}
// --8<-- [end:app]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::{Outcome, TestApp};
    use ruststream_amqp::prelude::*;

    use super::{Order, Priced, RETRY_DELAY, app, live};

    /// A question as a requester sends it, already encoded.
    #[derive(Outgoing, Serialized)]
    struct Question(Vec<u8>);

    #[tokio::test(start_paused = true)]
    async fn an_order_is_priced_by_the_pricing_service() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        tb.broker::<AmqpBroker>()
            .message(&Order {
                id: 1,
                sku: "book".to_owned(),
            })
            .publish()
            .await?;

        tb.broker::<AmqpBroker>()
            .subscriber("prices.quote")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.broker::<AmqpBroker>()
            .published::<Priced>("orders.priced")
            .assert_called_once()
            .with(&Priced {
                order: 1,
                cents: 1250,
            });
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn an_item_without_a_price_ends_on_the_dead_letters() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let order = Order {
            id: 2,
            sku: "kite".to_owned(),
        };

        tb.broker::<AmqpBroker>().message(&order).publish().await?;

        // The pricing service has no price and does not answer, so the request times out.
        tb.broker::<AmqpBroker>()
            .subscriber("prices.quote")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.broker::<AmqpBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::retry_after(RETRY_DELAY));

        // Nine delays bring the other attempts, and a tenth finds nothing left to retry.
        for _ in 0..10 {
            tb.advance(RETRY_DELAY).await?;
        }

        tb.broker::<AmqpBroker>()
            .subscriber("orders")
            .assert_called(10);
        tb.broker::<AmqpBroker>()
            .subscriber("orders.dead")
            .assert_called_once()
            .with(&order)
            .settled(HandlerOutcome::ack());
        tb.broker::<AmqpBroker>()
            .published::<Priced>("orders.priced")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_reply_drops_a_gone_address_and_retries_the_rest_under_a_cap()
    -> Result<(), Box<dyn Error>> {
        // The app dials the stand's own address; the variable says a stand is up.
        if live::url("AMQP_TEST_URL").is_none() {
            return Ok(());
        }
        let tb = TestApp::start_live(app()).await?;
        for (reply_to, body, expected) in [
            // The stand creates no `closed.` address: what a requester that has gone leaves
            // behind on a broker that does not create addresses on demand.
            (
                "closed.replies",
                br#"{"sku":"book"}"#.as_slice(),
                vec![Outcome::Drop],
            ),
            // The stand lets nobody send under `denied.`, so this reply fails on every attempt.
            (
                "denied.replies",
                br#"{"sku":"pen"}"#.as_slice(),
                vec![Outcome::Nack; 5],
            ),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert("reply-to", reply_to);
            tb.broker::<AmqpBroker>()
                .message(&Question(body.to_vec()))
                .to("prices.quote")
                .with_headers(headers)
                .publish()
                .await?;

            // By payload: other deliveries of the subscription are recorded beside this one.
            let broker = tb.broker::<AmqpBroker>();
            let seen = broker.subscriber("prices.quote");
            let outcomes: Vec<Outcome> = seen
                .received_raw()
                .iter()
                .zip(seen.outcomes())
                .filter_map(|(raw, outcome)| (raw.as_ref() == body).then_some(outcome))
                .collect();
            assert_eq!(outcomes, expected, "{reply_to}");
        }
        tb.shutdown().await?;
        Ok(())
    }
}
