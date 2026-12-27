//! The service of `examples/amqp_broker_errors.rs` without the macros: the handler is a named type,
//! `subscriber` takes the address descriptor, and `main` is written by hand.
//!
//! ```text
//! cargo test --example manual_amqp_broker_errors --features testing,asyncapi
//! just brokers-up
//! AMQP_TEST_URL=amqp://artemis:artemis@127.0.0.1:5672 RUSTSTREAM_REQUIRE_LIVE=1 \
//!     cargo test --example manual_amqp_broker_errors --features testing,asyncapi
//! ```

use std::error::Error;
use std::future::{Future, ready};
use std::process::ExitCode;

use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use ruststream_amqp::prelude::*;

#[cfg(test)]
#[path = "../../tests/live/mod.rs"]
mod live;

// --8<-- [start:handler]
struct Ship;

impl<Entry> Handle<Order, (), Outs<(Entry,)>> for Ship
where
    Entry: OutEntry<DefaultSlot, Wire: Publisher>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(Entry,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let shipment = Shipment { order_id: order.id };
        let sent = outs
            .get(DefaultSlot)
            .message(&shipment)
            .to(order.warehouse.as_str())
            .publish()
            .await;
        if let Err(err) = sent {
            tracing::warn!(subscription = "orders", order.id, error = %err, "shipment not sent");
            if refused_by_the_broker(&err) {
                return Err(HandlerOutcome::drop());
            }
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}

/// Whether sending the shipment again meets the same answer: the broker settled it with an outcome
/// other than accepted, or has no such address. Any other failure is retried under the cap of the
/// mount, so one that does not pass ends on the dead letters. The crate does not reconnect: an order
/// retried on a lost connection stays unsettled and comes back after a restart. A session the broker
/// ended opens anew on the next publish.
fn refused_by_the_broker(err: &(dyn Error + 'static)) -> bool {
    let mut cause = Some(err);
    while let Some(err) = cause {
        if let Some(amqp) = err.downcast_ref::<AmqpError>()
            && (matches!(amqp, AmqpError::PublishNotAccepted { .. }) || amqp.is_address_not_found())
        {
            return true;
        }
        cause = err.source();
    }
    false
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
        tracing::error!(order.id, "order dead-lettered");
        ready(Ok(()))
    }
}
// --8<-- [end:handler]

// --8<-- [start:app]
/// The service on the broker at `url`.
fn app(url: &str) -> impl App<State = ()> + use<> {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(AmqpBroker::new(url), |b| {
        let ship = subscriber(AmqpAddress::queue("orders"), Ship);
        // Five deliveries of one order, the first included, then "orders.dead".
        b.include(ship.build())
            .max_attempts(nonzero!(5u32))
            .dead_letter("orders.dead")
            .out(DefaultSlot, Publish)
            .include(subscriber(AmqpAddress::queue("orders.dead"), OnDeadLetter).build())
    })
}
// --8<-- [end:app]

fn service() -> impl App<State = ()> {
    app("amqp://artemis:artemis@localhost:5672")
}

// What `#[ruststream::app]` writes: the command line on a multi-threaded Tokio runtime.
fn main() -> ExitCode {
    run_main(service)
}

/// An order names the warehouse address its shipment goes to.
#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Order {
    id: u64,
    warehouse: String,
}

// `#[outgoing(name = "orders")]` by hand: an order names the address it is published to.
impl OutgoingDestination for Order {
    type Form = FixedName;
    const DESTINATION: &'static str = "orders";
}

impl MessageHeaders for Order {
    type Contract = NoHeaders;
}

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Shipment {
    order_id: u64,
}

// `#[derive(Outgoing)]` by hand: a shipment names no address, the handler does.
impl OutgoingDestination for Shipment {
    type Form = CallerName;
}

impl MessageHeaders for Shipment {
    type Contract = NoHeaders;
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::future::{Future, ready};

    use ruststream::testing::TestApp;
    use ruststream_amqp::prelude::*;

    use super::{Order, Shipment, app, live};

    // In process nothing connects, so the address is never dialled.
    const IN_PROCESS: &str = "amqp://broker.internal:5672";

    #[tokio::test]
    async fn a_shipment_the_broker_accepts_acks_the_order() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app(IN_PROCESS)).await?;
        let order = Order {
            id: 7,
            warehouse: "warehouse.north".to_owned(),
        };
        tb.broker::<AmqpBroker>().message(&order).publish().await?;

        tb.broker::<AmqpBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.broker::<AmqpBroker>()
            .published::<Shipment>("warehouse.north")
            .assert_called_once()
            .with(&Shipment { order_id: 7 });
        Ok(())
    }

    #[tokio::test]
    async fn a_shipment_the_broker_refuses_drops_the_order() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app(IN_PROCESS)).await?;
        // The empty address names no node, and the broker rejects a message sent to it.
        let order = Order {
            id: 8,
            warehouse: String::new(),
        };
        tb.broker::<AmqpBroker>().message(&order).publish().await?;

        tb.broker::<AmqpBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_order_that_fails_every_time_ends_on_the_dead_letters() -> Result<(), Box<dyn Error>>
    {
        let Some(url) = live::url("AMQP_TEST_URL") else {
            return Ok(());
        };
        let tb = TestApp::start_live(app(&url)).await?;
        // The stand's user may not send under `denied.`, so every attempt to attach there is refused.
        let order = Order {
            id: 9,
            warehouse: "denied.north".to_owned(),
        };
        tb.broker::<AmqpBroker>().message(&order).publish().await?;

        tb.broker::<AmqpBroker>()
            .subscriber("orders")
            .assert_called(5);
        tb.broker::<AmqpBroker>()
            .subscriber("orders.dead")
            .assert_called_once()
            .with(&order)
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shipment_to_an_address_that_does_not_exist_drops_the_order()
    -> Result<(), Box<dyn Error>> {
        let Some(url) = live::url("AMQP_TEST_URL") else {
            return Ok(());
        };
        let tb = TestApp::start_live(app(&url)).await?;
        // The stand's broker creates no `closed.` address.
        let order = Order {
            id: 10,
            warehouse: "closed.north".to_owned(),
        };
        tb.broker::<AmqpBroker>().message(&order).publish().await?;

        tb.broker::<AmqpBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.broker::<AmqpBroker>()
            .subscriber("orders.dead")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    }

    struct Nowhere;

    impl Handle<Order> for Nowhere {
        fn handle(
            &self,
            order: &Order,
            _outs: &(),
            _ctx: &mut Context<'_>,
        ) -> impl Future<Output = Result<(), HandlerOutcome>> {
            tracing::info!(order.id, "never reached");
            ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn a_failed_startup_carries_the_amqp_error() {
        let app = RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
            AmqpBroker::new("amqp://artemis:artemis@localhost:5672"),
            |b| {
                let nowhere = subscriber(AmqpAddress::queue(""), Nowhere);
                b.include(nowhere.build())
            },
        );

        let failed = TestApp::start(app).await.err();
        let mut cause: Option<&(dyn Error + 'static)> = failed.as_ref().map(|err| err as _);
        while let Some(err) = cause {
            if let Some(amqp) = err.downcast_ref::<AmqpError>() {
                assert!(matches!(amqp, AmqpError::InvalidAddress(_)), "{amqp}");
                return;
            }
            cause = err.source();
        }
        panic!("startup did not fail with an AmqpError: {failed:?}");
    }
}
