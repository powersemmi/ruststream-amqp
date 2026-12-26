//! A lost connection: the broker does not reconnect, so the service stops when its subscription
//! ends and its supervisor starts it again. The in-process test runs everywhere; the live one runs
//! against a running broker and skips without one.
//!
//! ```text
//! cargo test --example amqp_broker_lost_connection --features testing
//! just brokers-up
//! cargo run --example amqp_broker_lost_connection --features testing -- run
//! AMQP_TEST_URL=amqp://artemis:artemis@127.0.0.1:5672 RUSTSTREAM_REQUIRE_LIVE=1 \
//!     cargo test --example amqp_broker_lost_connection --features testing
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::process;

use ruststream::runtime::SubscriptionEnd;
use serde::{Deserialize, Serialize};

use ruststream_amqp::prelude::*;

#[cfg(test)]
#[path = "../tests/live/mod.rs"]
mod live;

/// The address orders arrive on. Live runs share one broker, so each process reads its own.
fn orders() -> String {
    format!("broker-lost-connection.orders.{}", process::id())
}

#[subscriber(AmqpAddress::queue(orders()))]
async fn place(order: &Order) -> HandlerOutcome {
    tracing::info!(order.id, "order placed");
    HandlerOutcome::ack()
}

// --8<-- [start:app]
/// The service on `broker`. A subscription that ends, as every one does when the connection is
/// lost, stops the service, and `run` returns the error.
fn service(broker: AmqpBroker) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .on_subscription_end(SubscriptionEnd::FailFast)
        .with_broker(broker, |b| b.include(place))
}

#[ruststream::app]
fn app() -> impl App<State = ()> {
    service(AmqpBroker::new("amqp://artemis:artemis@localhost:5672"))
}
// --8<-- [end:app]

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Order {
    id: u64,
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_amqp::prelude::*;

    use super::{Order, live, orders, service};

    /// The body both modes run: the service that stops on an ended subscription takes its orders
    /// as usual, and shuts down cleanly.
    // Start and shutdown are cold steps whose futures carry no `Send`; the test awaits them on
    // its own runtime.
    #[allow(clippy::future_not_send)]
    async fn places_an_order(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
        tb.broker::<AmqpBroker>()
            .message(&Order { id: 7 })
            .to(orders().as_str())
            .publish()
            .await?;

        tb.broker::<AmqpBroker>()
            .subscriber(&orders())
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn in_process() -> Result<(), Box<dyn Error>> {
        let broker = AmqpBroker::new("amqp://broker.internal:5672");
        places_an_order(TestApp::start(service(broker)).await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn against_the_stand() -> Result<(), Box<dyn Error>> {
        let Some(url) = live::url("AMQP_TEST_URL") else {
            return Ok(());
        };
        places_an_order(TestApp::start_live(service(AmqpBroker::new(url))).await?).await
    }
}
