//! The service of `examples/amqp_request_reply.rs` written without `#[subscriber]`: the responder
//! and the requesting handler implement `Handle`, and each declares its slot in the injections
//! arena.
//!
//! ```text
//! cargo test --example manual_amqp_request_reply --features testing
//! cargo run --example manual_amqp_request_reply -- run
//! ```

use std::error::Error;
use std::io;
use std::iter;
use std::process::ExitCode;
use std::time::Duration;

use ruststream::runtime::RequestError;
use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use ruststream_amqp::prelude::*;
use serde::{Deserialize, Serialize};

// --8<-- [start:responder]
/// Whom to greet, and the `Greeting` the request is answered with.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "greeter", response = Greeting)]
struct Greet {
    name: String,
}

/// The answer. It names no destination, because each goes where its request asked.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Greeting {
    text: String,
}

struct Greeter;

impl<Entry> Handle<Greet, (), Outs<(Entry,)>, AmqpContext> for Greeter
where
    Entry: OutEntry<DefaultSlot, Wire: Publisher<Options = AmqpPublishOptions>>,
{
    async fn handle(
        &self,
        ask: &Greet,
        outs: &Outs<(Entry,)>,
        ctx: &mut Context<'_, AmqpContext>,
    ) -> Result<(), HandlerOutcome> {
        // The requester's private reply address; a message without one is no request.
        let Some(reply_to) = ctx.headers().reply_to().map(str::to_owned) else {
            return Err(HandlerOutcome::drop());
        };
        let correlation = ctx.context(ReplyCorrelation).cloned();

        tracing::info!(%ask.name, %reply_to, "greeting");
        let greeting = Greeting {
            text: format!("hello, {}", ask.name),
        };
        let sent = outs
            .get(DefaultSlot)
            .message(&greeting)
            .to(reply_to)
            // The request's correlation, in the type the requester wrote it.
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

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "visitors")]
struct Visitor {
    name: String,
}

// --8<-- [start:request]
struct Welcome;

impl<Entry> Handle<Visitor, (), Outs<(Entry,)>> for Welcome
where
    Entry: OutEntry<DefaultSlot, Wire: Requester>,
{
    async fn handle(
        &self,
        visitor: &Visitor,
        outs: &Outs<(Entry,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let ask = Greet {
            name: visitor.name.clone(),
        };
        match outs
            .get(DefaultSlot)
            .message(&ask)
            .request()
            .response()
            .await
        {
            Ok(greeting) => {
                tracing::info!(%greeting.text, "visitor welcomed");
                Ok(())
            }
            // The greeter's answer is not a greeting, and asking again brings the same one.
            Err(error @ RequestError::Decode(_)) => {
                tracing::error!(%error, visitor = %visitor.name, "the greeter's answer dropped");
                Err(HandlerOutcome::drop())
            }
            // No answer: the visitor comes back for another try.
            Err(error) => {
                tracing::warn!(%error, visitor = %visitor.name, "the greeter did not answer");
                Err(HandlerOutcome::retry())
            }
        }
    }
}
// --8<-- [end:request]

// --8<-- [start:app]
fn app() -> impl App {
    RustStream::new(AppInfo::new("request-reply", "0.1.0")).with_broker(
        AmqpBroker::new("amqp://artemis:artemis@localhost:5672"),
        |b| {
            let greet = subscriber(AmqpAddress::queue("greeter"), Greeter);
            let welcome = subscriber(AmqpAddress::queue("visitors"), Welcome);
            // A request that opens a conversation has no delivery to answer, so it runs once the
            // subscriptions are open.
            b.after_startup(Request::default(), async move |greeter| -> io::Result<()> {
                let ask = Greet {
                    name: "world".to_owned(),
                };
                let greeting = greeter
                    .message(&ask)
                    .timeout(Duration::from_secs(5))
                    .request()
                    .response()
                    .await
                    .map_err(io::Error::other)?;
                tracing::info!(%greeting.text, "the greeter is up");
                Ok(())
            })
            // A failed reply is retried as a copy of the request, five deliveries at most,
            // and the copy keeps its ids in their types.
            .include(greet.build())
            .max_attempts(nonzero!(5u32))
            .out(DefaultSlot, Publish)
            .include(welcome.build())
            .out(
                DefaultSlot,
                Request::default().timeout(Duration::from_secs(5)),
            )
        },
    )
}
// --8<-- [end:app]

fn main() -> ExitCode {
    run_main(app)
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_amqp::prelude::*;

    use super::{Greet, Greeting, Visitor, app};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_startup_request_is_answered() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        // The startup hook's request is a reaction the harness did not start: the greeter's
        // settlement is recorded after its reply reaches the hook, so the test waits for it.
        tb.settle().await?;

        tb.broker::<AmqpBroker>()
            .subscriber("greeter")
            .assert_called_once()
            .with(&Greet {
                name: "world".to_owned(),
            })
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_visitor_is_welcomed_through_a_request() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<AmqpBroker>()
            .message(&Visitor {
                name: "ada".to_owned(),
            })
            .publish()
            .await?;

        tb.broker::<AmqpBroker>()
            .subscriber("visitors")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        // The startup request, then the visitor's.
        tb.broker::<AmqpBroker>()
            .subscriber("greeter")
            .assert_called(2)
            .with(&Greet {
                name: "ada".to_owned(),
            });
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_responder_answers_where_the_request_asked() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let mut headers = HeaderMap::new();
        headers.insert("reply-to", "replies.ada");
        headers.insert("correlation-id", "request-1");
        tb.broker::<AmqpBroker>()
            .message(&Greet {
                name: "ada".to_owned(),
            })
            .with_headers(headers)
            .publish()
            .await?;

        tb.broker::<AmqpBroker>()
            .published::<Greeting>("replies.ada")
            .assert_called_once()
            .with(&Greeting {
                text: "hello, ada".to_owned(),
            })
            .with_header("correlation-id", "request-1");
        tb.shutdown().await?;
        Ok(())
    }
}
