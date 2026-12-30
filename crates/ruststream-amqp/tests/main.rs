//! The integration suite, one test binary: each file under `tests/` is a module of it.

// The suite publishes and requests through the trait methods.
#![allow(deprecated)]

mod live;

mod asyncapi;
mod batches;
mod conformance_amqp;
mod integration_amqp;
mod live_correlation;
mod live_dead_letter;
mod live_descriptor;
mod live_dropped_publish;
mod live_headers;
mod live_lost_connection;
mod live_overlapping;
mod live_reply_link;
mod live_request_reply;
mod live_requester;
mod live_retry;
mod live_runtime;
mod live_sender_links;
mod live_settlement;
mod live_shared_reply;
mod live_shutdown;
mod owned_transactions;
mod prelude_vocabularies;
mod proxy;
mod publishing;
mod reply_destination;
mod requester;
mod retry_redelivery;
mod sources;
mod tls;
