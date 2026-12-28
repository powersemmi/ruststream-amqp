//! Request/reply on the in-process transport.

use std::sync::Arc;
use std::time::Duration;

use fe2o3_amqp_types::messaging::Properties;
use ruststream::{IncomingMessage, OutgoingFor, Take};

use super::bus::Bus;
use super::deliveries::Settlement;
use super::{delivered, ensure_node};
use crate::address::Routing;
use crate::error::AmqpError;
use crate::message::{AmqpMessage, Refused, to_amqp_message};

/// One request and its correlated reply, the way the live publisher performs it.
///
/// The transport mints the private reply address the request advertises, which is the peer's job
/// on a server (a dynamic terminus), and the request overwrites `reply-to` and `correlation-id` as
/// the live one does, with `message-id` carrying the correlation id as well unless the caller set
/// one. A reply carrying another correlation id is discarded and the wait continues, so a late
/// answer to an earlier request cannot resolve this one.
///
/// # Errors
///
/// Returns [`AmqpError::NotConnected`] once the connection has shut down,
/// [`AmqpError::PublishNotAccepted`] for a request to the empty address, and
/// [`AmqpError::RequestTimeout`] when no correlated reply arrives within `timeout`.
pub(crate) async fn request(
    bus: &Arc<Bus>,
    msg: OutgoingFor<'_, Take>,
    timeout: Duration,
) -> Result<AmqpMessage, AmqpError> {
    bus.ensure_live()?;
    let address = msg.name();
    ensure_node(address)?;
    let reply_to = bus.next_reply_address();
    let correlation_id = format!("{reply_to}-corr");
    let mut message = to_amqp_message(msg, None).map_err(Refused::into_error)?;
    let properties = message.properties.get_or_insert_with(Properties::default);
    properties.reply_to = Some(reply_to.clone());
    properties.correlation_id = Some(correlation_id.clone().into());
    properties
        .message_id
        .get_or_insert_with(|| correlation_id.clone().into());
    // Read back after the request's own properties are set, so the delivery's headers and reply
    // id describe what travels, as they do live.
    let delivery = delivered(message);

    // The private reply address carries one consumer, this request.
    let (id, mut replies) = bus.subscribe(reply_to, Routing::Anycast)?;
    if let Err(err) = bus.route(address, &delivery) {
        bus.unsubscribe(id, Vec::new());
        return Err(err);
    }

    let reply = tokio::time::timeout(timeout, async {
        loop {
            let delivery = replies.recv().await?;
            // Every delivery becomes a message before it is judged, so a discarded one still
            // releases its place in the harness's in-flight count when it drops.
            let reply = AmqpMessage::settled(delivery.into_read(), None)
                .settling(Settlement::settled(Arc::clone(bus)));
            if reply.headers().correlation_id() == Some(correlation_id.as_str()) {
                return Some(reply);
            }
        }
    })
    .await
    .ok()
    .flatten();

    // Detaching the reply link: the address stops taking anything once the exchange is over, and
    // whatever raced the deadline into the channel is released through the same kind of message.
    bus.unsubscribe(id, Vec::new());
    while let Ok(delivery) = replies.try_recv() {
        drop(
            AmqpMessage::settled(delivery.into_read(), None)
                .settling(Settlement::settled(Arc::clone(bus))),
        );
    }

    reply.ok_or(AmqpError::RequestTimeout)
}

#[cfg(test)]
mod tests {
    use fe2o3_amqp_types::messaging::{Message, MessageId};
    use fe2o3_amqp_types::primitives::Binary;
    use ruststream::{BytesMut, OutgoingMessage};

    use super::*;
    use crate::message::{build_message, read_amqp};

    /// A request that forwards a delivery's headers writes its own correlation over them, so the
    /// type the forwarded id had says nothing about the one the responder reads.
    #[tokio::test]
    async fn the_correlation_of_a_request_is_the_string_it_wrote() {
        let forwarded = Message::builder()
            .properties(Properties {
                correlation_id: Some(MessageId::Binary(Binary::from(b"earlier".to_vec()))),
                message_id: Some(MessageId::Ulong(7)),
                ..Properties::default()
            })
            .data(Binary::from(Vec::new()))
            .build();
        let (headers, _) = read_amqp(&forwarded);
        let bus = Arc::new(Bus::default());
        let (_, mut requests) = bus
            .subscribe("requests".to_owned(), Routing::Anycast)
            .expect("the connection is open");

        let message = OutgoingMessage::produced("requests", BytesMut::new()).with_headers(headers);
        request(&bus, message, Duration::from_millis(1))
            .await
            .expect_err("nobody answers");

        let delivery = requests.try_recv().expect("the responder got the request");
        let copy = build_message("requests", &delivery.headers, Vec::new(), None)
            .expect("the headers fit");
        let properties = copy.properties.expect("set");
        assert!(
            matches!(properties.correlation_id, Some(MessageId::String(_))),
            "got {:?}",
            properties.correlation_id
        );
        assert_eq!(properties.message_id, Some(MessageId::Ulong(7)));
    }
}
