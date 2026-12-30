//! [`AmqpMessage`] and the mapping between `RustStream` headers and `AMQP` 1.0 message sections.
//!
//! Well-known `RustStream` headers ride the `AMQP` `properties` section (`content-type`,
//! `correlation-id`, `reply-to`, `message-id`, and the partition key as `group-id`); every other
//! header rides `application-properties`, so no envelope format is invented and non-RustStream
//! peers see plain `AMQP` messages.

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use fe2o3_amqp::link::delivery::DeliveryInfo;
use fe2o3_amqp_types::messaging::{
    ApplicationProperties, Body, Data, Message, MessageId, Properties,
};
use fe2o3_amqp_types::primitives::{Binary, SimpleValue, Symbol, Uuid as AmqpUuid, Value};
use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream::{
    AckError, HeaderMap, IncomingMessage, OutgoingFor, Partitioned, PublishMessageError, Settle,
    Str, Take,
};
use uuid::Uuid;
use uuid::fmt::Hyphenated;

use crate::error::AmqpError;
#[cfg(feature = "testing")]
use crate::in_process::{Delivery, Settlement};
use crate::publish_step::AmqpId;
use crate::settle::{SettleKind, SettleLine};

/// Header carrying the partition key, mapped onto the `AMQP` `group-id` property.
///
/// Mirrors the in-memory broker's convention, so services can switch brokers without changing
/// their headers.
pub const PARTITION_KEY_HEADER: &str = "partition-key";

/// The header that keeps the types of a delivery's ids inside the process: the runtime builds a
/// retry or dead-letter copy from the headers alone and publishes it with no options. It never
/// goes out, and an application property of this name from the wire is not read.
const ID_TYPES_HEADER: &str = "ruststream-amqp-id-types";

/// Every value of [`ID_TYPES_HEADER`]: the `correlation-id` type, then the `message-id` one. A
/// static text per combination, so a delivery formats and allocates nothing for it.
const ID_TYPES: [[&str; 4]; 4] = [
    ["--", "-n", "-u", "-x"],
    ["n-", "nn", "nu", "nx"],
    ["u-", "un", "uu", "ux"],
    ["x-", "xn", "xu", "xx"],
];

/// The column of [`ID_TYPES`] for an id: zero where the header text already gives its type back,
/// which covers a string and binary that is not UTF-8.
fn id_type(id: Option<&MessageId>) -> usize {
    match id {
        Some(MessageId::Ulong(_)) => 1,
        Some(MessageId::Uuid(_)) => 2,
        Some(MessageId::Binary(bytes)) if std::str::from_utf8(bytes).is_ok() => 3,
        _ => 0,
    }
}

/// Gives an id built from header text the type `code` names. Text that no longer reads as that
/// type, such as another id a handler wrote, stays a string.
fn restore_type(id: &mut Option<MessageId>, code: u8) {
    let Some(MessageId::String(text)) = id else {
        return;
    };
    let typed = match code {
        // Only the decimal digits a number reads as: `007` is an id of its own.
        b'n' => text
            .parse::<u64>()
            .ok()
            .filter(|n| n.to_string() == *text)
            .map(MessageId::Ulong),
        // The hyphenated form alone is what a UUID reads as.
        b'u' if text.len() == Hyphenated::LENGTH => Uuid::try_parse(text)
            .ok()
            .map(|uuid| MessageId::Uuid(AmqpUuid::from(uuid.into_bytes()))),
        b'x' => {
            let bytes = std::mem::take(text).into_bytes();
            Some(MessageId::Binary(Binary::from(bytes)))
        }
        _ => None,
    };
    if let Some(typed) = typed {
        *id = Some(typed);
    }
}

/// A message delivered by an [`AmqpSubscriber`](crate::AmqpSubscriber).
///
/// `ack` maps to the `accept` disposition, `nack(requeue = true)` to `modified` with
/// `delivery-failed` set (so the broker counts the attempt and redelivers), and
/// `nack(requeue = false)` to `reject` (terminal; the broker's dead-letter policy applies).
/// Deliveries received on an at-most-once subscription are already settled, so `ack`/`nack`
/// report [`AckError::Unsupported`] instead of pretending.
///
/// The headers hold a `correlation-id` and a `message-id` as text or bytes. A delivery whose ids
/// are numbers, UUIDs or binary that reads as text has one further header of the crate's own,
/// which keeps their types for a copy of the headers and is never sent.
pub struct AmqpMessage {
    payload: Bytes,
    headers: HeaderMap,
    /// The `delivery-count` of the delivery's `header` section, or `None` where it carries no
    /// header section at all. See [`AmqpMessage::redelivery_count`](IncomingMessage::redelivery_count).
    delivery_count: Option<u32>,
    /// The form of the id a reply to this delivery correlates to, read off its `properties`.
    reply_id: ReplyId,
    /// `None` when the delivery is already settled (at-most-once, request/reply replies).
    settle: Option<SettleHandle>,
    /// How a delivery of the in-process transport settles, in place of the settle handle a live
    /// one carries. The field is there only with the `testing` feature.
    #[cfg(feature = "testing")]
    in_process: Option<Settlement>,
}

struct SettleHandle {
    line: Arc<SettleLine>,
    info: DeliveryInfo,
}

impl fmt::Debug for AmqpMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AmqpMessage")
            .field("payload_len", &self.payload.len())
            .field("delivery_count", &self.delivery_count)
            .field("settled", &self.settle.is_none())
            .finish_non_exhaustive()
    }
}

impl AmqpMessage {
    pub(crate) fn unsettled(
        read: Read,
        delivery_count: Option<u32>,
        line: Arc<SettleLine>,
        info: DeliveryInfo,
    ) -> Self {
        Self {
            payload: read.payload,
            headers: read.headers,
            delivery_count,
            reply_id: read.reply_id,
            settle: Some(SettleHandle { line, info }),
            #[cfg(feature = "testing")]
            in_process: None,
        }
    }

    /// A delivery that arrived already settled: an at-most-once subscription, which still carries
    /// whatever the broker counted, and a request/reply answer, which counts nothing.
    pub(crate) fn settled(read: Read, delivery_count: Option<u32>) -> Self {
        Self {
            payload: read.payload,
            headers: read.headers,
            delivery_count,
            reply_id: read.reply_id,
            settle: None,
            #[cfg(feature = "testing")]
            in_process: None,
        }
    }

    /// A delivery of the in-process transport, reporting what a live one reports.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process(delivery: Delivery, settlement: Settlement) -> Self {
        let count = delivery.count;
        Self::settled(delivery.into_read(), count).settling(settlement)
    }

    /// Hands the settlement of this delivery to the in-process transport.
    #[cfg(feature = "testing")]
    pub(crate) fn settling(mut self, settlement: Settlement) -> Self {
        self.in_process = Some(settlement);
        self
    }

    async fn settle(self, kind: SettleKind) -> Result<(), AckError> {
        #[cfg(feature = "testing")]
        if let Some(settlement) = self.in_process {
            let read = Read {
                payload: self.payload,
                headers: self.headers,
                reply_id: self.reply_id,
            };
            return settlement.settle(kind, read, self.delivery_count);
        }
        let Some(SettleHandle { line, info }) = self.settle else {
            return Err(AckError::Unsupported);
        };
        line.settle(info, kind).await
    }
}

impl AmqpMessage {
    pub(crate) const fn reply_id(&self) -> ReplyId {
        self.reply_id
    }
}

/// What a delivery reads as: its payload, its headers, and the form of the id a reply to it
/// correlates to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Read {
    pub(crate) payload: Bytes,
    pub(crate) headers: HeaderMap,
    pub(crate) reply_id: ReplyId,
}

/// The `AMQP` form of the id a reply to a delivery correlates to: its `correlation-id`, or its
/// `message-id` where it carries none. A string or binary id names the header that holds its
/// bytes, so recording it costs nothing per delivery; a number or a UUID is kept as the value.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ReplyId {
    #[default]
    None,
    String(&'static str),
    Binary(&'static str),
    Uuid([u8; 16]),
    Ulong(u64),
}

impl ReplyId {
    fn of(properties: Option<&Properties>) -> Self {
        let Some(properties) = properties else {
            return Self::None;
        };
        let (header, id) = match (&properties.correlation_id, &properties.message_id) {
            (Some(id), _) => ("correlation-id", id),
            (None, Some(id)) => ("message-id", id),
            (None, None) => return Self::None,
        };
        match id {
            MessageId::String(_) => Self::String(header),
            MessageId::Binary(_) => Self::Binary(header),
            MessageId::Uuid(uuid) => Self::Uuid(*uuid.as_inner()),
            MessageId::Ulong(n) => Self::Ulong(*n),
        }
    }
}

/// Reads a delivered `AMQP` message: its headers, its reply id and its payload.
///
/// # Errors
///
/// [`AmqpError::UnsupportedBody`] for a body with no byte form, naming `address`.
pub(crate) fn read_delivery(
    message: Message<Body<Value>>,
    address: &str,
) -> Result<Read, AmqpError> {
    let (headers, reply_id) = read_amqp(&message);
    Ok(Read {
        payload: payload_from_body(message.body, address)?,
        headers,
        reply_id,
    })
}

/// Reads the headers and the reply id of a delivered `AMQP` message; the body is read apart.
pub(crate) fn read_amqp<B>(message: &Message<B>) -> (HeaderMap, ReplyId) {
    (
        headers_from_amqp(message),
        ReplyId::of(message.properties.as_ref()),
    )
}

impl Partitioned for AmqpMessage {
    fn partition_key(&self) -> Option<&[u8]> {
        self.headers.get(PARTITION_KEY_HEADER)
    }
}

impl IncomingMessage for AmqpMessage {
    fn payload(&self) -> &[u8] {
        &self.payload
    }

    fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// How many times this message has been delivered, counting this delivery: the broker's own
    /// count from the `delivery-count` field of the `AMQP` `header` section, continued from the
    /// framework's retry-count header on a deferred `retry_after` copy.
    ///
    /// A delivery with no `header` section answers `None`, which is what a message this crate
    /// published looks like: nothing has counted an attempt for it, and the framework's
    /// retry-count header carries the attempt instead. Once the broker counts a copy, by a
    /// requeue, its `delivery-count` has started over while the header holds the attempts made
    /// before the copy, so the count goes on from the header and a registration's `max_attempts`
    /// is spent against every delivery of the message.
    fn redelivery_count(&self) -> Option<u64> {
        let counted = u64::from(self.delivery_count?);
        // Read only when the runtime asks, which is when a delivery failed: a delivery that is
        // handled pays nothing for it.
        let retried = self
            .headers
            .get_str(RETRY_COUNT_HEADER)
            .and_then(|count| count.parse::<u64>().ok())
            .unwrap_or(0);
        Some(1_u64.saturating_add(retried).saturating_add(counted))
    }

    fn partition_key(&self) -> Option<&[u8]> {
        Partitioned::partition_key(self)
    }
}

impl Settle for AmqpMessage {
    async fn ack(self) -> Result<(), AckError> {
        self.settle(SettleKind::Accept).await
    }

    async fn nack(self, requeue: bool) -> Result<(), AckError> {
        let kind = if requeue {
            SettleKind::Modify
        } else {
            SettleKind::Reject
        };
        self.settle(kind).await
    }
}

/// A publish this crate refused before the client took the message, with the message handed back.
pub(crate) type Refused<'msg> = PublishMessageError<AmqpError, OutgoingFor<'msg, Take>>;

/// Hands `msg` on with the value of `step`, or back inside the refusal when `step` failed: what a
/// publish does with every step that runs before the client takes the message.
///
/// # Errors
///
/// The error of `step`, carrying `msg`.
pub(crate) fn keep<T>(
    step: Result<T, AmqpError>,
    msg: OutgoingFor<'_, Take>,
) -> Result<(T, OutgoingFor<'_, Take>), Refused<'_>> {
    match step {
        Ok(value) => Ok((value, msg)),
        Err(error) => Err(PublishMessageError::with_message(error, msg)),
    }
}

/// Builds the `AMQP` message for an outgoing publish.
///
/// # Errors
///
/// [`AmqpError::UnsupportedHeader`] when a header the `properties` section carries has a value
/// its property cannot hold, with `msg` handed back.
pub(crate) fn to_amqp_message<'msg>(
    msg: OutgoingFor<'msg, Take>,
    correlation: Option<&AmqpId>,
) -> Result<Message<Data>, Refused<'msg>> {
    let (mut message, msg) = keep(framed(&msg, correlation), msg)?;
    fill(&mut message, msg);
    Ok(message)
}

/// The `AMQP` message for an outgoing publish with its body still empty, so a publish that fails
/// before the client takes the message still holds it.
///
/// # Errors
///
/// [`AmqpError::UnsupportedHeader`] as for [`to_amqp_message`].
pub(crate) fn framed(
    msg: &OutgoingFor<'_, Take>,
    correlation: Option<&AmqpId>,
) -> Result<Message<Data>, AmqpError> {
    // An empty vector holds no allocation, so the body the message is built with costs nothing.
    build_message(msg.name(), msg.headers(), Vec::new(), correlation)
}

/// Moves the payload of `msg` into the body of `message`, which [`framed`] built for it.
pub(crate) fn fill(message: &mut Message<Data>, msg: OutgoingFor<'_, Take>) {
    let (_, payload, _) = msg.into_parts();
    message.body = Data(Binary::from(Vec::from(payload)));
}

/// Builds the `AMQP` message carrying `body` with `headers` spread over its sections: the
/// well-known ones on `properties`, every other one on `application-properties`.
///
/// A property takes a header's bytes only in a form it holds: `reply-to` and `group-id` are
/// strings, `content-type` is a symbol, and `message-id` and `correlation-id` take binary where
/// the bytes are not UTF-8. A value no form holds fails the publish instead of being rewritten.
///
/// # Errors
///
/// `correlation`, where a publish set one, is the `correlation-id` property in its own type and
/// wins over a `correlation-id` header.
///
/// # Errors
///
/// [`AmqpError::UnsupportedHeader`] naming the header and `address`.
pub(crate) fn build_message(
    address: &str,
    headers: &HeaderMap,
    body: Vec<u8>,
    correlation: Option<&AmqpId>,
) -> Result<Message<Data>, AmqpError> {
    let mut properties = Properties::default();
    let mut has_properties = false;
    let mut application: Option<ApplicationProperties> = None;
    let mut id_types = None;

    for (name, value) in headers.iter() {
        let refuse = |reason| AmqpError::UnsupportedHeader {
            address: address.to_owned(),
            header: name.to_owned(),
            reason,
        };
        let text = || {
            std::str::from_utf8(value)
                .map(str::to_owned)
                .map_err(|_| refuse("is a string property and takes UTF-8 only"))
        };
        match name {
            "content-type" => {
                if !value.is_ascii() {
                    return Err(refuse("is a symbol property and takes ASCII only"));
                }
                properties.content_type = Some(Symbol::from(text()?));
                has_properties = true;
            }
            "correlation-id" => {
                properties.correlation_id = Some(message_id(value));
                has_properties = true;
            }
            "reply-to" => {
                properties.reply_to = Some(text()?);
                has_properties = true;
            }
            "message-id" => {
                properties.message_id = Some(message_id(value));
                has_properties = true;
            }
            PARTITION_KEY_HEADER => {
                properties.group_id = Some(text()?);
                has_properties = true;
            }
            ID_TYPES_HEADER => id_types = Some(value),
            other => {
                let simple = std::str::from_utf8(value).map_or_else(
                    |_| SimpleValue::Binary(Binary::from(value.to_vec())),
                    |s| SimpleValue::String(s.to_owned()),
                );
                application
                    .get_or_insert_with(ApplicationProperties::default)
                    .insert(other.to_owned(), simple);
            }
        }
    }

    if let Some(&[correlation_type, message_type]) = id_types {
        restore_type(&mut properties.correlation_id, correlation_type);
        restore_type(&mut properties.message_id, message_type);
    }
    if let Some(id) = correlation {
        properties.correlation_id = Some(id.to_message_id());
        has_properties = true;
    }

    let mut builder = Message::builder();
    if has_properties {
        builder = builder.properties(properties);
    }
    if let Some(application) = application {
        builder = builder.application_properties(application);
    }
    Ok(builder.data(Binary::from(body)).build())
}

/// The `message-id` form for an identifier's bytes: a string where they are UTF-8, binary where
/// they are not, so every value travels unchanged.
fn message_id(value: &[u8]) -> MessageId {
    std::str::from_utf8(value).map_or_else(
        |_| MessageId::Binary(Binary::from(value.to_vec())),
        |s| MessageId::String(s.to_owned()),
    )
}

/// Extracts `RustStream` headers from a delivered `AMQP` message.
pub(crate) fn headers_from_amqp<B>(message: &Message<B>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    if let Some(properties) = &message.properties {
        // Every well-known key is a lowercase literal, so the map takes it as a shared static and
        // this path copies no key text per delivery.
        if let Some(content_type) = &properties.content_type {
            headers.insert(Str::from_static("content-type"), content_type.to_string());
        }
        if let Some(correlation_id) = &properties.correlation_id {
            headers.insert(
                Str::from_static("correlation-id"),
                message_id_bytes(correlation_id),
            );
        }
        if let Some(reply_to) = &properties.reply_to {
            headers.insert(Str::from_static("reply-to"), reply_to.clone());
        }
        if let Some(message_id) = &properties.message_id {
            headers.insert(Str::from_static("message-id"), message_id_bytes(message_id));
        }
        if let Some(group_id) = &properties.group_id {
            headers.insert(Str::from_static(PARTITION_KEY_HEADER), group_id.clone());
        }
        let correlation_type = id_type(properties.correlation_id.as_ref());
        let message_type = id_type(properties.message_id.as_ref());
        if correlation_type != 0 || message_type != 0 {
            headers.insert(
                Str::from_static(ID_TYPES_HEADER),
                Bytes::from_static(ID_TYPES[correlation_type][message_type].as_bytes()),
            );
        }
    }
    if let Some(application) = &message.application_properties {
        for (name, value) in application.iter() {
            // The header map lowercases names, so the reserved one is matched in any case.
            if name.eq_ignore_ascii_case(ID_TYPES_HEADER) {
                continue;
            }
            if let Some(bytes) = simple_value_bytes(name, value) {
                headers.insert(name.clone(), bytes);
            }
        }
    }
    headers
}

/// The header value of any `AMQP` message-id form: a string or binary id as its bytes, a UUID as
/// its hyphenated lowercase hex, a number as its decimal digits.
pub(crate) fn message_id_bytes(id: &MessageId) -> Bytes {
    match id {
        MessageId::String(s) => Bytes::copy_from_slice(s.as_bytes()),
        MessageId::Binary(b) => Bytes::copy_from_slice(b),
        MessageId::Uuid(u) => Bytes::from(format!("{u:x}")),
        MessageId::Ulong(n) => Bytes::from(n.to_string()),
    }
}

/// The header value of an application property, in a form that keeps the value: the bytes of a
/// string, a symbol or binary; the text of a boolean, a number, a char, a timestamp (milliseconds
/// since the epoch) or a UUID (hyphenated lowercase hex), which parses back to the same value;
/// nothing for null; the IEEE 754 bytes of a decimal; the `AMQP` encoding of a described value.
/// The header map holds bytes, so the `AMQP` type itself does not travel.
fn simple_value_bytes(name: &str, value: &SimpleValue) -> Option<Bytes> {
    let bytes = match value {
        SimpleValue::String(s) => Bytes::copy_from_slice(s.as_bytes()),
        SimpleValue::Binary(b) => Bytes::copy_from_slice(b),
        SimpleValue::Symbol(s) => Bytes::copy_from_slice(s.as_str().as_bytes()),
        SimpleValue::Null => Bytes::new(),
        SimpleValue::Bool(v) => Bytes::from(v.to_string()),
        SimpleValue::Ubyte(v) => Bytes::from(v.to_string()),
        SimpleValue::Ushort(v) => Bytes::from(v.to_string()),
        SimpleValue::Uint(v) => Bytes::from(v.to_string()),
        SimpleValue::Ulong(v) => Bytes::from(v.to_string()),
        SimpleValue::Byte(v) => Bytes::from(v.to_string()),
        SimpleValue::Short(v) => Bytes::from(v.to_string()),
        SimpleValue::Int(v) => Bytes::from(v.to_string()),
        SimpleValue::Long(v) => Bytes::from(v.to_string()),
        SimpleValue::Float(v) => Bytes::from(v.to_string()),
        SimpleValue::Double(v) => Bytes::from(v.to_string()),
        SimpleValue::Char(v) => Bytes::from(v.to_string()),
        SimpleValue::Timestamp(v) => Bytes::from(v.milliseconds().to_string()),
        SimpleValue::Uuid(v) => Bytes::from(format!("{v:x}")),
        SimpleValue::Decimal32(v) => Bytes::copy_from_slice(v.as_inner()),
        SimpleValue::Decimal64(v) => Bytes::copy_from_slice(v.as_inner()),
        SimpleValue::Decimal128(v) => Bytes::copy_from_slice(v.as_inner()),
        SimpleValue::Described(v) => match serde_amqp::to_vec(v.as_ref()) {
            Ok(encoded) => Bytes::from(encoded),
            Err(err) => {
                // A value the client decoded encodes again; this is the client failing its own
                // round trip, and the header is left out rather than carried in a form that lies.
                tracing::warn!(
                    header = name,
                    error = %err,
                    "amqp application property has a described value the client cannot encode; \
                     the header is left out"
                );
                return None;
            }
        },
    };
    Some(bytes)
}

/// Extracts the payload bytes from a delivered body.
///
/// `Data` sections are the native byte path (this crate publishes one); a body of several reads as
/// their bytes joined in order. A string or binary `AmqpValue` from a foreign peer is accepted as
/// its bytes too, and an empty body as no bytes. Any other value and an `AmqpSequence` body have no faithful byte form and are reported
/// as [`AmqpError::UnsupportedBody`].
pub(crate) fn payload_from_body(body: Body<Value>, address: &str) -> Result<Bytes, AmqpError> {
    match body {
        Body::Data(batch) => {
            let mut chunks = batch.into_iter();
            match (chunks.next(), chunks.next()) {
                (None, _) => Ok(Bytes::new()),
                (Some(Data(first)), None) => Ok(Bytes::from(first.into_vec())),
                (Some(Data(first)), Some(Data(second))) => {
                    let mut all = first.into_vec();
                    all.extend_from_slice(&second);
                    for Data(chunk) in chunks {
                        all.extend_from_slice(&chunk);
                    }
                    Ok(Bytes::from(all))
                }
            }
        }
        Body::Value(value) => match value.0 {
            Value::Binary(b) => Ok(Bytes::from(b.into_vec())),
            Value::String(s) => Ok(Bytes::from(s.into_bytes())),
            _ => Err(AmqpError::UnsupportedBody {
                address: address.to_owned(),
            }),
        },
        Body::Empty => Ok(Bytes::new()),
        Body::Sequence(_) => Err(AmqpError::UnsupportedBody {
            address: address.to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use fe2o3_amqp_types::messaging::AmqpSequence;
    use fe2o3_amqp_types::primitives::{Dec32, Dec128, Timestamp, Uuid};
    use ruststream::{BytesMut, OutgoingMessage};
    use serde_amqp::described::Described;
    use serde_amqp::descriptor::Descriptor;

    use super::*;

    /// Content equality cannot tell a hand-over from a copy, so the buffer the framework wrote is
    /// identified by its address.
    #[test]
    fn the_data_body_keeps_the_buffer_the_framework_wrote() {
        let payload = BytesMut::from(&br#"{"id":1}"#[..]);
        let written = payload.as_ptr();
        let outgoing: OutgoingFor<'_, Take> = OutgoingMessage::produced("orders", payload);

        let message = to_amqp_message(outgoing, None).expect("the headers fit their properties");

        assert_eq!(
            message.body.0.as_ptr(),
            written,
            "the client keeps the body until the transfer settles, so the buffer is handed over \
             rather than copied"
        );
    }

    #[test]
    fn well_known_headers_ride_the_properties_section() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json");
        headers.insert("correlation-id", "corr-1");
        headers.insert("reply-to", "replies");
        headers.insert("message-id", "msg-1");
        headers.insert(PARTITION_KEY_HEADER, "user-42");
        headers.insert("x-custom", "value");
        let outgoing = OutgoingMessage::new("orders", b"{}".as_slice()).with_headers(headers);

        let message = to_amqp_message(outgoing, None).expect("the headers fit their properties");
        let properties = message.properties.as_ref().expect("properties set");
        assert_eq!(
            properties.content_type.as_ref().map(Symbol::as_str),
            Some("application/json")
        );
        assert_eq!(
            properties.correlation_id,
            Some(MessageId::String("corr-1".into()))
        );
        assert_eq!(properties.reply_to.as_deref(), Some("replies"));
        assert_eq!(properties.group_id.as_deref(), Some("user-42"));
        let application = message
            .application_properties
            .as_ref()
            .expect("application properties set");
        assert_eq!(
            application.get("x-custom"),
            Some(&SimpleValue::String("value".into()))
        );
        assert!(application.get("content-type").is_none());
    }

    #[test]
    fn headers_round_trip_through_the_amqp_sections() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json");
        headers.insert("correlation-id", "corr-1");
        headers.insert(PARTITION_KEY_HEADER, "user-42");
        headers.insert("x-custom", "value");
        let outgoing =
            OutgoingMessage::new("orders", b"{}".as_slice()).with_headers(headers.clone());

        let restored = headers_from_amqp(
            &to_amqp_message(outgoing, None).expect("the headers fit their properties"),
        );
        assert_eq!(restored.get_str("content-type"), Some("application/json"));
        assert_eq!(restored.get_str("correlation-id"), Some("corr-1"));
        assert_eq!(restored.get_str(PARTITION_KEY_HEADER), Some("user-42"));
        assert_eq!(restored.get_str("x-custom"), Some("value"));
    }

    /// Bytes that are not UTF-8: a lossy conversion would turn them into replacement characters.
    const NOT_UTF8: &[u8] = &[b'i', b'd', 0xff, 0x00, 0xfe];

    fn publish_with(name: &str, value: &'static [u8]) -> Result<Message<Data>, AmqpError> {
        let mut headers = HeaderMap::new();
        headers.insert(name.to_owned(), Bytes::from_static(value));
        to_amqp_message(
            OutgoingMessage::new("orders", b"{}".as_slice()).with_headers(headers),
            None,
        )
        .map_err(Refused::into_error)
    }

    fn delivered_with(retried: Option<&'static str>, delivery_count: Option<u32>) -> AmqpMessage {
        let mut headers = HeaderMap::new();
        if let Some(retried) = retried {
            headers.insert(RETRY_COUNT_HEADER, retried);
        }
        let read = Read {
            payload: Bytes::new(),
            headers,
            reply_id: ReplyId::of(None),
        };
        AmqpMessage::settled(read, delivery_count)
    }

    /// A deferred copy is a new message to the broker, whose own count starts over: once the
    /// broker counts it, the count goes on from the retry-count header the copy carries.
    #[test]
    fn a_retry_copy_continues_the_count_its_header_holds() {
        // Uncounted by the broker, the copy leaves the count to its header.
        assert_eq!(delivered_with(Some("1"), None).redelivery_count(), None);
        assert_eq!(
            delivered_with(Some("1"), Some(1)).redelivery_count(),
            Some(3)
        );
    }

    #[test]
    fn a_message_counts_its_own_deliveries() {
        assert_eq!(delivered_with(None, None).redelivery_count(), None);
        assert_eq!(delivered_with(None, Some(2)).redelivery_count(), Some(3));
        // A header that is not a count is not an attempt.
        assert_eq!(
            delivered_with(Some("soon"), Some(1)).redelivery_count(),
            Some(2)
        );
    }

    /// A header the message cannot carry is refused before the payload moves into the body, so
    /// the refusal hands the whole message back.
    #[test]
    fn a_refused_header_hands_the_message_back() {
        let mut headers = HeaderMap::new();
        headers.insert("reply-to", Bytes::from_static(NOT_UTF8));
        let outgoing =
            OutgoingMessage::new("orders", b"{}".as_slice()).with_headers(headers.clone());

        let refused = to_amqp_message(outgoing, None).expect_err("the header cannot travel");
        let unsent = refused.into_message().expect("nothing took the message");
        assert_eq!(unsent.name(), "orders");
        assert_eq!(unsent.payload(), b"{}");
        assert_eq!(unsent.headers(), &headers);
    }

    #[test]
    fn a_string_property_refuses_bytes_that_are_not_utf8() {
        for header in ["reply-to", PARTITION_KEY_HEADER, "content-type"] {
            let err = publish_with(header, NOT_UTF8)
                .expect_err("a value the property cannot hold must not be rewritten");
            match err {
                AmqpError::UnsupportedHeader {
                    address,
                    header: named,
                    ..
                } => {
                    assert_eq!(address, "orders");
                    assert_eq!(named, header);
                }
                other => panic!("{header}: got {other}"),
            }
        }
    }

    #[test]
    fn the_content_type_symbol_refuses_text_outside_ascii() {
        let err = publish_with("content-type", "text/pl\u{e4}in".as_bytes())
            .expect_err("a symbol is ASCII");
        assert!(
            matches!(err, AmqpError::UnsupportedHeader { ref header, .. } if header == "content-type"),
            "got {err}"
        );
    }

    #[test]
    fn identifiers_that_are_not_utf8_ride_their_binary_form() {
        for header in ["message-id", "correlation-id"] {
            let message = publish_with(header, NOT_UTF8).expect("an identifier may be binary");
            let properties = message.properties.as_ref().expect("properties set");
            let id = if header == "message-id" {
                &properties.message_id
            } else {
                &properties.correlation_id
            };
            assert_eq!(
                id,
                &Some(MessageId::Binary(Binary::from(NOT_UTF8.to_vec()))),
                "{header}"
            );
            assert_eq!(
                headers_from_amqp(&message).get(header),
                Some(NOT_UTF8),
                "{header} reads back as the bytes it was published with"
            );
        }
    }

    fn read_property(value: SimpleValue) -> Option<Bytes> {
        let mut application = ApplicationProperties::default();
        application.insert("x-value".to_owned(), value);
        let message = Message::builder()
            .application_properties(application)
            .data(Binary::from(Vec::new()))
            .build();
        headers_from_amqp(&message)
            .get("x-value")
            .map(Bytes::copy_from_slice)
    }

    #[test]
    fn a_property_with_no_text_form_reads_as_bytes_that_keep_it() {
        assert_eq!(
            read_property(SimpleValue::Null).as_deref(),
            Some(b"".as_slice()),
            "null is present with no value"
        );
        assert_eq!(
            read_property(SimpleValue::Decimal32(Dec32::from([1, 2, 3, 4]))).as_deref(),
            Some([1, 2, 3, 4].as_slice()),
            "a decimal reads as its IEEE 754 bytes"
        );
        assert_eq!(
            read_property(SimpleValue::Decimal128(Dec128::from([7; 16]))).as_deref(),
            Some([7; 16].as_slice())
        );
        let described = Described {
            descriptor: Descriptor::Code(0x77),
            value: Value::String("inner".into()),
        };
        let encoded = serde_amqp::to_vec(&described).expect("a described value encodes");
        assert_eq!(
            read_property(SimpleValue::Described(Box::new(described))).as_deref(),
            Some(encoded.as_slice()),
            "a described value reads as its AMQP encoding"
        );
    }

    #[test]
    fn a_scalar_property_reads_as_text_that_parses_back() {
        let text = |value| {
            String::from_utf8(read_property(value).expect("present").to_vec()).expect("text")
        };
        assert_eq!(text(SimpleValue::Bool(true)), "true");
        assert_eq!(text(SimpleValue::Long(-42)), "-42");
        assert_eq!(text(SimpleValue::Ulong(u64::MAX)), u64::MAX.to_string());
        let double = 0.1_f64 + 0.2;
        assert_eq!(
            text(SimpleValue::Double(double.into())).parse::<f64>(),
            Ok(double)
        );
        assert_eq!(text(SimpleValue::Char('\u{e4}')), "\u{e4}");
        assert_eq!(
            text(SimpleValue::Timestamp(Timestamp::from_milliseconds(-1))),
            "-1"
        );
        assert_eq!(
            text(SimpleValue::Uuid(Uuid::from([0xab; 16]))),
            "abababab-abab-abab-abab-abababababab"
        );
    }

    #[test]
    fn a_typed_correlation_wins_over_the_correlation_header() {
        let mut headers = HeaderMap::new();
        headers.insert("correlation-id", "as-text");
        let message = to_amqp_message(
            OutgoingMessage::new("replies", b"{}".as_slice()).with_headers(headers),
            Some(&AmqpId::Uuid([5; 16])),
        )
        .expect("the headers fit their properties");
        let properties = message.properties.as_ref().expect("properties set");
        assert_eq!(
            properties.correlation_id,
            Some(MessageId::Uuid(Uuid::from([5; 16])))
        );
    }

    #[test]
    fn data_body_yields_payload_bytes() {
        let outgoing = OutgoingMessage::new("orders", b"payload".as_slice());
        let message = to_amqp_message(outgoing, None).expect("the headers fit their properties");
        let body = Body::<Value>::Data(vec![message.body].into());
        let payload = payload_from_body(body, "orders").expect("data body decodes");
        assert_eq!(payload.as_ref(), b"payload");
    }

    #[test]
    fn data_sections_read_as_one_payload_in_their_order() {
        let sections = [b"ab".as_slice(), b"", b"cd", b"e"]
            .map(|chunk| Data(Binary::from(chunk.to_vec())))
            .to_vec();
        let payload =
            payload_from_body(Body::<Value>::Data(sections.into()), "orders").expect("decodes");
        assert_eq!(payload.as_ref(), b"abcde");
    }

    #[test]
    fn a_sequence_body_is_reported_unsupported() {
        let sequence = AmqpSequence(vec![Value::String("a".into())]);
        let err = payload_from_body(Body::<Value>::Sequence(vec![sequence].into()), "orders")
            .expect_err("a list of values has no byte form");
        assert!(
            matches!(&err, AmqpError::UnsupportedBody { address } if address == "orders"),
            "got {err}"
        );
    }

    #[test]
    fn string_and_binary_values_are_accepted_as_bytes() {
        let s = Body::Value(fe2o3_amqp_types::messaging::AmqpValue(Value::String(
            "hi".into(),
        )));
        assert_eq!(
            payload_from_body(s, "a").expect("string decodes").as_ref(),
            b"hi"
        );

        let b = Body::Value(fe2o3_amqp_types::messaging::AmqpValue(Value::Binary(
            Binary::from(b"raw".to_vec()),
        )));
        assert_eq!(
            payload_from_body(b, "a").expect("binary decodes").as_ref(),
            b"raw"
        );
    }

    #[test]
    fn foreign_value_bodies_are_reported_unsupported() {
        let body = Body::Value(fe2o3_amqp_types::messaging::AmqpValue(Value::Bool(true)));
        assert!(matches!(
            payload_from_body(body, "a"),
            Err(AmqpError::UnsupportedBody { .. })
        ));
    }

    /// The mark the reading side adds for typed ids, written out as a peer would have to write it.
    const MARK: &str = "ruststream-amqp-id-types";

    fn delivered_ids(correlation: Option<MessageId>, message: Option<MessageId>) -> HeaderMap {
        let message = Message::builder()
            .properties(Properties {
                correlation_id: correlation,
                message_id: message,
                ..Properties::default()
            })
            .data(Binary::from(Vec::new()))
            .build();
        headers_from_amqp(&message)
    }

    fn built(headers: &HeaderMap, correlation: Option<&AmqpId>) -> Message<Data> {
        build_message("orders", headers, Vec::new(), correlation).expect("the headers fit")
    }

    fn typed_ids() -> [MessageId; 4] {
        [
            MessageId::Ulong(7),
            MessageId::Uuid(Uuid::from([0x5e; 16])),
            MessageId::Binary(Binary::from(b"text bytes".to_vec())),
            MessageId::Binary(Binary::from(NOT_UTF8.to_vec())),
        ]
    }

    /// A retry copy is built from a clone of the headers the delivery showed, so the types of the
    /// ids have to survive that round trip, and the copy gains no id the delivery did not have.
    #[test]
    fn a_copy_keeps_the_type_of_each_id_and_gains_none() {
        let text = MessageId::String("as-text".to_owned());
        for id in typed_ids().into_iter().chain([text]) {
            for (correlation, message) in [
                (Some(id.clone()), None),
                (None, Some(id.clone())),
                (Some(id.clone()), Some(MessageId::Ulong(1))),
                (Some(MessageId::Uuid(Uuid::from([1; 16]))), Some(id.clone())),
            ] {
                let headers = delivered_ids(correlation.clone(), message.clone());
                let copy = built(&headers, None);
                let properties = copy.properties.expect("properties set");
                assert_eq!(properties.correlation_id, correlation, "{id:?}");
                assert_eq!(properties.message_id, message, "{id:?}");
                assert!(
                    copy.application_properties.is_none(),
                    "{id:?}: nothing of the crate's own goes out"
                );
            }
        }
    }

    #[test]
    fn string_ids_add_no_header_of_the_crate() {
        let text = MessageId::String("as-text".to_owned());
        let not_text = MessageId::Binary(Binary::from(NOT_UTF8.to_vec()));
        for id in [text, not_text] {
            assert_eq!(delivered_ids(Some(id), None).len(), 1);
        }
        assert_eq!(delivered_ids(None, None).len(), 0);
    }

    #[test]
    fn a_mark_from_the_wire_is_dropped() {
        for name in [MARK.to_owned(), MARK.to_ascii_uppercase()] {
            let mut application = ApplicationProperties::default();
            application.insert(name, SimpleValue::String("nn".into()));
            let message = Message::builder()
                .properties(Properties {
                    correlation_id: Some(MessageId::String("12".into())),
                    ..Properties::default()
                })
                .application_properties(application)
                .data(Binary::from(Vec::new()))
                .build();
            let headers = headers_from_amqp(&message);
            assert!(
                headers.get(MARK).is_none(),
                "another service steers no types"
            );
            assert_eq!(
                built(&headers, None)
                    .properties
                    .expect("set")
                    .correlation_id,
                Some(MessageId::String("12".into()))
            );
        }
    }

    /// A handler that writes another id over a typed one gets what it wrote.
    #[test]
    fn an_id_that_no_longer_parses_goes_out_as_text() {
        for id in [MessageId::Ulong(7), MessageId::Uuid(Uuid::from([2; 16]))] {
            for written in ["another", "007", "+7"] {
                let mut headers = delivered_ids(Some(id.clone()), Some(id.clone()));
                headers.insert("correlation-id", written);
                headers.insert("message-id", written);
                let properties = built(&headers, None).properties.expect("set");
                let text = Some(MessageId::String(written.to_owned()));
                assert_eq!(properties.correlation_id, text, "{written}");
                assert_eq!(properties.message_id, text, "{written}");
            }
        }
    }

    #[test]
    fn the_typed_option_of_a_publish_wins_over_the_kept_type() {
        let headers = delivered_ids(Some(MessageId::Ulong(7)), Some(MessageId::Ulong(8)));
        let properties = built(&headers, Some(&AmqpId::String("chosen".into())))
            .properties
            .expect("set");
        assert_eq!(
            properties.correlation_id,
            Some(MessageId::String("chosen".into()))
        );
        assert_eq!(properties.message_id, Some(MessageId::Ulong(8)));
    }
}
