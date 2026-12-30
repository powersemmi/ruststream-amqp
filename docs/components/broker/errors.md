---
sidebar_position: 6
title: Errors
description: "AmqpError is the one error type of the crate: connect, session, attach, publish, an unmappable header, receive, request, transaction and an empty body."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Errors

[`AmqpError`](api:ruststream_amqp::AmqpError) is the one error type of the crate: connect, session, attach, publish, a header with no property form, receive, request, transaction and a body with no bytes.

Each variant names the step that failed.
The client's error behind it is its `source`, so the `fe2o3-amqp` types stay out of the crate's API.

| Variant | When |
|---|---|
| `Connect` | the URL, the socket, TLS, the login or the AMQP open failed, or the connection failed to close at shutdown or in the time it has |
| `Session` | the broker refused a session, the publishers' or a subscription's |
| `Attach` | the broker refused a link: a subscription's receiver, a publisher's sender, a request's reply link |
| `Detach` | a link failed to close at shutdown |
| `Publish` | the connection or its session ended, or the broker detached the link, while a message was sent; the message may have reached the broker. After [a session the broker ends](./lost-connection.md#a-session-the-broker-ends) the next publish opens another |
| `PublishNotAccepted` | the broker settled a published message as rejected, released or modified, so the message is not on the broker |
| `UnsupportedHeader` | a [header](../publishing/headers.md) that rides the `properties` section has a value its property cannot hold: `reply-to` or the partition key that is not UTF-8, a `content-type` that is not ASCII; the message is not sent |
| `Receive` | the connection failed while a subscription received, or the reply link of a waiting [request](../request-reply/index.md) ended |
| `UnsupportedBody` | a delivery's body is an AMQP value that is neither binary nor a string, or a sequence; the delivery is rejected, and the runtime logs the error |
| `RequestTimeout` | a [request](../request-reply/index.md) was not sent within its time, so it never arrives. The deprecated `request(msg, timeout)` also returns it for a request that had no reply in time, and that one may have been carried out |
| `InvalidRequest` | a request sets its own `correlation-id` or `reply-to`; it is not sent |
| `NotConnected` | a publisher, a subscription or a transaction was used before the connect or after the [shutdown](./shutdown.md) |
| `InvalidAddress` | a subscription's address is empty |
| `Transaction` | a [transaction](../transactions/index.md) step was called in a state that cannot serve it, was refused by the broker, or was cut off by the end of the connection or its session (`transaction` feature) |

A service meets the error in two places.
A failed [startup](./startup.md) carries it as a source of the runtime's error, and the service exits before it reads anything.
A [publish](../publishing/index.md) from a handler returns it as the source of the core's `PublishError`, and the handler decides how the delivery settles.

A publish refused before the message leaves hands the message back with the error: `NotConnected`, `UnsupportedHeader`, and an `Attach` of the publisher's sender link.
Once the client sends the message it owns it, so a `Publish` or `PublishNotAccepted` refusal carries none.
The enum is `#[non_exhaustive]`, so a `match` on it ends with a wildcard arm.

A handler decides between dropping and retrying a failed publish.
[`is_address_not_found`](api:ruststream_amqp::AmqpError::is_address_not_found) answers `true` where the broker refused the link because it has no such address: an address ActiveMQ Artemis does not create on demand, a queue or an exchange RabbitMQ 4.2 or later does not have.
Sending there again fails the same way while the address is missing.
RabbitMQ 4.0 and 4.1 end the session instead of refusing the link, and the method answers `false`.
A `Publish` or `PublishNotAccepted` answers `false`, since it comes from a link attached earlier; after a `Publish`, the next one attaches anew and answers for the address as it is.

## Example

The handler sends each shipment to the warehouse address its order names.
A shipment the broker refuses, or one to an address that does not exist, drops the order, since sending it again meets the same answer.
Any other failure retries it, five deliveries at most, and then the order goes to `orders.dead`, which the service reads.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/amqp_broker_errors.rs#handler"
```

```rust reference="examples/amqp_broker_errors.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/amqp_broker_errors.rs#handler"
```

```rust reference="examples/manual/amqp_broker_errors.rs#app"
```

</TabItem>
</Tabs>
