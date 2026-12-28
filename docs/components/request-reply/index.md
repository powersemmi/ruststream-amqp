---
title: Request-reply
description: "request sends with reply-to and correlation-id over the reply link of its connection, and resolves with the matching reply or RequestTimeout."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Request-reply

[`request`](api:ruststream::RequestReply::request) sends with `reply-to` and `correlation-id`, and resolves with the matching reply or [`RequestTimeout`](api:ruststream_amqp::AmqpError::RequestTimeout).

Request-reply is part of `AMQP` 1.0, and [`AmqpPublisher`](../publishing/index.md) implements the [`RequestReply`](api:ruststream::RequestReply) capability.
All requests of a connection share one reply link.
The first request attaches it with a dynamic source, on a session of its own, and the broker names a private address for it, which is kept until shutdown.
A request goes out with that address in `reply-to` and a fresh id in `correlation-id`.
`message-id` carries the same id, so a responder may answer with either; a `message-id` set in the request's headers stays as written.
The call resolves with the answer whose `correlation-id` matches, and an answer nobody waits for is discarded.
The timeout covers the whole exchange, the attach of both links included, and with no answer inside it the call returns `RequestTimeout`.
A request that gives up on a slow attach leaves the reply link to the next one.
When the link or its session ends, the waiting requests fail at once with [`AmqpError::Receive`](api:ruststream_amqp::AmqpError::Receive), and the next request attaches a link at a new address.

The broker has to give a client a reply address: ActiveMQ Artemis does, and so does RabbitMQ from 4.1 on.
On RabbitMQ the address is a temporary queue, so the user needs the right to create queues.
RabbitMQ 4.0 gives a client no reply address, and a request returns [`AmqpError::Attach`](api:ruststream_amqp::AmqpError::Attach).

A handler asks through a slot it binds as `Out<impl RequestReply>`.
The mount site gives the slot the plain policy: `.out(DefaultSlot, Publish)`.
The reply arrives already settled; the handler reads its payload and headers.
A request that opens a conversation has no delivery to answer, so it runs from [`after_startup`](api:ruststream::runtime::BrokerScope::after_startup), where the publisher is already live.
The other side of the exchange is a [responder](./responders.md).

[Request-reply](../../guides/request-reply.md) asks a pricing service for the price of each order.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/amqp_request_reply.rs#request"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/amqp_request_reply.rs#request"
```

</TabItem>
</Tabs>

The app mounts the responder and the requesting handler, each with its slot, and asks once at startup.
The responder's mount caps the [attempts of a failed reply](./responders.md).

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/amqp_request_reply.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/amqp_request_reply.rs#app"
```

</TabItem>
</Tabs>
