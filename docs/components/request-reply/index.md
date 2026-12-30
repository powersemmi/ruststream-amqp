---
title: Request-reply
description: "AmqpRequest, Request in the prelude, gives a handler a requester that sends typed requests over the reply link of its connection and reads the correlated response."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Request-reply

[`AmqpRequest`](api:ruststream_amqp::AmqpRequest), `Request` in the prelude, gives a handler a requester over `reply-to` and `correlation-id`.

The handler bounds its slot `Out<impl Requester>` and sends a typed request with `.message(&value).request().response()`.
The request type names its address and its response in `#[outgoing(name = "..", response = ..)]`, and the codec encodes the one and decodes the other.
The mount site gives the slot the `Request` policy, and the runtime pairs it into an [`AmqpRequester`](api:ruststream_amqp::AmqpRequester) at startup.
A slot on the plain [`Publish`](../publishing/index.md) policy is for messages that expect no response.
A request that opens a conversation has no delivery to answer, so it runs from [`after_startup`](api:ruststream::runtime::BrokerScope::after_startup), where the requester is already live.
The other side of the exchange is a [responder](./responders.md).

Request-reply is part of `AMQP` 1.0.
All requests of a connection share one reply link.
The first request attaches it with a dynamic source, on a session of its own, and the broker names a private address for it, which is kept until shutdown.
A request goes out with that address in `reply-to` and a fresh id in `correlation-id`.
`message-id` carries the same id, so a responder may answer with either.
A request may set a `message-id` of its own; a repeated request with the same `message-id` may get the response to the first.
A request that sets its own `correlation-id` or `reply-to` is refused with [`AmqpError::InvalidRequest`](api:ruststream_amqp::AmqpError::InvalidRequest).
A response nobody waits for is discarded.

The broker has to give a client a reply address: ActiveMQ Artemis does, and so does RabbitMQ from 4.1 on.
On RabbitMQ the address is a temporary queue, so the user needs the right to create queues.
RabbitMQ 4.0 gives a client no reply address, and a request returns [`AmqpError::Attach`](api:ruststream_amqp::AmqpError::Attach).

## How a request ends

A request waits 10 seconds for its response unless the policy's [`timeout`](api:ruststream_amqp::AmqpRequest::timeout) or the `.timeout(..)` step of the call says otherwise.
The time starts with the sending and covers the attach of the links.
The request returns once the broker has accepted it, and `.response()` waits for the answer.
A request the broker refuses returns [`AmqpError::PublishNotAccepted`](api:ruststream_amqp::AmqpError::PublishNotAccepted) at once.

The error says whether the request may have been carried out.

- [`RequestError::NotSent`](api:ruststream::runtime::RequestError): the request was carried to nobody, so repeating it is safe. Its time ran out before the sending, carried as [`AmqpError::RequestTimeout`](api:ruststream_amqp::AmqpError::RequestTimeout), or something stopped it, such as a refusal by the broker.
- [`RequestError::TimedOut`](api:ruststream::runtime::RequestError) and [`RequestError::Failed`](api:ruststream::runtime::RequestError): the request may have been carried out, so repeating it may do the work twice.

A request that runs out of time, sent or not, is logged with the address.
A waiting request ends at once with `RequestError::Failed` when the broker is shut down or its reply link ends.
So does a request whose connection, session or link is lost before the broker confirms it, unless its response has come.
The next request attaches a link at a new address.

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

The app mounts the responder with a `Publish` slot and the requesting handler with a `Request` slot, and asks once at startup.
The handler's requests wait five seconds, set on the policy, and the startup request sets its time on the call.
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
