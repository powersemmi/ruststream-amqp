---
sidebar_position: 5
description: "Ask another service over AMQP 1.0 and wait for its answer, answer requests on their reply address, and handle a request nobody answers."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Requests and replies

This guide asks another service over AMQP 1.0 and waits for its answer, answers requests on their reply address, and handles a request nobody answers.

Request-reply is part of the protocol.
A request carries a reply address in `reply-to` and an id in `correlation-id`.
The answer goes to that address and repeats that id.

The example is two services in one app.
The pricing service answers questions about prices, and the orders service asks it for the price of each order.

## The responder

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#responder"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#responder"
```

</TabItem>
</Tabs>

A request arrives at a [responder](../components/request-reply/responders.md) with its reply address in the `reply-to` header, and `ctx.headers().reply_to()` reads it.
`quote` publishes the price through its `Answers` slot with `to(reply_to)`, because only the request names the address.
`Price` therefore declares no address of its own.
The answer carries the request's `correlation-id` in the type the requester wrote it, read by `Ctx<ReplyCorrelation>` and set with `.correlation_id(..)`, and the requester takes only an answer whose id matches.
An item without a price gets no answer, and the requester's timeout ends the wait.

A requester that has gone takes its reply address with it.
Where the broker has no such address, `quote` drops the request, since sending again meets the same answer.
Any other failed answer is retried, five deliveries at most, and each copy keeps the correlation id in the requester's type.

The responder reads the queue `prices.quote`.
Each replica of the pricing service is one more consumer of it, and each request goes to one of them.

## The requester

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#requester"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#requester"
```

</TabItem>
</Tabs>

`price_order` reads orders and asks for each price on `prices.quote`.
The `Pricing` slot is bounded `Out<impl Requester, _>`: the body says it needs request-reply and names no broker.
The app pairs the slot with the [`Request`](../components/request-reply/index.md) policy, with `PRICING_TIMEOUT` as the time of every request.
`Ask` names the address and the response in `#[outgoing(name = "prices.quote", response = Price)]`, so the body sends it with `.message(&ask).request().response()` and gets a `Price` back.
The request carries a private reply address in `reply-to`, one for all requests of the connection, and a fresh `correlation-id`, and the first response with that id resolves it.
ActiveMQ Artemis and RabbitMQ back that address with a temporary queue.
RabbitMQ gives one from 4.1 on, to a user with the right to create queues.
RabbitMQ 4.0 gives none, and a request returns `AmqpError::Attach`.
The order's reply, `Priced`, goes out once the price is known.

A request waits two seconds here, and without that setting 10 seconds; the time starts with the sending.
A request that runs out of time before it is sent never arrives.
After `RequestError::Failed` or `RequestError::TimedOut` the request may have been carried out, so asking again may ask twice.
Asking for a price twice changes nothing, so after each of these errors `price_order` asks again: [`retry_after`](../components/settlement/retry-after.md) brings the order back after 30 seconds.
A request that does work on the other side is safe to repeat only when doing it twice is.
An answer that does not decode drops the order, since asking again brings the same one.
The delayed copy waits in the memory of the process, so a crash during the pause loses the retry.
The rejected original stays where the broker puts it, on ActiveMQ Artemis in `DLQ` by default.

An item without a price gets no answer on any attempt, so the mount caps the order at ten attempts.
That rides out about five minutes without a pricing service.
After the tenth attempt the order goes to `orders.dead`, where `on_dead_letter` of the same service reads it and logs it.

## The app

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#app"
```

</TabItem>
</Tabs>

The `Answers` slot takes the plain `Publish` policy, which sends messages that expect no response.
The `Pricing` slot takes `Request`.
A request that starts a conversation has no delivery to answer.
It runs from a startup hook, a step of the mount chain before the `include`s: `b.after_startup(Request::default(), ..).include(..)`, with `.request()` on the requester the hook is handed.

The tests in the example file run both halves in one app in process.
The in-process broker routes a request to the app's own responder, matches the response by its correlation id, and times a silent responder out.
