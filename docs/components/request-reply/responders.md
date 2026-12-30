---
sidebar_position: 1
title: Responders
description: "A responder reads the private reply address from reply-to and answers there through an injected slot, with the request's correlation in its own AMQP type."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Responders

A responder reads the private reply address from `reply-to` and answers there through an injected slot, with the request's correlation in its own AMQP type.

Only the request says where its answer goes, so neither the reply type nor the mount site can name it.
The handler reads it with `ctx.headers().reply_to()` and publishes with `.to(reply_to)` at the call site.
That call site exists only for a reply type whose `Outgoing` derive names no destination.
The slot is bound as `Out<impl Publisher<Options = AmqpPublishOptions>>` and mounted with `.out(DefaultSlot, Publish)`.

The answer carries the request's correlation with `.correlation_id(correlation)`, read by `Ctx(correlation): Ctx<ReplyCorrelation>`.
It is the request's `correlation-id`, or its `message-id` when it has none, in the type the requester wrote it: a string, binary, a UUID or a number.
A Java or .NET requester often writes a UUID or a number and matches by that typed value, so the answer keeps the type rather than its text in the header map.
A requester matches the answer by that id, and an answer without it never resolves the request, which then times out.

The core's [`ToRequester`](api:ruststream::runtime::ToRequester) transform on `out_reply` answers a requester too.
The type of the foreign `correlation-id` decides between it and the responder of the example.
`ToRequester` sends the id back as text, which serves a requester that reads text, as this crate's [`AmqpRequester`](./index.md) does.
The responder of the example keeps the id's AMQP type: a string, binary, a UUID or a number.
A handler that answers through the reply position keeps the type with this crate's [`Correlate`](api:ruststream_amqp::Correlate) transform beside the core's: `.out_reply(Publish).transform(ToRequester).transform(Correlate)`, with a `Ctx<ReplyCorrelation>` argument on the handler.

A failed answer through the reply position goes to the [`.error`](api:ruststream::runtime::After) continuation the handler registered with `ctx.after(HandlerOutcome::ack())`, or is logged, and the request is acknowledged: the handler has done its work.
The responder of the example retries a failed answer instead, so its handler runs again.

A message without `reply-to` is no request; the example drops it, which rejects the delivery.

A requester that has gone takes its reply address with it.
Where the broker reports [no such address](../broker/errors.md), sending again meets the same answer, so the example drops the request.
Any other failed reply is retried, five deliveries at most.
With the defaults of its container image, ActiveMQ Artemis creates the address of a gone requester again and accepts the reply, and nobody reads it.
The address stays, because `auto-create-addresses` is on and `auto-delete-addresses` is off in the image's `broker.xml`.

A request whose payload is plain bytes reads them through a `Deserialized` type and answers with a `Serialized` one, so no codec touches either side.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/amqp_request_reply.rs#responder"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/amqp_request_reply.rs#responder"
```

</TabItem>
</Tabs>
