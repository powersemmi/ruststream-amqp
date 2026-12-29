---
sidebar_position: 3
title: Dead letters
description: "dead_letter names the address a spent delivery is published to; a cap without one rejects it, and the broker's own dead-letter policy applies."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Dead letters

[`dead_letter(address)`](api:ruststream::runtime::RouterWith::dead_letter) names the address a spent delivery is published to; a cap without one rejects it, and the broker's own dead-letter policy applies.

It follows [`max_attempts(n)`](./retries.md) at the mount site.
When the delivery that fails is the `n`-th one, the runtime rejects it and publishes a copy to the dead-letter address instead of the subscription's.
The copy keeps the payload and the headers, and [`RETRY_COUNT_HEADER`](api:ruststream::runtime::RETRY_COUNT_HEADER) on it says how many times the message was delivered.
It leaves through the registration's [retry publisher](./out-retry.md), so the steps that follow `out_retry` apply to it too.
The dead-letter address is an ordinary address: a subscription of this service, or of another one, reads it.

On a broker that creates addresses on demand, as ActiveMQ Artemis does, a dead-letter address nobody has used becomes a queue, so the letter waits for its reader.
An address that is a topic already stays one, and a dead-letter address meant as a topic is created beforehand.
On RabbitMQ the queue has to exist.
An address that begins with `/queues/` or `/exchanges/` is taken for one of RabbitMQ's, whatever the broker, so no queue is asked for there.
The connection of the subscription's broker asks for the queue: when a retry policy of your own publishes through another `AmqpBroker`, that connection does not know the name, so the address has to exist there already.
On Artemis the account needs the permission to create a queue at the address: one that may create the address but no queue has the publish refused.
Where the account may not read the address, or the connection could not ask for the queue, a warning names the address, and the letter is published as usual.

A cap without `dead_letter` rejects the spent delivery, and a warning names the subscription.
Where a rejected delivery goes is the broker's policy: ActiveMQ Artemis moves it to its `DLQ` address by default.
The original of a dead-letter copy is rejected as well, so on Artemis the spent delivery also reaches `DLQ`.
[In process](../testing/index.md) a rejected delivery leaves the transport, so a test asserts the copy on the named address, as the example's test does.

[Retries and dead letters](../../guides/retries.md) reads the dead letters of a refunds service.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/amqp_retry.rs#declaration"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/amqp_retry.rs#declaration"
```

</TabItem>
</Tabs>

The dead-letter address is read by an ordinary subscription:

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/amqp_retry.rs#dead_letter"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/amqp_retry.rs#dead_letter"
```

</TabItem>
</Tabs>
