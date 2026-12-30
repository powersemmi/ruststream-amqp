---
sidebar_position: 7
title: Lost connection
description: "The broker does not reconnect: a lost connection ends the subscriptions, fails the publishes, and a service that fails fast stops for its supervisor to restart."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Lost connection

[`AmqpBroker`](api:ruststream_amqp::AmqpBroker) connects once, at [startup](./startup.md), and does not reconnect.
A lost connection stays lost until the service restarts.

A subscription logs the client's error and ends.
By default the rest of the service runs on: the [health probe](api:ruststream::runtime::HealthProbe) still reports `Running`, and the subscription leaves its count of active subscriptions.

A publish waiting for the broker's outcome returns [`AmqpError::Publish`](api:ruststream_amqp::AmqpError::Publish) with the client's reason as its source.
The message may have reached the broker, so sending it again can deliver it twice.
A [transaction](../transactions/index.md) step waiting for the broker returns an error too.
A [request](../request-reply/index.md) waiting for its response ends at once with its error, and it may have been carried out.
A later publish, transaction or request returns an error that says the connection is gone.
A service that only publishes learns of the loss from these errors.

## A session the broker ends

The publishers of a connection share one session, and the broker may end it while the connection stays up.
RabbitMQ 4 does so when a user publishes where it may not write.
RabbitMQ 4.0 and 4.1 do so also for an address that does not exist.

The refused publish returns [`AmqpError::Attach`](api:ruststream_amqp::AmqpError::Attach) when the broker refuses its link, as RabbitMQ does for an exchange, and [`AmqpError::Publish`](api:ruststream_amqp::AmqpError::Publish) when it refuses the message, as for a topic key.
Every publish waiting for its outcome at that moment returns `AmqpError::Publish`.
One of those may have reached the broker, and the crate sends none of them again.
The next publish opens a new session on the same connection, and each address attaches its link again on its first publish.
If the connection has gone by then, the error names the connection.
The subscriptions read on.
A [transaction](../transactions/index.md) open at that moment is lost: its publishes and its commit return errors, and the next transaction works.

## Restarting

Tell the service to stop when a subscription ends: [`SubscriptionEnd::FailFast`](api:ruststream::runtime::SubscriptionEnd::FailFast).
It shuts down, `run` returns an error that names the subscription, the health probe reports `Failed`, and the supervisor starts the process again.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/amqp_broker_lost_connection.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/amqp_broker_lost_connection.rs#app"
```

</TabItem>
</Tabs>
