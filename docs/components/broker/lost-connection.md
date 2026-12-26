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
A later publish returns an error, and so does a [request](../request-reply/index.md).
A service that only publishes learns of the loss from these errors.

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
