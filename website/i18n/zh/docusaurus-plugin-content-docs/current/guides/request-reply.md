---
title: 请求与回复
sidebar_position: 5
description: "通过 AMQP 1.0 询问另一个服务并等待它的答复，在请求的回复地址上作答，并处理无人应答的请求。"
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 请求与回复

本指南通过 AMQP 1.0 询问另一个服务并等待它的答复，在请求的回复地址上作答，并处理无人应答的请求。

请求-响应是协议的一部分。
请求在 `reply-to` 中带着回复地址，在 `correlation-id` 中带着一个 id。
答复发往这个地址，并重复这个 id。

示例是一个应用中的两个服务。
定价服务回答关于价格的询问，订单服务向它询问每个订单的价格。

## 应答方 {/* #the-responder */}

<Tabs groupId="api">
<TabItem value="macros" label="宏">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#responder"
```

</TabItem>
<TabItem value="manual" label="手写">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#responder"
```

</TabItem>
</Tabs>

请求到达[应答方](../components/request-reply/responders.md)时，`reply-to` 消息头中带着它的回复地址，`ctx.headers().reply_to()` 读取这个地址。
`quote` 通过它的 `Answers` 槽位用 `to(reply_to)` 发布价格，因为只有请求本身给出这个地址。
因此 `Price` 不声明自己的地址。
答复带着请求的 `correlation-id`，并保持请求方写入时的类型：处理器通过 `Ctx<ReplyCorrelation>` 读取它，用 `.correlation_id(..)` 设置它。请求方只接收 id 相符的答复。
没有价格的商品得不到答复，请求方的超时结束等待。

请求方离开时，它的回复地址也随之消失。
如果 Broker 上没有这个地址，`quote` 就丢弃请求，因为再次发送结果相同。
其他发送失败的答复会重试，最多投递五次；`.out_retry(Publish).transform(Correlate)` 让每次尝试中的关联 id 保持请求方写入时的类型。

应答方读取队列 `prices.quote`。
定价服务的每个副本都是它的又一个消费者，每个请求只交给其中一个。

## 请求方 {/* #the-requester */}

<Tabs groupId="api">
<TabItem value="macros" label="宏">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#requester"
```

</TabItem>
<TabItem value="manual" label="手写">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#requester"
```

</TabItem>
</Tabs>

`price_order` 读取订单，并在 `prices.quote` 上询问每个订单的价格。
`Pricing` 槽位的约束是 `Out<impl RequestReply, _>`：函数体声明它需要请求-响应，而不指明 Broker。
应用把这个槽位与普通的 `Publish` 策略配对，该策略的发布者 [`AmqpPublisher`](../components/publishing/index.md) 支持请求-响应。
[`request`](../components/request-reply/index.md) 在 `reply-to` 中给出一个私有的回复地址。同一连接的所有请求共用这一个地址，它一直保留到服务关闭。
`request` 发布问题，设置好 `reply-to` 和 `correlation-id`，并以第一个相符的答复完成。
ActiveMQ Artemis 和 RabbitMQ 用临时队列支撑这个地址。
RabbitMQ 从 4.1 起提供这样的地址，而且要求用户有创建队列的权限。
RabbitMQ 4.0 不提供回复地址，请求返回 `AmqpError::Attach`。
问题是一条原始消息，所以函数体自己编码问题并解码答复，这里用的是 `serde_json`。
价格得知后，订单的回复 `Priced` 随即发出。

无人应答的请求在超时（这里是两秒）后返回 [`AmqpError::RequestTimeout`](../components/broker/errors.md) 错误。
30 秒后，[`retry_after`](../components/settlement/retry-after.md) 让订单回来，再询问一次。
延迟副本在进程内存中等待，因此进程若在这段暂停中崩溃，丢失的是这次重试。
被拒绝的原始消息仍在 Broker 放置它的地方，ActiveMQ Artemis 默认放在 `DLQ`。

没有价格的商品每次尝试都得不到答复，所以挂载点把订单限制为最多十次尝试。
这足以撑过定价服务约五分钟的中断。
第十次尝试之后，订单进入 `orders.dead`，由同一服务的 `on_dead_letter` 读取并记录到日志。

## 应用 {/* #the-app */}

<Tabs groupId="api">
<TabItem value="macros" label="宏">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#app"
```

</TabItem>
<TabItem value="manual" label="手写">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#app"
```

</TabItem>
</Tabs>

两个槽位都使用普通的 `Publish` 策略：一个发布答复，另一个提出问题。
发起对话的请求没有要回复的投递。
它从启动钩子中运行，钩子是挂载链上写在 `include` 之前的一步：`b.after_startup(Publish, ..).include(..)`，在交给钩子的发布者上调用 `request`。

示例文件中的测试在一个进程内应用中运行这两半。
进程内 Broker 把请求路由到应用自己的应答方，按关联 id 匹配答复，并让沉默的应答方超时。
