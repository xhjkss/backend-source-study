# 消息投递、确认与失败处理

生产者发送的正文是 `hello`，主题为普通消息（NORMAL）主题 `events`，消费者组为 `search`。本章先看它成功处理时的完整状态，再分别让业务失败、处理超时或网络请求失败，推导确认、凭据、续期和死信为什么必不可少。

所有表格表示**当前实现的数据逻辑视图**，不是磁盘格式或网络字节布局。消息编号与凭据中的 `deliveryId` 在代码中由 UUID 生成。下文用“消息甲”表示消息编号；`receiptHandle1`、`receiptHandle2`、`receiptHandle3` 是 `ReceiptHandle` 类型的示例变量，用 `D1`、`D2`、`D3` 简写它们各自的 `deliveryId` 字段值。对象与字段的区别在第 2.2 节给出具体例子。

## 1. 一条消息怎样完成处理

### 1.1 为什么收到消息后不能立即当作完成

如果 Broker 在消费者领取 `hello` 时立即删掉它，消费者刚收到就崩溃，业务没有执行，Broker 也没有原记录可供同组消费者再次领取。

因此服务端先保留消息，只把它标记为暂时不可再领取；消费者业务成功后，再发送 `acknowledge` 请求。`acknowledge` 是“确认已处理”的意思，常缩写为 Ack。

`MessageListener` 返回 `SUCCESS` 只是把业务结果交给客户端 SDK；SDK 还要向服务端确认。应用通常不需要手工调用每条消息的 Ack。业务要真正完成后才返回 `SUCCESS`，不能只把工作提交给另一个线程就宣称完成。

### 1.2 成功处理前后的完整记录

[testSendReceiveConsumeAndAcknowledge](../example/src/test/java/com/xhj/mq/client/java/impl/consumer/TestMessageConsumption.java) 会在监听器中暂停，观察三个时刻：

**发送完成，尚未启动消费**

| Broker 队列偏移 | 正文      | 处理次数 | Broker 记录的本次领取状态 | 已确认 |
|-------------|---------|------|------------------|-----|
| 0           | `hello` | 0    | 无                | 否   |

客户端缓存为空。Broker 已保存 1 条、未确认 1 条、已领取且凭据有效的消息 0 条。

**监听器已进入，但还未返回**

| Broker 队列偏移 | 正文      | 处理次数 | Broker 记录的本次领取状态 | 已确认 |
|-------------|---------|------|------------------|-----|
| 0           | `hello` | 1    | 有凭据、有过期时间        | 否   |

客户端 `ProcessQueue` 缓存 1 条，消费线程正在处理。提交到线程池不等于释放缓存。

**监听器返回 SUCCESS，并完成确认**

| Broker 队列偏移 | 正文      | 处理次数 | Broker 记录的本次领取状态 | 已确认 |
|-------------|---------|------|------------------|-----|
| 0           | `hello` | 1    | 已完成              | 是   |

客户端缓存变为 0，未确认数量变为 0；Broker 原始记录仍是 1 条。**确认改变处理进度，不删除消息正文。**

这里的“未确认”是处理进度，不代表消息正文没有保存。当前实现保留已确认正文以便检查，因此保存条数与待处理条数不同；生产 MQ 的物理清理策略应另看其保留规则，不能从 Ack 方法名推断。

## 2. 消息模型、编号与领取凭据

### 2.1 消息组与消费者组

第一次接触 `Message` 时，先认识它的四个字段：

| Java 字段 | 由谁填写 | 表达什么 |
|---|---|---|
| `topic` | 生产者 | 消息发送到哪个主题 |
| `body` | 生产者 | 应用解释的字节正文；MQ 不从正文中自动提取顺序键 |
| `messageGroup` | 生产者在 FIFO 消息中显式填写 | 同一 Topic 内哪些消息之间需要保持顺序 |
| `deliveryTimestamp` | 生产者在延迟消息中填写 | 消费者最早何时可以首次领取；不是消费失败的重试间隔 |

对应 [Message](../common/src/main/java/com/xhj/mq/model/message/Message.java)。它没有消费者组、消息编号或领取凭据；这些分别属于消费者身份、Broker 保存结果和本次领取结果。

**`messageGroup` 是消息组，不是 `consumerGroup` 消费者组。**

| 对照项 | 消息组 `messageGroup` | 消费者组 `consumerGroup` |
|---|---|---|
| 谁来指定 | 生产者创建每条 Message 时指定 | 应用创建 PushConsumer 时指定 |
| 在网络请求中的位置 | 发送和领取结果里嵌套的 `Message.message_group` | 领取、确认等请求的 `consumer_group` |
| 用来决定什么 | FIFO 路由与需要串行推进的消息范围 | Broker 读取和更新哪组独立的消费进度 |
| 是否随原消息保存 | 保存在原 Message 中，随正文返回 | 不写进 Message；订阅关系和各组进度由 Broker 分开保存 |

假设 `order-events` 是只有一条队列的 FIFO Topic，消费者属于 `order-sync` 组。生产者创建订单 1001 的消息时，显式把订单编号作为顺序键：

```java
byte[] body = "订单已创建".getBytes(StandardCharsets.UTF_8);
Message message = new Message("order-events", body, "order-1001");
```

这里的 `Message` 是 `com.xhj.mq.model.message.Message`，`StandardCharsets` 是 JDK 类型。第三个参数 `"order-1001"` 是消息组，不是消费者组；生产者没有在这条消息中指定 `"order-sync"`。

同一个 `order-sync` 消费者一次可以领取到多个消息组：

| 接收批次中的位置 | MessageView 变量 | messageGroup | 正文表达的事件 |
|---|---|---|---|
| 0 | `messageView1` | `order-1001` | 订单 1001 创建 |
| 1 | `messageView2` | `order-2002` | 订单 2002 创建 |
| 2 | `messageView3` | `order-1001` | 订单 1001 支付 |
| 3 | `messageView4` | `order-2002` | 订单 2002 支付 |
| 4 | `messageView5` | `order-1001` | 订单 1001 发货 |

五条消息都由同一个消费者组处理，需要保持的是两条消息顺序链：订单 1001 的“创建 → 支付 → 发货”和订单 2002 的“创建 → 支付”。**不同订单不必因属于同一个消费者组而全部串行。**

当前 SDK 默认不开分组加速，会串行整个批次；开启后才把本批拆为两条组内串行、组间可并行的完成链。`messageGroup2MessageViewList` 是这个步骤的临时索引，不是新建消费者组。完整字段传递和方法调用链见[消息组从发送走到消费](04-mq-framework.md#消息组从发送走到消费)，批次范围见[分组加速与跨批次限制](04-mq-framework.md#44-分组加速与跨批次限制)。

最后，消息组也不是 `messageId`：同一个订单的多条消息可以有相同 `messageGroup`，但每条仍有各自的 MQ 消息编号；正文、消息组和消费者组的字符串即使碰巧相同，也不会自动建立绑定关系。

### 2.2 为什么不能一直用 messageId 确认

先分清两个返回结果：

| 发生在哪一步              | 谁创建并返回       | 谁拿到                                      | 对象的用途                   |
|---------------------|--------------|------------------------------------------|-------------------------|
| 生产者发送，Broker 保存成功   | Broker → 生产者 | 生产者拿到 `SendReceipt`                      | 告诉生产者消息编号、所在队列和偏移       |
| 消费者请求领取，Broker 返回消息 | Broker → 消费者 | 消费者拿到 `MessageView`，其中包含 `ReceiptHandle` | 消费者后续确认、续期或报告重试时，带回这份凭据 |

**`ReceiptHandle` 不是生产者发送成功的回执，也不是生产者、Broker、消费者三方关系对象。它是 Broker 为消费者本次领取生成、随后用于校验消费者请求的数据对象。**

例如，消息已经保存在 `broker-a` 的 `events` 主题、队列 0、偏移 0。消费者 A 请求领取，Broker 创建下面的凭据，并随消息返回：

```text
receiptHandle1 = ReceiptHandle {
    messageQueue = { brokerName = "broker-a", topic = "events", queueId = 0 },
    offset = 0,
    deliveryId = "D1"
}
```

`receiptHandle1` 是指向整个对象的变量名，不是对象里的字段；`D1` 才是 `deliveryId` 的示例值。队列与偏移回答“处理哪条消息”，`deliveryId` 回答“带回来的凭据是否还是 Broker 当前认可的那份”。

消费者 A 完成业务后，SDK 向 Broker 发送消费者组 `search` 和凭据 receiptHandle1。Broker 按“消费者组 + 队列 + 偏移”找到处理状态，再校验凭据和期限。**消费者组随请求单独传递，不在本地 `ReceiptHandle` 的三个字段里；凭据也不保存生产者或消费者实例编号。**它不是登录身份凭证。

假设 `hello` 的第一次处理迟迟没有完成。期限到后，同组消费者再次请求领取，Broker 向它返回同一条消息和新凭据：正文、`messageId`、队列偏移都没有变。

此时第一次任务突然恢复。如果只传 `messageId`，Broker 无法判断它报告的是第一次还是第二次处理。当前方案让每次领取拥有不同的 `ReceiptHandle`，服务端只接受当前凭据。

`ReceiptHandle` 可以译为“接收句柄”，本文称“投递凭据”：Broker 用它校验消费者本次领取后的确认、续期等请求，不是业务编号、登录凭证或用户权限系统。

### 2.3 各对象到底装了什么

| 对象或字段           | 当前保存的内容                                                   | 为什么需要                                |
|-----------------|-----------------------------------------------------------|--------------------------------------|
| `Message`       | `topic`、正文 `body`、可选 `messageGroup` 与 `deliveryTimestamp` | 应用要发送的内容，发送前就能创建                     |
| `SendReceipt`   | `messageId`、`messageQueue`、`offset`                       | 发送完成后，告诉生产者消息存在哪里                    |
| `ReceiptHandle` | `messageQueue`、`offset`、`deliveryId`                      | Broker 用队列与偏移找到记录，再核对当前 `deliveryId` |
| `MessageView`   | `messageId`、`Message`、`receiptHandle`、`deliveryAttempt`   | 消费者这次接收到的消息及处理信息                     |
| `MessageDeliveryState` | 当前凭据、再次可见时刻，以及指向本组 MessageConsumeProgress 的引用 | Broker 运行时判断领取身份和期限 |
| `MessageConsumeProgress` | 本组尝试次数、确认状态及死信引用 | 保存本组对原消息的消费事实，不复制一份正文 |

`MessageDeliveryState` 是 Broker 模块的独立运行状态类，内部引用本组的 `MessageConsumeProgress`。**有效期和尝试次数不在本地 `ReceiptHandle` 的三个字段中。**服务端先按凭据里的队列、偏移找到状态，再检查凭据和期限。

```mermaid
flowchart TB
    SendReceipt["SendReceipt<br/>消息甲，events / 0，偏移 0"]
    Store["保存记录：hello<br/>队列与偏移固定"]
    View["MessageView：hello<br/>第 1 次处理，携带H1"]
    Handle["ReceiptHandle<br/>队列：events / 0，偏移：0<br/>deliveryId：D1"]
    State["MessageDeliveryState<br/>当前凭据：receiptHandle1<br/>有到期时刻，尚未确认"]
    SendReceipt -->|发送回执记录消息的保存位置| Store
    View -->|MessageView 包含 ReceiptHandle| Handle
    Handle -->|Broker 按请求中的组以及凭据中的队列和偏移查找状态| State
    State -->|该组的处理状态对应这条消息记录| Store
```

图中连线表示数据关系，不是实际对象跨网络共享。网络两端分别创建 Java 对象。

### 2.4 消费者再次领取原消息时，Broker 更换哪些数据

以下选择一个隔离的超时案例，**暂不自动续期**，不可见时间配置为 100ms；这些时间只用于解释先后关系。

**消费者 A 首次向 Broker 领取消息后，A 的确认期限尚未到达：**

| 消息编号 | 队列         | 偏移 | 正文    | 尝试次数 | 当前 deliveryId | 再次可见时刻 | 已确认 |
|------|------------|----|-------|------|---------------|--------|-----|
| 消息甲  | events / 0 | 0  | hello | 1    | D1            | 100ms  | 否   |

**到 100ms 时 A 仍未确认，原领取已到期；消费者 B 随后领取原消息，Broker 为 B 设置新的 100ms 期限：**

| 消息编号 | 队列         | 偏移 | 正文    | 尝试次数 | 当前 deliveryId | 再次可见时刻 | 已确认 |
|------|------------|----|-------|------|---------------|--------|-----|
| 消息甲  | events / 0 | 0  | hello | 2    | D2            | 200ms  | 否   |

消费者 A 的旧线程携带凭据 receiptHandle1（`deliveryId=D1`）确认时，Broker 发现当前凭据已是 receiptHandle2（`deliveryId=D2`），拒绝旧确认。这只能阻止错误地更新 MQ 进度，不能阻止旧线程继续执行应用代码。

消费者 SDK 向 Broker 申请续期成功后，Broker 也会生成新凭据，但 SDK 不会因此重新调用业务监听器，Broker 也不会增加尝试次数。FIFO 本地重试则增加尝试次数，继续沿用原 `MessageView` 中的凭据，由管理器取得当前有效凭据。因此**消息数、投递次数、监听器执行次数和凭据数量不是同一个数量。**领取后还没执行就超时，也会消耗一次尝试机会。

### 2.5 acknowledge 到底检查、修改什么

沿 [AckMessageProcessor.ackMessage](../broker/src/main/java/com/xhj/mq/broker/processor/AckMessageProcessor.java) 看四步：

1. 校验消费者组，用凭据中的队列与偏移找到 `MessageDeliveryState`。
2. 比较提交的凭据与服务端当前凭据。不一致就拒绝。
3. 如果这个相同凭据已经确认过，直接成功返回；否则 Broker 还要检查消费者的确认期限尚未到达。
4. 将 `acknowledged` 设为 `true`，保存该组的消费进度，再通知等待方；查询确认数量时按这些标记统计。

这让**同一成功确认请求可以重复提交而不重复修改结果**，即请求幂等。已确认的同一凭据重发时直接返回，不再要求其期限仍有效；Broker 仍会拒绝消费者用其他旧凭据确认新一次领取。

客户端随后移除 `ProcessQueue` 中的缓存并解除续期登记。Broker 正文保留，客户端待处理缓存释放：这是两个位置的数据，不能合称“消息被删除”。

## 3. 首次延迟投递

立即消息保存后就能领取；定时消息先保存，再等到指定时间。先分清首次等待，后面再讨论领取后的超时和失败。

### 3.1 发送成功以后，先等到指定时间

假设现在是 12:00:00，文章通知要在十秒后才允许消费。发送时就把 12:00:10 交给 Broker，而不是先让消费者领走，再让消费线程睡十秒。

```java
TopicConfig topicConfig =
        TopicConfig.builder().topicName("events").messageType(MessageType.DELAY).build();
SubscriptionGroupConfig consumerGroupConfig =
        SubscriptionGroupConfig.builder()
                .groupName("search")
                .topic(topicConfig.getTopicName())
                .build();
BrokerConfig brokerConfig =
        BrokerConfig.builder()
                .topic(topicConfig)
                .consumerGroup(consumerGroupConfig)
                .build();

try (BrokerController brokerController = new BrokerController(brokerConfig);
        GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
        ClientManager clientManager =
                BrokerGrpcUtils.createClientManager(
                        Duration.ofSeconds(3),
                        new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
    // 1. 生产者指定首次可领取时间；Broker 按 events 的 DELAY 配置处理。
    Producer producer = new ProducerImpl(clientManager);
    Message message =
            Message.scheduled(
                    "events",
                    "文章 42 已发布".getBytes(StandardCharsets.UTF_8),
                    Instant.now().plusSeconds(10));

    // 2. 发送只等待 Broker 保存成功，不等待十秒到期或消费者完成业务。
    SendReceipt receipt = producer.send(message);
    log.info("延迟消息已保存 messageId={}", receipt.getMessageId());
}
```

这段代码放在带 `@Slf4j` 的类中，只演示发送，未启动消费者；离开 try 块会关闭资源。`BrokerGrpcUtils` 是测试侧的客户端创建工具；完整的等待、到期和消费验证见 [TestDelayedMessageDelivery](../example/src/test/java/com/xhj/mq/broker/TestDelayedMessageDelivery.java)。

`Message.scheduled` 把日期时间转换为 `deliveryTimestamp`，在 Java 模型中保存 **Unix 毫秒**；编码到 proto 的 `delivery_timestamp` 时，转换为 `google.protobuf.Timestamp` 的秒和纳秒。这里的“十秒后”从构造这个时间的时刻计算，包含传输所花的时间，不是收到发送回执后再等十秒。客户端与 Broker 需要校准系统时间；已过去的时间立即放行，未到期的时间必须等待。

Broker 先把正文追加到 CommitLog，并在该队列的工作状态 `messages` 中登记记录；ConsumeQueue 连接逻辑位置与日志字节位置。第一条保存的队列位置是 0，第二条是 1。`readyOffsets` 不存正文，只记录哪些保存位置已经到达首次允许领取时间。比如 `[0]` 表示 Broker 可以开始检查 `messages[0]` 能否交给当前消费组；并不是消费者已经领取或处理了它。

```mermaid
sequenceDiagram
    participant P as 生产者 SDK
    participant B as BrokerController
    participant S as 所选 MessageStore
    participant T as Broker 定时线程
    participant C as 消费者 SDK
    participant L as 业务监听器
    P->>B: 发送正文及十秒后的首次可领取时间
    B->>S: append：追加正文与首次时间
    B->>B: Broker 为已订阅组登记初始消费状态
    B->>S: makeAvailableAt：检查首次时间
    Note over B,S: 本例消息保存在位置 0，时间未到，readyOffsets=[]
    B->>S: save：保存消息与各组状态
    B-->>P: Broker 向生产者返回保存回执
    Note over T: Broker 按需启动一个定时线程
    T->>B: 调用 runDelayedMessageReleaseTask 检查是否到期
    B->>S: releaseDueMessages：十秒到期，向 readyOffsets 加入数字 0
    B->>S: save：保存 readyOffsets 的当前内容
    C->>B: 消费者 SDK 请求领取消息
    B-->>C: Broker 返回原消息与本次领取凭据
    C->>L: SDK 调用业务监听器
    L-->>C: 监听器返回处理结果
    C->>B: SDK 按结果发送 Ack 或稍后重试请求
```

沿同一条“文章 42 已发布”通知观察服务端数据。假设它是队列里的第一条记录，保存位置 `offset = 0`；这个编号来自追加顺序，不是定时时间。

| 观察时刻            | `messages[0]` 中的正文与首次时间                                | `readyOffsets` 的完整内容 | search 组的领取状态  |
|-----------------|--------------------------------------------------------|----------------------|----------------|
| 12:00:00，发送成功   | 正文：文章 42 已发布；`deliveryTimestamp`：12:00:10 对应的 Unix 毫秒值 | `[]`                 | 次数 0，无凭据       |
| 12:00:09，尚未到期   | 与发送后相同                                                 | `[]`                 | 次数 0，无凭据       |
| 12:00:10，到期检查完成 | 与发送后相同，首次时间仍保留                                         | `[0]`                | 次数 0，无凭据       |
| 随后消费者领取         | 与发送后相同                                                 | `[0]`                | 次数 1，有凭据和不可见期限 |

这里没有另外保存一张“定时队列表”。正文已经在 `messages[0]`，记录中还保存 `deliveryTimestamp`。十秒未到，`readyOffsets=[]`，Broker 不把这条消息返回给消费者；十秒到达，Broker 把数字 0 加进去，成为 `[0]`。后续领取请求到达时，Broker 用这个 0 找到 `messages[0]`，再检查该组是否已经确认或仍被其他消费者占用。正文从来没有从一张表移动到另一张表，首次时间也没有被删除。

**到期改变的是“是否可以领取”，不代表已经执行业务。** 消费者尚未上线或工作线程繁忙时，实际处理会更晚。Broker 的单个定时线程每 10 毫秒触发一次存储记录检查；线程调度和网络耗时会增加延迟，不保证精确到某一毫秒执行。

实现见 [MessageStore](../broker/src/main/java/com/xhj/mq/store/MessageStore.java)：

- 每个 `MessageQueueState` 的 `messages` 按 Broker 保存的先后存消息。第一条保存的位置叫 offset 0，第二条叫 offset 1；这不是文件字节位置。到期不复制正文，也不重新分配这些保存位置或 messageId。
- `releaseDueMessages` 找到本轮已经到时间、但位置还没有加入清单的消息，把这些保存位置按本轮到期时间先后追加到 readyOffsets；已有项不重新排序。本例逐次扫描，没有实现优先队列或时间轮优化。
- `receive` 依次取 readyOffsets 中的保存位置，再读 messages 对应的记录。Broker 跳过本组已确认或仍被占用的消息；消费者领取或确认之后，不会从这张清单删除位置。

只看一个生产者、同一队列：先发 `late`（二十秒后才能领取），它保存在 `messages[0]`；再发 `early`（十秒后才能领取），它保存在 `messages[1]`。清单变化是 `[] → [1] → [1,0]`。**Broker 先把后发送的 early 加入领取检查，再加入先发送的 late，保存顺序与允许首次领取的顺序确实可以不同。**

`[1,0]` 的第一个元素存的是数字 1，所以 Broker 先读 `messages[1]`，不是因为“第一个元素”就读 `messages[0]`。两条都满足该组领取条件、且单次请求允许两条时，Broker 返回 early、late；若 early 已被该组确认，Broker 跳过它，只返回 late。因此清单记录的是 **Broker 检查先后**，不能直接等同于某个消费者最终领到哪些消息。完整的逐格对应与 JSON 变化见[延迟消息怎样保存、到期和被领取](05-disk-storage.md#47-延迟消息怎样保存到期和被领取)。 其中先完整走两条都成功的路径；已确认记录怎样被跳过，另见[延迟消息领取后的失败重试与死信](05-disk-storage.md#48-延迟消息领取后的失败重试与死信)。

DELAY 使用普通并发消费，业务完成顺序另由任务调度和耗时决定，不由这个列表保证；DELAY 不与 FIFO 混用。

这条设计对照 RocketMQ 的 [MessageBuilderImpl.setDeliveryTimestamp](../../../sources/rocketmq-clients/java/client/src/main/java/org/apache/rocketmq/client/java/message/MessageBuilderImpl.java)、[HookUtils.transformTimerMessage](../../../sources/rocketmq/broker/src/main/java/org/apache/rocketmq/broker/util/HookUtils.java) 和 [TimerMessageStore](../../../sources/rocketmq/store/src/main/java/org/apache/rocketmq/store/timer/TimerMessageStore.java)：SDK 传首次投递时间；Broker 先转入定时存储，保留真实 Topic 和队列信息；到期后恢复真实目的地，再写入可消费的消息。本例用到期时间扫描和记录位置列表管理到期放行，不复制 RocketMQ 的时间轮或物理文件偏移。选择 JSON 策略时，首次投递时间与放行位置也会保存，重启恢复方式见[存储章节](05-disk-storage.md#5-重启时恢复什么重新建立什么)。`SendReceipt.offset` 始终表示本例的原记录位置。

### 3.2 首次等待与失败重试，为什么不能共用一个字段

首次允许领取的时间属于消息本身，订阅该 Topic 的各消费者组都要等到这个时间。领取后的重试与不可见期限属于某个消费者组，一个组失败不能把其他组一起推迟：

| 时间设置                        | 保存位置                         | 使用的时钟           | 控制的动作                |
|-----------------------------|------------------------------|-----------------|----------------------|
| `Message.deliveryTimestamp` | 消息记录的 `deliveryTimestamp` 字段 | Unix 毫秒日期时间     | 原消息何时首次可以领取          |
| `MessageDeliveryState.availableAt` | 每个消费者组的投递记录                  | Broker 本地单调纳秒时钟 | 当前占用或失败等待何时结束，允许再次领取 |

定时消息到期后，其失败处理与普通消息一致。沿 [BrokerController](../broker/src/main/java/com/xhj/mq/broker/BrokerController.java) 及其 ChangeInvisibleTimeProcessor.changeInvisibleDuration、PopMessageProcessor.receiveMessage 看同一条消息：

```text
首次领取：attempts = 1，handle = 当前凭据
          availableAt = 领取时刻 + invisibleDuration

业务失败，SDK 调用 changeInvisibleDuration(retryDelay)：attempts 仍为 1，Broker 返回替代凭据
                         availableAt = 当前单调时刻 + retryDelay

下一次 receive：未到 availableAt → 跳过
                已到 availableAt → 创建新凭据，attempts = 2
                                  设置新的不可见期限
```

消息位置已经在 `readyOffsets` 中，重试不会把它移出放行列表，也不会重新等待首次时间。日期时钟此后发生回拨，也不改变这次重试期限。`availableAt` 不作为跨 JVM 的绝对日期传输。

达到上限后，Broker 保存本组死信并确认原记录；它不会自动重新发送正文。死信表示原消息的这轮消费已经结束，不是业务成功。

[对应测试 TestDelayedMessageDelivery](../example/src/test/java/com/xhj/mq/broker/TestDelayedMessageDelivery.java) 从“发送十秒后首次投递”开始，依次验证先发晚到期、多个组、并发领取、失败重试和真实 TCP。时间边界用可控时钟推进，不用实际睡十秒；真实定时线程与网络消费另有等待事件的测试。

## 4. 投递超时、自动续期与旧结果

业务正在执行时，MQ 不能仅凭没有收到 Ack 判断消费者已经失败：它可能只是处理得慢。因此采用有限期限，而不是立即重投或永远等待。

### 4.1 不可见时间的作用

消费者 A 领取消息时，Broker 为该消费者组记录本次领取的凭据和到期时间。在这段“不可见时间”内，Broker 不会把同一条消息再次交给该组的消费者，包括 A 自己；其他消费者组有各自独立的处理进度。FIFO 还会根据当前批次限制后续领取。

例如，生产者已经发送 `hello`，Broker 只保存了一条消息记录。下面只看普通消费、同一消费者组，且尚未达到重试上限的情况：

1. A 请求领取，Broker 返回 `hello` 和本次凭据，并设置 10 秒的不可见时间。
2. A 随后断开连接，没有发来处理成功的确认，也没有申请续期。Broker 仍保留原消息。
3. 10 秒到期后，该消息可以被同组消费者再次领取。到期不表示生产者需要补发，也不表示 Broker 立即主动推送。
4. 消费者 B 随后请求领取，Broker 返回同一条 `hello`，为这次领取生成新凭据。消息编号和保存位置不变，本次投递的凭据与尝试次数发生变化。

这就是 **Broker 重新投递已保存的消息**。生产者不参与这一轮重试，Broker 也不因消费超时而追加一份原消息正文；后续领取者可以是 B，也可以是恢复工作的 A。

**没有新增消息记录，不等于业务不会重复执行。**A 可能已经完成业务，只是确认没有到达 Broker；B 再次领取后仍可能把业务做一遍。另外，到期只使旧凭据失效，不会终止 A 的应用线程，A 与 B 可能同时操作业务数据。因此业务仍需考虑幂等和并发更新。

`testExpiredWorkerCanOverlapRedeliveryButCannotAcknowledgeIt` 暂停旧线程，推进到期时间，让第二次投递完成，再释放旧线程。旧线程的确认被拒绝，不能影响新投递；它已经执行过的业务操作不会被 MQ 撤回。

### 4.2 为什么要续期，又为什么不能无限续期

不可见时间短，故障后重新投递快，但正常的慢任务容易提前到期；不可见时间长，慢任务更容易完成，但消费者失去响应后要等很久才能再领。

续期让仍在工作的客户端申请延长当前期限。等待线程池执行的已领取消息也已经开始计时，所以同样要登记续期。续期不表示业务成功，只表示暂时不要重新投递。

SDK 不通过额外 RPC 查询“还剩多久”。`ReceiptHandleManager` 用本 JVM 单调时钟记录首次登记时间和估计期限，接近半个不可见时长时，通过同一个 `changeInvisibleDuration` 请求续期；累计时长不因续期归零。每次成功续期按请求发起前的本地时刻更新估计期限，不把响应传输耗时额外算作服务端授予的时长。

本地估计不是 Broker 的有效性证明：首次领取响应的传输和本地排队可能让估计偏晚，续期响应也可能超时。业务仍可能与过期后的另一消费者重叠；最终由 Broker 校验领取凭据，业务自己保证幂等。这个事实不需要用额外的“校验接口”掩盖。

累计续期上限用于防止一个永远不结束的任务永久占住消息。客户端定时器即使还活着，也不能证明业务线程一定能完成。达到上限后允许期限结束，后续尝试仍可能重复业务操作。

### 4.3 原凭据怎样跟续期后的凭据对应

```text
监听器一直持有：首次收到的 ReceiptHandle
                         ↓ 查找
ReceiptHandleManager：原凭据 → 当前有效凭据
                                      ↓
                     Broker：核对身份和期限，再确认
```

续期时 Broker 生成新凭据，管理器更新映射。以首次凭据“receiptHandle1”为例：

| 位置                                                                        | 续期前     | 续期成功后   |
|---------------------------------------------------------------------------|---------|---------|
| 监听器的 `MessageView.receiptHandle`                                          | receiptHandle1      | 仍为H1    |
| `ReceiptHandleManager.handle2Registration` 中原凭据对应的 `currentReceiptHandle` | receiptHandle1 → receiptHandle1 | receiptHandle1 → receiptHandle3 |
| Broker 的 `MessageDeliveryState.handle`                                           | receiptHandle1      | receiptHandle3      |
| `deliveryAttempt`                                                         | 1       | 仍为 1    |

这个 Map 让正在执行的业务继续使用原来的 `MessageView`，SDK 则在确认前找到新凭据，不需要把续期细节交给业务监听器。客户端确认前通过 `getReceiptHandle` 取本地登记的最新凭据，由 Ack 接口校验；执行前通过 `validateAndGetReceiptHandle` 检查 SDK 本地期限估计；Broker 仍在确认或调整不可见时间时校验真实有效性。直接用续期前的旧凭据请求 Broker 会被拒绝。

精确时间案例 `testRenewalChangesHandleAndHonorsTotalLimit`：首次不可见 100ms，累计最多续到登记后的 250ms。

| 当前时刻  | 操作             | 再次可见时刻 |
|-------|----------------|--------|
| 0ms   | 首次领取           | 100ms  |
| 60ms  | 剩 40ms，不足一半，续期 | 160ms  |
| 120ms | 再次续期           | 220ms  |
| 180ms | 只剩累计上限的 70ms   | 250ms  |
| 250ms | 不能再续；旧凭据过期     | 可重新投递  |

这些值来自案例配置。测试推进可控时钟，不通过睡眠恰好卡在期限边缘。另有 `testConsumerAutomaticallyRenewsRunningMessage` 验证真实后台定时器调用续期，并在原始期限之后成功确认。

续期不增加 `deliveryAttempt`。普通失败安排再次可见后取消本次续期；否则续期会把本应重试的消息一直藏起来。

## 5. 消费者业务执行失败与消费者向 Broker 发送请求失败

短暂故障可能在稍后恢复，所以允许重试；错误正文或程序缺陷也可能一直失败，所以不能无限重试。重试间隔避免失败任务立刻重复占满线程，尝试上限让长期失败的消息退出正常处理流程。

先按“谁执行哪一步失败”分类，不能只写“失败后重试”：

| 哪一步失败或结果不确定                           | 谁负责后续操作                                     | 重做什么，不重做什么                               |
|---------------------------------------|---------------------------------------------|------------------------------------------|
| 生产者向 Broker 发送消息，未收到成功响应              | 生产者应用判断是否再次发送；当前 SDK 不自动重发                  | 再次发送属于新的发送请求，可能重复保存消息，详见第 7.3 节；这不是消费者重试 |
| 普通消费者的业务监听器返回失败或抛异常                   | 消费者 SDK 向 Broker 报告稍后重试，Broker 等到可领取时再返回原消息 | 后续领取者重新执行业务，不要求生产者再次发送                   |
| FIFO 消费者的业务监听器返回失败或抛异常                | 当前消费者 SDK 在期限有效时保留消息，等待后再次调用监听器             | 重做当前消息的业务，暂不执行同一顺序范围内的下一条                |
| 消费者业务已经成功，但向 Broker 发送 Ack 的请求失败或响应丢失 | 当前消费者 SDK 在凭据仍有效时重试 Ack 请求                  | 只重新报告成功，不因这次请求失败重新执行已成功的业务               |
| 消费者失联，没有确认，也没有续期                      | Broker 在期限到达后允许同组消费者再次领取                    | 返回原消息，后续领取者可能再次执行业务；生产者不参与               |

下面第 5.1、5.2 节讲消费者业务失败；第 5.3 节讲消费者向 Broker 报告结果的请求失败。业务没做成功与业务成功但确认没送达，必须分开处理。

### 5.1 普通消费者执行业务失败：SDK 报告重试，Broker 允许再次领取

监听器返回 `FAILURE`、`null` 或抛异常，都按失败处理，原异常可通过 `awaitFailure` 查看。

以 `maxAttempts=3` 为例，`testNormalRetriesUseNewDeliveriesThenDeadLetter` 每次推进 10ms 重试间隔：

| 操作      | 服务端状态                      | 下一步                                  |
|---------|----------------------------|--------------------------------------|
| 首次领取    | 第 1 次，有当前凭据                | 消费者 SDK 调用业务监听器                      |
| 第 1 次失败 | Broker 结束当前凭据的有效期，等待重试间隔结束 | 消费者再次向 Broker 领取原消息；Broker 返回第 2 次凭据 |
| 第 2 次失败 | 等待再次可见                     | 消费者再次向 Broker 领取原消息；Broker 返回第 3 次凭据 |
| 第 3 次失败 | 等待服务端检查                    | Broker 在后续领取检查中保存死信，再确认该组的原记录        |

**不会调用第 4 次监听器。**“最多三次”包含第一次，不是第一次再加三次。

普通失败上报成功后，消费者 SDK 可以移除本地缓存：Broker 已安排这条消息稍后重新领取，**没有确认它已经处理成功**。普通失败只请求调整不可见时间，不把监听器异常摘要上传到 Broker；等待多久、何时转死信由领取状态和次数决定。FIFO 最终转死信请求可以携带诊断文字，不能与普通延期混为同一种请求。`awaitFailure` 则读取 SDK 本地保存的第一条诊断，不读取 Broker 文件，之后重试成功也不会清除它。若一次后台故障真正停止了接收，`close()` 在资源退出后报告停止原因，它可能不是第一条诊断。

如果 `hello` 的监听器**已经成功**，只是 SDK 没收到 Ack 的响应，SDK 遇到临时 RPC 故障只重发 Ack，不重跑监听器。若 Broker 明确拒绝该 Ack（例如凭据已过期），SDK 结束本地领取并释放缓存；Broker 是否已确认要看服务端状态，不能凭客户端释放缓存来判断。

次数限制按投递及本地重试计数，不是监听器调用计数器。消息领取后即使尚未执行就超时，再次领取时次数也会增加。

### 5.2 FIFO 消费者执行业务失败：SDK 先重做当前业务，再执行下一条

FIFO 消费者执行第一条消息的业务失败时，SDK 不先执行同一消息组内的下一条，也不请求 Broker 把原消息追加到队尾。客户端保留这次投递和缓存，延迟后继续处理这条消息；次数增加，监听器持有的原投递凭据不变。

`testFifoRetriesAndDeadLettersPreserveOrder` 的可观察结果为：

```text
正文 1，第 1 次：失败
正文 1，第 2 次：失败
正文 1，第 3 次：成功并确认
正文 2，第 1 次：失败
正文 2，第 2 次：失败
正文 2，第 3 次：失败，保存死信并确认原记录
正文 3，第 1 次：成功并确认
```

三条消息属于同一个消息组。第一条重试成功后允许第二条开始；第二条始终失败，先保存死信并确认原记录，再允许第三条继续。等待本地重试期间仍占缓存容量，也仍需要续期。

如果 Broker 明确拒绝当前消息的结果请求，SDK 不继续执行这条串行链里尚未开始的消息，只释放它们的本地缓存，不向 Broker 确认。未开启加速时，这条链是当前批次；开启加速时，是批次里的当前消息组。Broker 后续按凭据期限与队列规则处理未确认的记录。

具体的代码关系是：`FifoConsumeService.consumeIteratively` 安排当前消息 → `ConsumeService.consume` 创建并提交 Callable → `ConsumeTask.call` 返回业务结果 → `ProcessQueueImpl.eraseFifoMessage` 处理结果并判断本地业务重试。未耗尽次数时，ProcessQueueImpl 调用 `MessageViewImpl.incrementAndGetDeliveryAttempt`，再经 ConsumeService 延迟提交新的 ConsumeTask；消息视图和领取身份不变；**这一步没有“登记下一次次数”的 RPC**。最终失败时，SDK 才通过 `ForwardMessageToDeadLetterQueueRequest.delivery_attempt` 报告本地次数。

例如 Broker 首次返回 M1 时给出起始次数 1，SDK 对它连续处理三次均失败：

| 时刻                  | Broker 保存的领取次数 | SDK 当前视图中的尝试次数 | 是否向 Broker 请求保存死信 |
|---------------------|----------------|----------------|-------------------|
| Broker 第一次返回 M1     | 1              | 1              | 否                 |
| SDK 第一次本地重试         | 仍为 1           | 2              | 否                 |
| SDK 第二次本地重试         | 仍为 1           | 3              | 否                 |
| 第三次业务仍失败，SDK 报告最终次数 | 仍为 1           | 3              | 是，死信诊断记录 3        |

如果第 3 次业务成功，SDK 只发送 Ack，Broker 的确认记录仍保留领取次数 1，也没有死信。**本地视图、服务端领取进度、死信诊断，是三种不同用途的数据，不能要求它们的次数始终相等。**

SDK 在最终报告前退出时，Broker 不知道已经发生了哪些本地重试。领取期限结束后，Broker 可再次返回原消息，并增加服务端领取次数；新 SDK 从响应次数继续尝试。因此这里的上限不是跨消费者崩溃后精确的业务调用总数，应用仍需按业务标识幂等。

### 5.3 消费者向 Broker 发送确认等请求失败：SDK 重发请求

如果监听器已经成功，但确认请求暂时失败，客户端只重试确认请求，**不能再次调用成功过的监听器**。否则一次短暂确认故障就可能让业务重复扣款或重复写索引。

FIFO 最终转死信的请求也遵循这个规则：Broker 已保存“最终次数为 3”的死信，但响应失败时，SDK 仍报告同一个次数 3，不递增成 4，也不再执行业务。Broker 复用同一死信，SDK 随后完成 Ack。等待结果请求期间，当前消息仍未完成，同组后一条业务不能越过它。`testFifoLocalRetriesPreserveDeliveryAndMessageOrder` 验证本地重试没有新领取；`testDeadLetterAndAckFailuresDoNotRepeatBusiness` 验证保存和确认已成功但响应丢失时，只重新报告结果。

确认前只需从 `ReceiptHandleManager.getReceiptHandle` 找到续期后的最新令牌，再让 Broker 校验 Ack。不能每次先查“领取还剩多久”：原 Ack 可能已经成功，此时剩余期限查询会失败，却不代表同一个 Ack 不能幂等重发。业务执行前调用 `validateAndGetReceiptHandle` 检查本地期限估计，拒绝 SDK 已知过期的任务；这不是远端有效性的证明。这两个步骤不能混为一谈。

同理，FIFO 消费者最后一次执行业务失败后，如果 SDK 向 Broker 发送的死信保存请求失败，SDK 只重发保存死信和确认原记录的请求，不再调用业务监听器。凭据失效后，SDK 停止用旧凭据请求；Broker 根据当前状态决定是否允许同组消费者重新领取原消息。

## 6. 次数耗尽与死信处理

假设 `hello` 因处理逻辑错误连续失败。无限重试既浪费资源，也可能让 FIFO 后面的消息一直不能执行；直接丢弃又会丢掉排查依据。因此达到上限后，把它和失败原因保存为**死信（Dead Letter）**，供排查。修复业务问题和决定是否重新发送，属于应用或管理工具职责，不在这份消费者协议中增加管理接口。

“死信队列”是常用术语；当前实现由 Broker 的 `deadLetterId2Record` 索引 `DeadLetterRecord`；记录只保存死信身份、原消息位置和失败原因。JSON 检查点保存这份引用与诊断，不通过消费者协议返回内部记录；正文仍在原 CommitLog 位置。它没有独立的死信服务或自动运行的业务消费者。确认原记录只表示不再通过原记录继续消费，不表示这条消息的业务已经成功。

FIFO 的最终失败原因可以由 SDK 转死信请求携带；普通失败只调整不可见时长，不向 Broker 传 Java 异常。Broker 不能直接读取远端监听器异常。消费者只领取、不确认也不报告原因时，Broker 会在后续领取检查中判断本组领取次数是否耗尽；达到上限时，Broker 保存死信，并把转死信时的诊断写明为“Broker 未收到成功确认，且未取得业务失败原因”，而不猜测业务一定抛出了什么异常。Broker 本地观测和重启恢复都保留这个区别。

### 6.1 谁触发转死信，谁负责保存

**消费者 SDK 可以请求 Broker 保存死信，Broker 也可以在领取扫描中判断是否需要保存死信。无论谁触发，服务端死信都由 Broker 保存，生产者不需要重新发送原消息。**

普通消息和已到首次时间的 DELAY 消息，通常沿下面这条路径处理：

```text
SDK 调用业务监听器，业务处理失败
  → SDK 调用 changeInvisibleDuration，传入重试间隔，通知 Broker 稍后允许该组重新领取原消息
  → 等待重试间隔后，SDK 再次请求领取，Broker 为新领取增加一次处理次数
  → 最后一次业务仍失败，SDK 再次调用 changeInvisibleDuration
  → 后续领取请求到达且等待期已结束，Broker 检查到次数耗尽
  → Broker 保存死信，再确认该组的原记录，不再返回它让业务执行下一次
```

FIFO 通常不反复重新领取当前消息，而是由 SDK 保留当前领取、缓存和顺序关系：

```text
SDK 调用业务监听器，业务处理失败
  → SDK 等待本地重试间隔，再次调用同一条消息的业务监听器
  → 本地尝试耗尽，SDK 请求 Broker 保存死信
  → Broker 保存成功后，SDK 再请求 Broker 确认原消息
  → SDK 结束当前消息的处理链，允许同一顺序范围的后续业务继续
```

FIFO 还有服务端路径：原领取到期后，后续领取扫描按 **Broker 的领取次数**检查上限。若已保存死信但尚未确认，则优先补原记录确认；若还没有死信且领取次数耗尽，Broker 自己保存死信并确认。因此不能说“FIFO 只有 SDK 才能触发死信”。但 SDK 尚未报告的本地次数不在 Broker 中，不能据此断言 SDK 在本地做过三次业务后，Broker 一定立刻知道次数耗尽。

上限始终针对某个消费组对某条消息的处理，但要分清使用哪个计数：普通/延迟消息由 Broker 新建领取时增加；FIFO SDK 在当前视图中本地递增，最终报告。它们都不是 `receive` API 调用总数，空轮询和续期不增加。普通消息设置上限为 3 且三次领取后业务均失败时，后续扫描负责转死信，不会再建立第 4 次业务领取；FIFO 当前有效链在本地耗尽后直接报告最终结果。当前 Broker 的定时线程只检查首次延迟时间，**不后台扫描死信**；没有后续领取请求时，普通消息不会在上限耗尽的瞬间自行转入死信。

为什么 SDK 要报告结果？业务监听器在消费者进程中执行；Broker 不会直接看见它抛出的 Java 异常。SDK 正常运行时报告结果；SDK 失联时，Broker 根据领取期限和已保存的次数处理，而不是要求生产者再发送一份消息。

### 6.2 两个步骤，不是一个事务

```text
Broker 的领取扫描检查服务端领取次数，或 FIFO SDK 检查本地尝试次数，判断已达到上限
  → Broker 保存 DeadLetterRecord（FIFO SDK 正常结束时由 SDK 请求）
  → Broker 确认该组的原记录（FIFO SDK 正常结束时由 SDK 另行请求）
  → Broker 允许消费者继续领取后续消息；SDK 继续执行后续业务
```

`testConsumerRetriesDeadLetterRequestWithoutRepeatingListener` 让真实监听器失败，并分别观察保存与确认请求：

| 当前结果      | 死信记录 | 原消息已确认 | 后续操作         |
|-----------|------|--------|--------------|
| 保存失败      | 无    | 否      | 重试保存，不能确认原消息 |
| 保存成功、确认失败 | 有    | 否      | 保留死信记录，再次确认  |
| 两步完成      | 有    | 是      | 普通消费不再领取原记录  |

本地实现对同一原消息复用已保存的死信记录，避免确认失败时反复追加。这是本模块的去重措施，JSON 策略还会保存这份记录，不代表 RocketMQ 的两步操作具有原子性。

`DeadLetterRecord` 保存原消息位置、最终处理次数和已知失败原因；不另外复制正文。Broker 在领取检查中执行死信保存或确认时若发生异常，会在 `MessageDeliveryState.lastRequestFailure` 保留当前进程诊断，并记录日志；不增加消费者查询接口。

转死信失败时，原消息保持未确认。FIFO 还要保留它对下一批的限制：即使同批前面的消息已经确认，也不能越过这条记录领取后面的消息。`testFifoDeadLetterFailureKeepsQueueBlocked` 通过可控时钟逐步验证这条规则。

### 6.3 死信处理结束后，为什么不自动重跑

消费者 SDK 不自动把死信再次交给普通监听器。Broker 保留死信诊断和原消息位置，供本地观测；当前协议没有死信列表、管理重发或来源回执查询接口。

如果应用决定重新发送，应用应通过生产者的正常 `send` 入口提交新消息。新消息会获得新的 MQ 编号和队列位置，也会按 Topic 的正常订阅关系供各组消费；它不会自动变成“仅原失败组可见”，也不恢复原消息的历史顺序。是否允许重复业务操作，由应用的幂等规则决定。

这与消费失败后重新领取原记录不同：失败重试不追加消息正文，队列位置不变；新的领取凭据和尝试次数由 Broker 更新。

### 6.4 与 RocketMQ 的对应关系和简化边界

这里对照仓库引入的 **RocketMQ 5.5.1、Java SDK 5.2.2 的 gRPC PushConsumerImpl 链路**，不是把所有版本和消费模式归为同一套规则。

1. **服务端次数检查。** 上游 [PopMessageResultFilterImpl.filterMessage](../../../sources/rocketmq/proxy/src/main/java/org/apache/rocketmq/proxy/grpc/v2/consumer/PopMessageResultFilterImpl.java) 检查 `reconsumeTimes >= maxAttempts` 并返回 `TO_DLQ`，这一判断没有限定只处理普通消息；[ConsumerProcessor.filterPopResult](../../../sources/rocketmq/proxy/src/main/java/org/apache/rocketmq/proxy/processor/ConsumerProcessor.java) 随后请求转死信。本例不单独部署 Proxy，把这部分职责放在 `PopMessageProcessor.receiveMessage`。
2. **FIFO SDK 本地重试。** 上游 [ProcessQueueImpl.eraseFifoMessage](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/ProcessQueueImpl.java) 在业务失败且未耗尽次数时，增加 SDK 本地次数并再次提交业务；最终失败时调用 `forwardToDeadLetterQueue`。本例也将这个分支放在 `ProcessQueueImpl.eraseFifoMessage`；ConsumeTask 只调用一次监听器并返回业务结果，FIFO 服务等待队列的结果处理 Future 后才推进。队列实现与上游一样持有所属消费者，并经消费服务重新提交本地业务尝试。
3. **次数并不是两端实时同步的同一个计数器。** 本例与上游一样，只在 SDK 本地递增 FIFO 尝试次数，最终转死信请求才携带 `delivery_attempt`；没有逐次登记的额外 RPC。Broker 仍保存自己的领取次数，死信另存最终报告值。SDK 失联前尚未报告的本地尝试不会自动变成服务端进度，也不能把上游 `reconsumeTimes` 与 SDK `deliveryAttempt` 不加区别地当作同一个字段。
4. **保存成功后再确认。** 上游 [ProducerProcessor.forwardMessageToDeadLetterQueue](../../../sources/rocketmq/proxy/src/main/java/org/apache/rocketmq/proxy/processor/ProducerProcessor.java) 请求 Broker 写入死信，成功后由 Proxy 发起 Ack。本例由 SDK 显式发出“保存死信、确认原消息”两次 RPC；Broker 自己的领取扫描也按这两步执行。两步之间允许部分成功，不能当成一个事务。
5. **死信的物理保存不同。** RocketMQ 的 Broker 会把死信写入 `%DLQ%<消费组>` 主题；本例只保存诊断与原消息位置，不建立独立死信 Topic，也不再追加一份死信正文。完整的操作前后 JSON、正文回查和重启关联见[死信怎样保存在 Broker 和 JSON 中](05-disk-storage.md#46-死信怎样保存在-broker-和-json-中)。

因此，本例保留 `ConsumeTask`、`ConsumeService`、`MessageViewImpl.incrementAndGetDeliveryAttempt` 与 `ForwardMessageToDeadLetterQueue` 等核心概念；本例保留上游消费任务、消费服务和 ProcessQueueImpl 的核心职责及调用关系，省略当前不需要的拦截器扩展。客户端 `forwardMessageToDeadLetterQueue` 对齐 RPC，Broker 的 `forwardMessageToDeadLetterQueue` 只负责保存，仍保留这个精确名称。ProcessQueue 接口与 ProcessQueueImpl 实现保留，消费链继续使用 Guava ListenableFuture；这些简化不改变“任务执行、结果处理、消息缓存、网络请求”之间的职责边界。从各方法 Javadoc 可点击进入本例下一步和上游源码。

## 7. 有确认和重试，为什么业务仍可能重复

### 7.1 消费者已完成业务，但消费者 SDK 的 Ack 未到达 Broker

下面的中断位置无法靠 Ack 消除：

```mermaid
sequenceDiagram
    participant Broker as Broker
    participant First as 消费者 A 的 SDK
    participant FirstBusiness as A 的业务监听器
    participant Second as 同组消费者 B 的 SDK
    participant SecondBusiness as B 的业务监听器
    First ->> Broker: A 的 SDK 向 Broker 请求领取消息
    Broker -->> First: Broker 向 A 的 SDK 返回 hello 和凭据 receiptHandle1
    First ->> FirstBusiness: A 的 SDK 调用监听器处理 hello
    FirstBusiness -->> First: A 的监听器向 SDK 返回 SUCCESS
    First -x Broker: A 的 SDK 向 Broker 发送 Ack，但请求未到达
    Note over First: A 随后失联，无法继续发送 Ack 或申请续期
    Note over Broker: Broker 未收到 A 的 Ack，receiptHandle1 的确认期限到达
    Second ->> Broker: B 的 SDK 向 Broker 请求领取消息
    Broker -->> Second: Broker 向 B 的 SDK 返回原 hello 和新凭据 receiptHandle2
    Second ->> SecondBusiness: B 的 SDK 调用监听器，再次处理 hello
```

如果原消费者 SDK 仍在运行且保留本次处理状态，它会尽量只向 Broker 重发 Ack；如果原消费者已丢失这些状态，后续领取原消息的消费者仍可能再次执行业务。只要 Broker 仍在运行，消息的不可见期限到期后，另一个正在运行或新启动的消费者就能重新领取，不需要先注销旧消费者。旧业务若仍在执行，可能与重新投递后的业务重叠，所以业务幂等仍然必要。

这要求业务能够识别重复事件，并避免再次产生副作用。先看网络上究竟会出现哪几种“重复”，再在第 7.5 节讨论怎样用业务编号、唯一约束与事务实现幂等。

### 7.2 TCP 重传为什么不等于发送两条 MQ 消息

先区分“网络上传了两次”指哪一层。TCP 传输的是有序字节流，不保留应用的消息边界：一条 RPC 消息可能分成多个 TCP 段，多条小消息也可能在一次网络读取中出现。

| 发生的事情                         | 接收方看到什么                      | 会不会因此重复执行业务              |
|-------------------------------|------------------------------|--------------------------|
| TCP 因丢包或确认丢失，重传同一段字节          | TCP 按序列号重组并排除重复字节，向上层交付有序字节流 | 单纯的 TCP 重传不会把同一请求重复交给应用  |
| 应用超时后再次调用 `Producer.send`     | 一次新的 RPC 请求，携带相同或相似正文        | 两次都执行成功，就可能保存两条消息        |
| RPC 框架或代理按策略重试请求              | 新的调用尝试；服务端是否曾执行业务取决于前一次失败位置  | 不能笼统认为安全，必须结合重试规则与方法是否幂等 |
| Broker 向再次请求领取的消费者返回超时未确认的原消息 | 同一条保存记录，再次交给消费者              | 可能重复执行业务，但不需要重新追加原消息正文   |

所以，“两个 TCP 包都到了”和“Broker 收到了两次 SendMessage”不是同一回事。**TCP 负责不重复交付同一段传输字节；它不识别两次合法请求是否表达同一个业务意图。**

确认也要分层：TCP ACK 只确认传输字节的接收，不表示 Broker 已保存消息；`SendReceipt` 表示本例 Broker 已保存记录，不表示消费者业务已完成；消费者 SDK 通过 `acknowledge` 向 Broker 报告本组已完成该消息的业务；Broker 接受确认后，不再向本组消费者返回该消息。三个结果来自不同层，不能相互替代。

### 7.3 发送响应超时：客户端不知道服务端做到哪一步

假设应用要通知“文章 42 的第 7 次变更”，将事件编号 `article-42-change-7` 放进正文。这里的编号由应用生成，当前 `Message` 没有专门的事件编号字段，Broker 也不解析正文。

第一次 `SendMessage` 已在 Broker 保存，响应却没被客户端及时收到。此时生产者只得到超时，不能判断“没有保存”还是“保存了但结果没回来”。超时和取消都不等于回滚服务端已经完成的操作。

为清楚展示偏移，以下假设配置只有一条队列，且最初为空。消息编号用中文标签代替实际随机 UUID。

**第一次请求已执行，但客户端超时：**

| 队列偏移 | Broker 生成的 messageId | 正文中的业务事件编号          | 消费状态    |
|------|----------------------|---------------------|---------|
| 0    | 第一条记录的编号             | article-42-change-7 | 消费者尚未领取 |

**应用主动重新发送相同事件，第二次请求也执行成功：**

| 队列偏移 | Broker 生成的 messageId | 正文中的业务事件编号          | 消费状态    |
|------|----------------------|---------------------|---------|
| 0    | 第一条记录的编号             | article-42-change-7 | 消费者尚未领取 |
| 1    | 第二条记录的编号             | article-42-change-7 | 消费者尚未领取 |

`MessageStore.putMessage` 每次生成新 UUID，再追加记录；它没有按事件编号去重。所以这不是“同一条消息被领取两次”，而是**同一个事件被保存成两条消息**。

当前 `RpcClientImpl` 调用 `disableRetry()`，也不自行重发 `SendMessage`。`testUncertainSendResultsDoNotAutomaticallyResend` 分别验证服务端已追加后返回错误、响应超时两种结果不确定的情况：已保存记录仍存在，SDK 不自动追加第二条。上面的第二张表需要应用主动再次发送，不是这个测试自动执行的行为。

gRPC 的透明重试与按策略重试也要分开理解：透明重试针对框架能判定服务端应用尚未处理的失败；配置的重试策略可允许更多重试情形。当前连接显式禁用这套重试机制，不是只省略重试配置。即使禁用，应用层主动重试造成的重复仍然存在。

### 7.4 请求编号、消息编号和投递凭据各自认什么

**proto 没有 RPC 请求编号，不代表底层没有关联标识。**本模块的一元 gRPC 调用通过 HTTP/2 传输，一次实际调用尝试对应一条 HTTP/2 流，框架用连接内的 **stream ID（流编号）**把响应送回该次调用。这个编号在 HTTP/2 帧头，不在 `Message` 或 `SendReceipt` 的业务字段里。

例如两个线程共用一条连接，同时发送 `hello` 和 `world`。用流编号 1、3 示意两次调用，实际编号由框架分配：

```text
发送 hello → ClientCall → HTTP/2 流 1 → Broker 处理 hello
发送 world → ClientCall → HTTP/2 流 3 → Broker 处理 world

world 的响应先回来：帧头 stream ID = 3 → 找到 world 那次调用 → 完成它的结果
hello 的响应后回来：帧头 stream ID = 1 → 找到 hello 那次调用 → 完成它的结果
```

响应按**连接与流编号**分发，不按先来后到，也不靠 Broker 生成的 `messageId` 猜测属于哪个请求。流编号只要求在同一连接内不复用，不要求所有生产者生成全局唯一编号；多客户端不需要为此共享一把锁。

“同步调用”说的是调用线程等待结果；底层仍由网络收包和结果通知来完成这次等待。使用阻塞 Stub 时，调用线程等对应 Future 完成后返回；使用异步 Stub 时，结果交给这次调用的 `StreamObserver`。它们共用请求与响应的关联机制。服务端调用 `observer.onNext(response)`，也是向当前 RPC 的流回响应，不是另外打开连接来调用客户端的一个服务。

自写 RPC 中采用的“编号找到处理器，处理器完成 Future”与此解决的是同一问题。区别是自写协议自己传编号、维护登记表，gRPC 把这部分放在 HTTP/2 流和调用对象中。具体的 Java 类、同步与异步入口及源码位置，见 [gRPC 请求与响应的关联](03-grpc-usage.md#54-不在-proto-加-requestid响应为什么也不会串)。

能找到等待者，只能保证响应没有交错，不能证明服务端没有重复执行。同一个业务事件在重试时，有些编号要变，有些必须不变：

| 标识                          | 用途与有效范围                                  | 相同事件再次发送时                                     |
|-----------------------------|------------------------------------------|-----------------------------------------------|
| HTTP/2 stream ID            | 在一条 HTTP/2 连接内，将一个 RPC 尝试的请求与响应对应起来      | 新的尝试使用新的流；不同连接可以有相同的流编号                       |
| 自定义 RPC 的 requestId         | 自定义协议中，找到正在等待的 Future 或回调；唯一范围取决于请求表放在哪里 | 通常每次尝试重新分配；不能拿它自动判断业务是否已做过                    |
| 业务事件编号或幂等键                  | 由应用标识一次应当只生效一次的业务操作                      | 对同一次操作的重试保持不变；文章下一次变更使用另一个事件编号                |
| MQ 的 messageId              | 标识 Broker 保存的消息记录；本例每次追加生成 UUID          | 本例重新发送会生成另一条记录的编号；Broker 向消费者再次返回原消息时仍使用原编号   |
| ReceiptHandle 中的 deliveryId | 与队列、偏移一起，区分当前有效的投递凭据                     | 消费者再次领取或向 Broker 申请续期时，Broker 会更换凭据；它不负责生产端去重 |

文章编号 `42` 不能单独作为“只处理一次”的事件编号，否则处理过一次后，后续合法修改也会被忽略。应区分**哪个业务对象**和**这个对象的哪一次操作**。具体使用事件编号、版本号还是其他幂等键，由业务决定。

### 7.5 幂等应该由哪一层实现

幂等是重复执行后的业务效果等同于执行一次，不一定是拒绝所有重复请求，也不要求每次响应内容完全相同。

| 希望避免什么               | 应在哪里实现                           | 当前模块情况                   |
|----------------------|----------------------------------|--------------------------|
| 同一发送操作追加两条 Broker 记录 | 发送协议携带稳定幂等键，Broker 原子地查重并保存记录和回执 | 尚未实现生产端幂等发送              |
| 同一投递的确认请求重复修改状态      | Broker 按凭据校验，并识别已经成功的确认          | 已实现同一当前凭据的重复确认成功返回       |
| 同一事件让数据库计数增加两次、扣款两次  | 业务服务用事件编号、唯一约束、事务或条件更新保证只产生一次效果  | 应用负责；MQ 无法替任意外部数据库完成这一保证 |

例如，消费者要把“文章 42 的变更次数”加一。若采用数据库去重，应在**同一个数据库事务**中插入具有唯一约束的已处理事件记录并更新计数：并发处理同一事件时，只允许一份记录成功；事务失败则两步一起回滚。先在普通 Map 查一下、随后修改数据库，既有并发间隙，也无法应对进程重启。

如果要调用外部扣款接口，本地数据库事务不能顺便提交或回滚远端扣款。需要对方支持同一幂等键，或另外设计结果查询与对账。单独记录一个“已处理”标记不能自动解决跨系统的部分成功。

生产端幂等也不只是放一个去重 Map：必须定义幂等键的作用范围、保留时间、同键不同正文如何拒绝，以及查重、保存消息和保存回执如何保持原子性。客户端重试时应复用原操作的键；每次换新键就失去了去重作用。这些是设计要求，当前教学 MQ 没有实现。

**HTTP 与 RPC 都会遇到“已执行，但响应没收到”的不确定性。**HTTP 的 PUT、DELETE 等方法规定了幂等语义，但服务器仍要正确实现；反复发送任意 POST 不会自动去重。RPC 方法名也不会让框架知道“增加一次”和“设置成指定值”有什么业务区别。通用框架可以提供幂等键、事务或去重机制，最终仍需业务定义哪些请求代表同一次操作。

### 7.6 多个消费者怎样避免同时领取，为什么仍可能重复处理

先区分三个问题：**正常领取时是否重复分配、Broker 在确认期限到达后是否允许同组消费者再次领取、业务副作用是否重复。**它们不能只靠一把锁一起解决。

在支持消费集群的 MQ 中，常见方式有两类，具体采用哪种取决于消费协议：

- 按队列分配：同组消费者分担不同队列；消费者变化时重新分配，并协调旧持有者停止工作与新持有者接管。
- 按消息领取：服务端原子地选中可领取记录，并设置不可见期限；其他领取请求暂时跳过这些记录。期限结束且未确认，允许再交给其他处理者。

不同消费者组各自消费同一条消息，通常是各自完成独立任务，不算同组的重复分配。当前模块启动时配置多个订阅组，正文共享，投递状态按组分开。

本例的底层领取采用第二种思路。假设两个请求并发调用普通消息的 `receive`，队列里只有一条尚未处理的 `hello`：

| 执行步骤                           | Broker 中这条消息的状态            | 两个请求的结果          |
|--------------------------------|----------------------------|------------------|
| 请求到达前                          | 未确认、可以领取                   | 都还没有获得消息         |
| 第一个请求在 `PopMessageProcessor.receiveMessage` 中取得 BrokerController 监视器 | 在同一个临界区内检查状态，写入新凭据、期限和尝试次数 | 第一个请求取得消息        |
| 第二个请求随后进入                      | 不可见期限尚未结束                  | 跳过此记录，取得空列表      |
| 第一次处理未完成，期限已经结束                | 未确认、重新可以领取                 | 后续请求可以获得同一记录和新凭据 |

**Broker 必须把“检查消息是否可领取”和“登记本次领取的凭据与期限”作为一个原子操作。**只用线程安全集合，却把这两步拆开，仍可能让两个线程都认为自己领到了同一条记录。本例持锁完成状态检查、修改及同步磁盘提交；应用的 MessageListener 不在这把服务端锁内执行。

期限结束不等于旧业务线程被杀死：旧线程可能只是执行很慢，新的处理已经开始，旧线程也可能继续运行。Broker 拒绝旧凭据的 Ack，只能防止旧消费者覆盖新一次领取的处理状态，不能撤销它对数据库的修改。`testExpiredWorkerCanOverlapRedeliveryButCannotAcknowledgeIt` 展示了这个区别；最终业务效果仍需上一节的幂等处理。

SDK 通过 `ClientManager.registerConsumer(topic, group, clientId)` 发 Heartbeat RPC；服务端的 `ClientActivity.heartbeat → ClientManageProcessor.heartBeat(group, topic, clientId)` 登记的是一个独立客户端，不是把整个队列独占交给它。同组可以有多个登记；客户端定时重复登记以续租，注销只移除自己的编号。登记失效和消息期限是两回事：**在消费者登记与消息期限之间，Broker 判断原消息能否再次被同组消费者领取时，检查的是消息的确认期限，而不是等待原消费者注销；Broker 仍会检查确认状态、尝试上限及 FIFO 批次限制。**普通消费者甚至可以直接调用 `ClientManager.receive` 拉取；登记用于后台消费者的存活管理，不是鉴权凭证。

以 `broker-a/events/队列0/偏移0` 保存的 `hello` 为例：

| 时刻               | search 组状态   | audit 组状态 | 正文份数 |
|------------------|--------------|-----------|------|
| 发送完成             | 待领取          | 待领取       | 1    |
| search 的客户端甲领取   | 甲持有有效凭据      | 待领取       | 1    |
| search 的客户端乙也领取  | 仍由甲持有，乙拿不到这条 | 待领取       | 1    |
| audit 的客户端领取并确认  | 甲仍在处理        | 已确认       | 1    |
| 甲失联，消息期限结束，乙重新领取 | 新凭据、尝试次数加一   | 已确认       | 1    |
| 乙确认              | 已确认          | 已确认       | 1    |

甲之后拿旧凭据确认会被拒绝。`testConcurrentReceiversAndExpiredDeliveryTakeover` 用可控时钟复现竞争和接管；`testConsumerGroupsAndBrokerReceiptsAreIsolated` 验证跨组确认被拒绝。完整的多客户端入口见[类与多 Broker 的对应关系](04-mq-framework.md#3-多个客户端怎样连接多个-broker)。

死信也属于具体组。若 `search` 处理失败而 `audit` 已成功，Broker 只记录 `search` 的死信，不撤销 `audit` 的成功确认，也不追加只对某组可见的新消息。

### 7.7 怎样理解投递保证

- **至多一次（at-most-once）**：避免重投，但失败时可能没有完成处理。
- **至少一次（at-least-once）**：为避免未完成消息被遗漏而允许再次投递，消费者要面对重复。
- **恰好一次（exactly-once）**：必须先说清保证覆盖什么范围；单靠 MQ 确认不能保证外部数据库、扣款等任意业务恰好执行一次。

本模块展示的是“Broker 在消费者超时未确认时，允许同组消费者再次领取原消息”的处理方式。磁盘存储可恢复已保存状态，但仍有有限尝试、人工接管及没有副本复制的限制。消费者业务完成但 Broker 未记录确认结果时，Broker 仍可能向后续请求的消费者返回原消息，应用仍须防止重复执行业务。

## 8. 把方法放回它要解决的问题

| 方法                                | 谁在什么时刻调用             | 要解决的问题                                      |
|-----------------------------------|----------------------|---------------------------------------------|
| `send`                            | 生产者提交正文              | 把消息交给服务端，返回保存结果                             |
| `receive`                         | 客户端还有缓存余量时           | 消费者 SDK 向 Broker 请求一批消息；Broker 返回消息并登记凭据与期限 |
| `acknowledge`                     | SDK 获得业务成功结果，或死信已保存后 | 消费者 SDK 向 Broker 报告处理完成；Broker 标记本组已确认原记录   |
| `changeInvisibleDuration`         | 续期管理器按本地计时检查         | Broker 校验当前凭据，重新设置本次领取期限并返回替代凭据             |
| `changeInvisibleDuration`         | 普通监听器失败后             | SDK 传入重试间隔；Broker 到期后允许同组消费者重新领取原消息         |
| `incrementAndGetDeliveryAttempt`  | FIFO 业务失败但本地次数未耗尽    | SDK 只递增当前视图，延迟后重新执行业务，不请求 Broker 登记         |
| `forwardMessageToDeadLetterQueue` | FIFO 本地次数耗尽后         | SDK 报告最终次数，请求 Broker 保存死信，再单独 Ack           |
| `forwardMessageToDeadLetterQueue` | 达到尝试上限后              | 保留失败消息和原因，保存成功后再确认原记录                       |

这些方法分开，来源于处理过程中的不同事实：保存成功不代表业务成功，业务成功不代表确认成功，死信保存成功也不代表原记录已确认。把它们混成一个方法返回值，反而会无法处理部分成功的情况。

复习时沿 `hello` 自问：**正文在哪里？当前凭据是什么？什么时候再次可见？业务已经成功了吗？服务端已经确认了吗？**能逐项回答，就能分清下一步应重做业务、重发请求，还是等待 Broker 允许消费者再次领取原消息。

实际类如何保存和调用这些信息，见[MQ 的类、线程与完整调用过程](04-mq-framework.md)。

## 参考依据

- [TCP 规范 RFC 9293](https://www.rfc-editor.org/rfc/rfc9293.html)：有序字节流、序列号与重复数据的处理。
- [HTTP 语义 RFC 9110，第 9.2.2 节](https://www.rfc-editor.org/rfc/rfc9110.html#section-9.2.2)：幂等方法与请求重试。
- [gRPC 重试说明](https://grpc.io/docs/guides/retry/)：透明重试、按策略重试与禁用重试。
- 本地实现：[BrokerController](../broker/src/main/java/com/xhj/mq/broker/BrokerController.java)、[MessageStore](../broker/src/main/java/com/xhj/mq/store/MessageStore.java)、[RpcClientImpl](../client/src/main/java/com/xhj/mq/client/java/rpc/RpcClientImpl.java)。
