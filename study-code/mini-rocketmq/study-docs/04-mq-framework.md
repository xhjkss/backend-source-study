# MQ 的类、线程与完整调用过程

生产者向 Broker 发送 `hello`，Broker 保存消息；消费者 SDK 向 Broker 请求领取消息，再在线程池中调用业务监听器；业务成功后，消费者 SDK 向 Broker 发送 Ack。本章把这条链对应到类、对象数量和线程，再沿 RPC 追踪保存、领取和确认怎样读写模型字段。消息状态为什么这样变化，见[消息投递、确认与失败处理](02-message-delivery.md)。

如果还不熟悉 Proto 字段、生成类、Stub 和 `StreamObserver`，先读 [gRPC 使用：从 Proto 定义到 MQ 远程调用](03-grpc-usage.md)。本章重点放在这些组件怎样与 MQ 的对象、线程和消费流程配合。

## 1. 先运行一条完整消息

### 1.1 创建对象，发送消息，再启动消费

下面是集成测试风格片段，放在带 `@Slf4j`、可抛出 `Exception` 的方法中；`log` 用于观察监听器读到的消息。`BrokerGrpcUtils` 是测试工具，不是应用 SDK API；完整应用用法见 1.3。本例使用独立临时磁盘目录，实验结束后可删除该目录。

```java
Path directory = Files.createTempDirectory("mini-rocketmq-demo-");
MessageStore messageStore = new DefaultMessageStore(directory);
TopicConfig topicConfig = TopicConfig.builder().topicName("events").build();
SubscriptionGroupConfig consumerGroupConfig =
        SubscriptionGroupConfig.builder()
                .groupName("search")
                .topic(topicConfig.getTopicName())
                .build();
BrokerConfig brokerConfig =
        BrokerConfig.builder()
                .messageStore(messageStore)
                .topic(topicConfig)
                .consumerGroup(consumerGroupConfig)
                .build();

MessageListener listener =
        message -> {
            String text =
                    new String(message.getMessage().getBody(), StandardCharsets.UTF_8);
            log.info("TEXT_CONSUMED messageId={} body={}", message.getMessageId(), text);
            return ConsumeResult.SUCCESS;
        };

try (BrokerController brokerController = new BrokerController(brokerConfig);
        GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
        ClientManager sender =
                BrokerGrpcUtils.createClientManager(
                        Duration.ofSeconds(3),
                        new InetSocketAddress("127.0.0.1", grpcServer.getPort()));
        ClientManager receiver =
                BrokerGrpcUtils.createClientManager(
                        Duration.ofSeconds(3),
                        new InetSocketAddress("127.0.0.1", grpcServer.getPort()));
        PushConsumerImpl consumer =
                new PushConsumerImpl(receiver, "events", "search", listener, 2, 16)) {
    Producer producer = new ProducerImpl(sender);
    Message message = new Message("events", "hello".getBytes(StandardCharsets.UTF_8));
    SendReceipt receipt = producer.send(message);

    consumer.start();
    if (!brokerController.awaitAcknowledged("search", receipt, Duration.ofSeconds(5))) {
        throw new IllegalStateException("消息尚未完成确认");
    }
}
```

`GrpcServer.start()` 开始监听，端口 `0` 让系统选空闲端口。创建 `RpcClientImpl` 时只创建面向远端地址的 Channel 与 Stub，不查询或绑定 Topic。`ClientManager` 在首次访问某个 Topic 时通过 `GetConfigRequest.topic` 查询路由，再复用已有通信客户端发送请求。`send` 成功返回表示 Broker 已保存消息；`PushConsumerImpl.start()` 才启动接收与业务消费。

构造 `PushConsumerImpl` 时末尾的 `2` 是消费工作线程数，`16` 是每个队列允许缓存的消息条数；连接的 3 秒是单次 RPC 超时，观察确认的 5 秒是测试等待上限。这些是示例配置，不是消息处理必须耗费的时间。

退出顺序与声明相反：消费者 → 客户端管理器及其通信资源 → 网络服务 → Broker。主机和端口指定通信地址，消息或消费者订阅指定 Topic，路由把二者联系起来；上例用 Broker 的 `awaitAcknowledged` 观察测试结果，不是客户端共享了服务端内存。

### 1.2 同一个 Broker 同时管理三类 Topic

```java
TopicConfig articleTopic =
        TopicConfig.builder()
                .topicName("article-change")
                .messageType(MessageType.NORMAL)
                .queueCount(2)
                .build();
TopicConfig orderTopic =
        TopicConfig.builder()
                .topicName("order-status")
                .messageType(MessageType.FIFO)
                .queueCount(1)
                .build();
TopicConfig timeoutTopic =
        TopicConfig.builder()
                .topicName("payment-timeout")
                .messageType(MessageType.DELAY)
                .queueCount(1)
                .build();
SubscriptionGroupConfig searchGroup =
        SubscriptionGroupConfig.builder()
                .groupName("search")
                .topic(articleTopic.getTopicName())
                .topic(orderTopic.getTopicName())
                .topic(timeoutTopic.getTopicName())
                .build();
BrokerConfig brokerConfig =
        BrokerConfig.builder()
                .brokerName("broker-a")
                .consumerGroup(searchGroup)
                .topic(articleTopic)
                .topic(orderTopic)
                .topic(timeoutTopic)
                .build();
```

这里只创建**一个 `BrokerController`、一个 `GrpcServer` 和一种 `MessageStore`**。生产者向同一个端口发送不同 Topic 的消息，Broker 按消息中的 `topic` 查到相应的 `TopicConfig`，校验消息字段，再在这个 Topic 的队列中选择一条保存记录。

| 配置所在对象                    | 负责哪些设置                                    | 为什么放在这里                              |
|---------------------------|-------------------------------------------|--------------------------------------|
| `BrokerConfig`            | Broker 名称、磁盘存储、总容量和公共消费参数，并汇集 Topic 与订阅定义 | 一个 Broker 的启动配置入口，不代表 Broker 绑定一个默认组 |
| `SubscriptionGroupConfig` | 一个组的 `groupName` 与它订阅的 `topics`           | 一个组可订阅多个 Topic；同一 Topic 可出现在多个组的订阅中  |
| `TopicConfig`             | Topic 名称、消息类型、该 Topic 在本 Broker 上的队列数量    | 普通、顺序和定时 Topic 可以在同一个 Broker 中并存     |
| `Message`                 | 目标 Topic、正文，以及 FIFO 的消息组或 DELAY 的最早可领取时间  | 这些是生产者逐条提交的数据，不是 Broker 的全局配置        |

一个 `RpcClientImpl(host, port, timeout)` 就能向这个地址发送三个 Topic 的请求，构造参数中没有 Topic。`ClientManager` 用 `TopicRouteManager` 分别缓存三个 Topic 的路由，查询、发送、领取和确认均复用该地址的 Channel。

`PushConsumerImpl(clientManager, topic, group, listener, ...)` 明确选择自己订阅的 Topic 和消费者组。例如三个消费者可以共享同一个 ClientManager，但分别订阅文章变更、订单状态和支付超时；它们使用不同的 Topic 路由和消费策略，各有独立的线程与缓存，**不为每个 Topic 另建通信客户端**。

每个 Topic 有独立的轮询位置。文章主题有两个队列，其发送顺序为 Queue 0 → Queue 1 → Queue 0；向订单或支付主题发送消息不会推进文章主题的轮询位置。`ClientManager` 在客户端也为每个 Topic 单独维护跨 Broker 的轮询位置。不同 Topic 可以拥有不同候选节点和消息类型，查询另一 Topic 不会改写已缓存路由。

完整可运行案例见 [TestMultiTopicMessaging](../example/src/test/java/com/xhj/mq/broker/TestMultiTopicMessaging.java)：先在同一服务端验证普通、FIFO、延迟消息，再通过同步信号验证普通监听器并行执行与 FIFO 等待确认，最后验证磁盘恢复。测试不靠睡眠猜测线程先后。

### 1.3 分角色编写应用：Broker、生产者与消费者

前面的单方法示例便于观察整条链路。实际应用不需要把服务端、生产者与消费者写在同一个类中；这里先聚焦一个 Broker、一个普通 Topic 和一个消费者组，发送一条文本通知。下面三个入口分别管理自己的角色和资源：

| 入口                                                                                                                     | 应用编写的内容                                       | 不承担的工作                |
|------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------|-----------------------|
| [BrokerExample](../example/src/main/java/com/xhj/mq/example/broker/BrokerExample.java)                                 | 定义 Topic 与订阅，组装 BrokerController 和 GrpcServer | 不创建生产者或消费者            |
| [ProducerNormalMessageExample](../example/src/main/java/com/xhj/mq/example/producer/ProducerNormalMessageExample.java) | 创建 SDK、构造 Message、调用 Producer.send            | 不接触服务端存储和消费确认         |
| [PushConsumerExample](../example/src/main/java/com/xhj/mq/example/consumer/PushConsumerExample.java)                   | 创建 SDK、选择 Topic/组、注册业务监听器并启动消费                | 不访问缓存 Map、手工拉取或手工 Ack |
| [TextMessageListener](../example/src/main/java/com/xhj/mq/example/consumer/TextMessageListener.java)                   | 解释文本正文，完成本例的输出业务并返回 SUCCESS                   | 不负责网络、调度、续期或确认        |

角色应用与业务监听器位于 `src/main/java/com/xhj/mq/example`，完整 JUnit 案例位于 `src/test/java/com/xhj/mq/example/TestSdkUsage.java`。生产者和消费者只通过公开 SDK API 使用 MQ；`TextMessageListener` 是应用写的业务类，`PushConsumerImpl` 才是 SDK 提供的运行组件。

#### 一次组合案例实际怎样运行

运行 [TestSdkUsage.testProducerAndConsumerUseSdkAcrossIndependentConnections](../example/src/test/java/com/xhj/mq/example/TestSdkUsage.java)，可以在一个调试会话中沿三个角色的真实调用跟下去：

| 阶段    | 直接调用或动作                                                                | 可观察结果                         |
|-------|------------------------------------------------------------------------|-------------------------------|
| 启动服务端 | 创建 `BrokerController`，调用 `GrpcServer.start()`                          | 系统分配实际监听端口                    |
| 启动消费者 | 把监听器传给 `PushConsumerImpl`，调用 `start()`                                 | SDK 登记实例，开始领取                 |
| 发布文本  | 把文本编码成 `Message`，调用 `Producer.send()`                                  | Broker 保存消息后返回 `SendReceipt`  |
| 执行业务  | SDK 工作线程调用 `MessageListener.consume()`                                 | 测试监听器记录收到的正文和线程，再返回 `SUCCESS` |
| 完成确认  | SDK 取得当前凭据并向 Broker 发 Ack                                              | 测试等待 Broker 确认该回执对应的消息        |
| 关闭资源  | 先关闭 `PushConsumerImpl`，再关闭两个客户端，最后关闭 `GrpcServer` 和 `BrokerController` | SDK 停止领取、等待已领取任务结束，再释放网络与存储   |

三个可独立运行的 `Example` 都在各自的 `main` 里直接调用这些 API。完整测试直接调用相同 API，并在测试方法内负责关闭资源。`GrpcServer` 管理网络，不代替调用方关闭 Broker；`PushConsumerImpl` 管理消费线程，不代替调用方关闭客户端。

```mermaid
sequenceDiagram
    participant T as TestSdkUsage 组合入口
    participant S as GrpcServer
    participant P as Producer
    participant C as PushConsumerImpl
    participant L as MessageListener
    participant B as BrokerController
    T->>S: 启动并取得实际端口
    T->>C: 传入业务监听器并启动
    T->>P: 调用 send 提交 Message
    P->>S: SDK 发送 SendMessage RPC
    S->>B: 请求 Broker 保存消息
    B-->>S: 返回保存回执
    S-->>P: 经网络返回响应
    C->>S: SDK 后台线程发送 ReceiveMessage RPC
    S->>B: 请求 Broker 建立本次领取
    B-->>S: 返回正文和凭据
    S-->>C: 经网络返回领取结果
    C->>L: 消费工作线程调用业务方法
    L-->>C: 业务返回 SUCCESS
    C->>S: SDK 发送 AckMessage RPC
    S->>B: Broker 接受确认并保存进度
    T->>B: 测试等待该回执对应的消息已确认
    T->>C: 关闭消费者，再关闭客户端
    T->>S: 关闭网络服务，再关闭 BrokerController
```

上述 Broker 查询是教学观察与测试断言，不是消费者业务必须执行的步骤。业务类仍只负责处理正文并返回结果。

#### 分别启动三个角色

在 IDEA 中直接运行各类的 `main`，**Program arguments 留空**。三个入口使用 [BrokerExample](../example/src/main/java/com/xhj/mq/example/broker/BrokerExample.java) 定义的本地地址 `127.0.0.1:50051`、Topic `notifications` 和消费组 `notification-printer`；要换端口只改 `BrokerExample.PORT`。

| 启动顺序 | 程序                             | 控制台操作                                 |
|------|--------------------------------|---------------------------------------|
| 1    | `BrokerExample`                | 看到 `BROKER_READY` 后保持运行。              |
| 2    | `PushConsumerExample`          | 看到 `CONSUMER_READY` 后等待消息；需要重启时先停止进程。 |
| 3    | `ProducerNormalMessageExample` | 每次运行发送一条 `hello` 后退出；要再发一条就再运行一次。     |

用生产者的 `SEND_SAVED` 和消费者的 `TEXT_CONSUMED` 中相同的 `messageId` 对照同一条消息。前者表示 Broker 已保存，后者表示监听器已处理，Ack 由 SDK 在监听器返回后发送。重复运行生产者时，即使正文相同，每次发送也会得到新的消息编号。

控制台输出由 [logback.xml](../example/src/main/resources/logback.xml) 配置，包含时间、级别、线程名、类、方法和行号。`com.xhj.mq` 默认输出 `INFO`，外部库从 `WARN` 开始；日志只写控制台。

Broker 和消费者的 `main` 创建组件、启动并注册关闭钩子后就返回，不等待控制台输入。gRPC 和 SDK 已经启动的非守护线程让 JVM 继续运行；守护线程反而不能单独让进程保持运行。正常退出时，消费者先关闭 SDK 消费者再关闭连接，Broker 先关闭网络再关闭磁盘存储。实验结束先停止消费者，再停止 Broker；终端可用 Ctrl+C 触发 JVM 正常退出。若强制杀进程，关闭钩子可能不会执行。

也可以在 Broker 仍运行时停止消费者、再发一条消息，然后重启同一消费组：它会领取尚未确认的消息，而不会重新领取此前已确认的消息。关闭 Broker 会清空本例的内存消息和进度。测试仍由操作系统分配端口，不占用示例的固定端口。

#### 按日志跟踪一条消息

让消费者保持在线，再运行一次生产者。先从 `SEND_SAVED` 记下 `messageId`，在 Broker 和消费者的控制台查找同一个编号：

| 在哪一端看        | 关键日志                                                           | 当前发生了什么                                                  |
|--------------|----------------------------------------------------------------|----------------------------------------------------------|
| Broker       | `RPC_SEND_REQUEST` → `BROKER_MESSAGE_SAVED`                    | gRPC 收到发送请求；Broker 完成保存，这时日志才有新 `messageId` 和队列 `offset` |
| Broker       | `BROKER_MESSAGE_CLAIMED` → `RPC_RECEIVE_RESPONSE`              | Broker 给该消费组建立一次领取并保存，日志有领取次数 `attempt`、租期和这批返回条数        |
| 消费者          | `SDK_BATCH_CACHED` → `SDK_LISTENER_START` → `TEXT_CONSUMED`    | SDK 先登记缓存，再由工作线程调用监听器；缓存日志有条数和字节数                        |
| 消费者 → Broker | `SDK_ACK_REQUEST` → `RPC_ACK_REQUEST` → `BROKER_MESSAGE_ACKED` | SDK 用当前凭据确认；最后一行才表示 Broker 已保存该消费组的确认进度                  |
| 消费者          | `SDK_MESSAGE_RELEASED`                                         | SDK 释放本地缓存并记录剩余占用；这行本身不表示 Broker 确认成功                    |

`queue` 包含 Broker 名、Topic 和队列号，再加 `offset` 就能定位原记录。Ack 请求携带的是领取凭据，Broker 日志通过 `queue + offset` 关联原记录，不会为补一个 `messageId` 再读存储，也不输出原始凭据。三个进程的日志可能交错，按同一消息的编号或队列位置串联，不按谁的控制台先显示判断先后。

失败路径也能沿事件往下读：`SDK_LISTENER_FAILED` 表示业务没有成功；普通消息通过 `changeInvisibleDuration` 调整再次可领取时间，`BROKER_INVISIBLE_DURATION_CHANGED` 记录本次变更，FIFO 的 `SDK_FIFO_RETRY_SCHEDULED` 表示 SDK 本地再次安排业务。`SDK_RESULT_RPC_RETRY` 只重试向 Broker 上报结果的请求。Broker 还有保存死信和延迟放行的状态日志。要观察拒绝状态和实际续期，可给相应类开 `DEBUG`；要看每个 RPC（包括空轮询、不可见期调整和消费者心跳），再给 `GrpcMessagingApplication` 开 `TRACE`，无需把它们放进默认输出。

#### 为什么这里没有消费者注解

当前参考的 [RocketMQ Java SDK PushConsumerExample](../example/src/main/java/com/xhj/mq/example/consumer/PushConsumerExample.java) 通过 Builder 注册 `MessageListener`；本例通过 PushConsumerImpl 构造器注册相同职责的回调。注解式消费者由额外的容器整合层扫描类、创建消费者并管理生命周期；注解本身不替代拉取、线程池与确认。

本例直接展示这些组装步骤：应用入口负责创建与关闭 SDK，业务类实现 `MessageListener`。不添加没有实际扫描或生命周期实现的注解。

独立消费者的 `TextMessageListener` 把正文输出到控制台；组合测试的监听器把正文记录下来以便断言。两者都实现 `MessageListener`，都由 `PushConsumerImpl` 调用，Ack 不需要应用自己发。

## 2. 类、对象与线程怎样配合

先分清**构建模块**与**运行角色**。目录 `mini-rocketmq` 聚合四个模块，本身不编译一份重复的 Java 代码：

```mermaid
flowchart TD
    example["example：角色程序与集成测试"] --> client["client：应用 SDK"]
    example --> broker["broker：Proxy、核心处理器与存储"]
    client --> common["common：一份 proto、共享消息值与路由"]
    broker --> common
```

`client` 不依赖 `broker`，Broker 也不依赖 SDK；两端只依赖 common 中的协议和值模型。common 不依赖任一端。这样另一个应用只引入 SDK 就能连接服务端，不会带进 CommitLog、检查点或 Gson。真实网络会重新构造对端对象，Java 模块依赖不等于跨网络共享对象。

| 模块      | 保留的职责                                                              | 为什么单独存在                       |
|---------|--------------------------------------------------------------------|-------------------------------|
| common  | service.proto 及唯一生成输出、Message/MessageQueue/ReceiptHandle 等共享值、公共转换 | 避免两端各自生成一份协议或通过依赖 Broker 取得模型 |
| client  | API、Producer/PushConsumer 实现、ProcessQueue、RPC、SDK 异常               | 应用只需要发送与消费，不需要服务端内部状态         |
| broker  | Proxy Application/Activity、Broker Processor、持久化模型、磁盘存储             | 服务器修改状态并落盘，不依赖应用 SDK          |
| example | 三个角色的 main、业务监听器、JUnit 集成测试与测试工具                                   | 展示两端如何组合，不把测试依赖反向带入 SDK       |

RocketMQ Java SDK 本身区分 client-apis/client 等模块，本例为精简构建将其 API/实现放在一个 client 模块，但包职责保持对应；Proxy 与 Broker 同进程，本例放在同一 broker 模块，仍保留两层职责。不复制未实现的集群/发现模块。

### 2.1 对象关系

下面画的是对象的持有或调用关系，网络边单独标明协议。每个消费者订阅范围内的服务端队列对应一个 `ProcessQueue`，数量由该 Topic 的路由决定。

```mermaid
flowchart TB
    producer["Producer：调用管理器<br/>选择节点发送消息"] --> manager
    manager["ClientManager：按远端地址管理通信客户端"] -->|管理器查询 Topic 路由| routes["TopicRouteManager：按 Topic 缓存 TopicRouteData"]
    manager -->|管理器选择目标地址并调用 RPC| rpc["每个远端地址 1 个 RpcClientImpl：Channel + Stub"]
    routes -->|路由管理器复用通信客户端查询 GetConfig| rpc
    subgraph client["消费侧：一个 PushConsumerImpl，订阅一个 Topic 和一个组"]
        consumer["PushConsumerImpl：独立唤醒队列、接收线程、工作池、定时器"]
        cache["ProcessQueueImpl：每个订阅队列的缓存与结果处理"]
        service["1 个 ConsumeService：组织批次和业务提交"]
        listener["MessageListener：应用提供的业务回调"]
        handles["1 个 ReceiptHandleManager：原凭据 → 最新凭据"]
        consumer -->|消费者创建并持有队列缓存| cache
        consumer -->|消费者创建并持有消费调度对象| service
        consumer -->|消费者创建并持有凭据管理器| handles
        task["ConsumeTask：每次业务创建一个 Callable"]
        service -->|消费服务创建并提交任务| task
        task -->|业务任务在工作线程调用应用监听器| listener
        service -->|服务将业务结果交给队列处理| cache
        cache -->|缓存请求管理器<br/>按队列领取消息| manager
        cache -->|队列经消费者异步接口<br/>确认或报告失败结果| manager
        service -->|业务开始前校验当前领取| handles
        handles -->|凭据管理器请求管理器按凭据查询或续期| manager
    end
    rpc -->|通信客户端通过 Protobuf 和 gRPC 经 TCP 请求服务端| network
    subgraph server["服务侧：独立网络与请求线程"]
        network["GrpcServer：监听 TCP"] --> endpoint["GrpcMessagingApplication：服务入口与响应出口"]
        endpoint --> activity["GrpcMessagingActivity / 各业务 Activity：适配协议请求"]
        activity --> processor["Broker Processor：执行发送、领取、确认"]
        processor --> broker["1 个 BrokerController：装配处理器，共享状态与锁"]
        broker -->|Broker 按 Topic 名称查找定义和队列| topics["多个 TopicConfig：每个 Topic 各有类型与队列"]
        broker -->|Broker 持有磁盘存储| store["DefaultMessageStore：CommitLog + ConsumeQueueStore + StoreCheckpoint"]
        broker -->|Broker 按需启动定时线程| brokerTimer[Broker 定时线程：检查消息的最早可领取时间]
        brokerTimer -->|Broker 定时线程向存储登记已到期记录的位置| store
        broker -->|Broker 按组名保存订阅定义| subscriptions["多个 SubscriptionGroupConfig：组名及其订阅的 Topic"]
        subscriptions -->|Broker 只为已订阅队列建立本组进度| progress["每个组 1 个 ConsumerGroupState：已订阅队列的领取与确认状态"]
        broker -->|Broker 持有批次管理器，内部按组和队列隔离| order["1 个 QueueLevelConsumerManager：各组 FIFO 当前批次"]
    end
```

`Producer` 和 `PushConsumerImpl` 都使用 `ClientManager`，单节点和多节点没有两套上层用法。管理器持有按远端地址区分的 `RpcClient`，当前实现是 `RpcClientImpl`；它们不会固定绑定某个 Topic。`BrokerController` 装配服务端处理器，不实现客户端连接接口；存储测试直接调用其 Processor，消费者测试则经真实 gRPC 连接访问它。

`ReceiptHandleManager` 位于 `client.java.impl.consumer` 包，保存当前消费者的凭据映射。它借鉴 RocketMQ Proxy 的续期职责，但这里由客户端定时器驱动，不额外运行 Proxy 进程。`ReceiptHandleManager` 的对象锁只防止本消费者的续期与确认互相穿插，服务端仍独立检查凭据是否有效。

| 类                                    | 主要职责                                                                   |
|--------------------------------------|------------------------------------------------------------------------|
| `GrpcServer`                         | 管理服务端监听、IO 线程和请求线程池                                                    |
| `GrpcMessagingApplication`           | 继承生成服务基类，经 Activity 取得结果后统一写回响应                                        |
| `ClientManager`                      | 以地址管理通信客户端，按消息 Topic 或队列身份选择目标节点；多个 Topic 可复用同一通信客户端                   |
| `TopicRouteManager`、`TopicRouteData` | 按 Topic 缓存队列、Broker 到地址的映射及消费策略；不创建 Channel                            |
| `ConsumerGroupState`                 | 保存一个消费者组已订阅队列的逐条运行状态；FIFO 批次另由 QueueLevelConsumerManager 管理            |
| `RpcClientImpl`                      | 为一个远端地址管理 Channel、Stub、IO 与回调线程，并组织请求、转换响应                             |
| `ProtocolValueConverter`             | 两端共用的消息、队列与时间值转换，不处理字节编解码                                              |
| `ClientProtocolConverter`            | 客户端转换器把协议响应转为 `SendReceipt` 和 `MessageView`                            |
| `BrokerProtocolConverter`            | 服务端结果转为协议响应，不暴露内部投递状态                                                  |
| `MessageListener`                    | 应用实现 `consume`，返回 `ConsumeResult`；SDK 再决定确认或重试                         |
| `Message`                            | 不可变的主题、正文、可选 `messageGroup`；数组在传入和读取时复制                                |
| `MessageStore`                       | 追加正文、分配消息编号和队列偏移，限制保留容量                                                |
| `BrokerController`                   | 在同一把锁内校验并更新投递状态，不在锁内执行业务                                               |
| `DefaultMessageStore`                | CommitLog 追加正文、ConsumeQueue 索引位置、StoreCheckpoint 保存消费进度                |
| `ProcessQueue` / `ProcessQueueImpl`  | 接口与实现分开；实现管理领取缓存和结果处理，限制条数和字节并在处理结束后移除                                 |
| `ConsumeService` / `ConsumeTask`     | 前者安排批次并提交业务任务；后者作为 Callable 返回一次 ConsumeResult，结果处理交给 ProcessQueueImpl |
| `StandardConsumeService`             | 每条消息独立提交                                                               |
| `FifoConsumeService`                 | 前一条业务及确认结束后才安排下一条，开启分组加速时按组分别等待                                        |
| `QueueLevelConsumerManager`          | 当前批次还有有效的未确认投递，就不允许领取下一批                                               |
| `ReceiptHandleManager`               | 定期续期，在确认前把原凭据转换为最新凭据                                                   |

对象数与队列数、客户端数有关，不与业务记录数一一对应；各个 `ProcessQueue` 共用同一个消费线程池。

### 2.2 哪些是包含关系，哪些是接口关系

假设只有一个 Broker、一个 Topic 和一个消费者组，配置 **2 个服务端队列、2 个独立生产客户端、1 个消费客户端、2 个消费工作线程**。发送 10 条还是 100 条消息，不会据此创建 10 个或 100 个消费者。

| 所属位置                 | 对象及数量                                                                    | 与消息的关系                                   |
|----------------------|--------------------------------------------------------------------------|------------------------------------------|
| 两个发送方                | 各 1 个 `Producer`、1 个 `ClientManager` 和 1 个 `RpcClientImpl`               | 一个 Producer 可以连续发送多条消息                   |
| 服务端                  | 1 个 `GrpcServer`、1 个 `GrpcMessagingApplication`、1 个 `BrokerController`   | 一套服务接收所有这些连接的请求                          |
| Broker 内             | 1 个选定的 `MessageStore`、1 个 `QueueLevelConsumerManager`                    | 消息存储与 FIFO 当前批次分别负责；同一管理器内部按组、队列隔离       |
| Broker 内的两个队列        | 每条正文记录对应本组的 1 个 `MessageDeliveryState`；`MessageStore.getMessage` 经 ConsumeQueue 定位 CommitLog，再解码得到 `StoredMessage` | 本例单消费者组下，正文与处理状态按相同队列偏移对应                |
| 消费方                  | 1 个 `ClientManager`、1 个 `RpcClientImpl`、1 个 `PushConsumerImpl`           | 一个后台消费者负责两个队列，不是每条消息一个消费者                |
| PushConsumerImpl 内   | 2 个 `ProcessQueue`                                                       | 每个服务端队列对应一个客户端缓存，每个缓存可以包含多条消息            |
| PushConsumerImpl 引用  | 1 个应用提供的 `MessageListener`                                               | 可以被多个工作线程调用，不能把共享成员变量当成每条消息独有的数据         |
| PushConsumerImpl 内   | 1 个 `ReceiptHandleManager`、1 个具体 `ConsumeService`                        | 所有队列共用；NORMAL、DELAY 使用普通并发实现，FIFO 使用顺序实现 |
| PushConsumerImpl 启动后 | 1 个接收线程、1 个消费线程池（最多 2 个工作线程，按需创建）、1 个单线程定时器                                      | 两个队列共用工作池，线程数不由消息条数决定                    |

`MessageQueue` 只是“Broker 身份 + 主题 + 队列编号”的描述对象。真正的记录由服务端选定的 `MessageStore` 实现保存；`ProcessQueue` 是客户端已经领取、但尚未完成处理的缓存。两者都叫 Queue，但不是同一块内存。

下面区分接口、继承和持有关系。虚线空心三角表示实现接口，实线空心三角表示继承；菱形边表示持有对象。ClientManager 是调用编排者，不实现远端通信接口。

```mermaid
classDiagram
    class RpcClient {
        <<interface>>
    }
    class ConsumeService {
        <<abstract>>
    }
    RpcClient <|.. RpcClientImpl
    ClientManager "1" *-- "1..*" RpcClient : 按远端地址管理
    ClientManager "1" *-- "1" TopicRouteManager : 查询路由
    TopicRouteManager "1" *-- "0..*" TopicRouteData : 按 Topic 缓存
    ConsumeService <|-- StandardConsumeService
    ConsumeService <|-- FifoConsumeService
    class PushConsumer {
        <<interface>>
    }
    class ProcessQueue {
        <<interface>>
    }
    class ConsumeTask {
        +call() ConsumeResult
    }
    PushConsumer <|.. PushConsumerImpl
    ProcessQueue <|.. ProcessQueueImpl
    PushConsumerImpl "1" *-- "1" ConsumeService : 选择消费模式
    PushConsumerImpl "1" *-- "1..*" ProcessQueueImpl : 按队列创建
    ProcessQueueImpl --> PushConsumerImpl : 持有所属消费者
    ConsumeService ..> ConsumeTask : 创建并提交一次业务
    ConsumeTask --> MessageListener : 同步调用
    StandardConsumeService --> ProcessQueue : eraseMessage
    FifoConsumeService --> ProcessQueue : eraseFifoMessage
```

#### Topic、远端地址与 TCP 连接分别对应什么

假设 broker-a 的地址是 `127.0.0.1:18080`，承载 events、logs；broker-b 的地址是 `127.0.0.1:18081`，只承载 events。一个 ClientManager 保存两份 Topic 路由，但只管理两个地址的通信客户端：

| Topic 路由 | 队列所在 Broker | 路由得到的远端地址         | 复用哪个通信客户端           |
|----------|-------------|-------------------|---------------------|
| events   | broker-a    | `127.0.0.1:18080` | 第一个 RpcClientImpl   |
| events   | broker-b    | `127.0.0.1:18081` | 第二个 RpcClientImpl   |
| logs     | broker-a    | `127.0.0.1:18080` | 仍是第一个 RpcClientImpl |

这些关系在源码中分成两张映射：`topic2Route` 保存 Topic 路由，`endpoint2RpcClient` 保存远端地址对应的通信客户端。TopicRouteData 中的 `brokerName2Endpoint` 将队列携带的逻辑 Broker 名称转换为实际访问地址。**Topic 不出现在 TCP 四元组里，查询新 Topic 也不会新建 Channel。**

RpcClientImpl 持有一个 ManagedChannel 和生成的 Stub；Channel 管理底层传输和重连，不等于一个终身固定的 Socket。TCP 四元组属于实际连接，HTTP/2 stream ID 在这条实际连接内区分 RPC，具体见 [gRPC 的流编号](03-grpc-usage.md#55-stream-id-由谁生成多线程为什么不会分到相同编号)。

源码入口：[ClientManager](../client/src/main/java/com/xhj/mq/client/java/impl/ClientManagerImpl.java)、[TopicRouteManager](../client/src/main/java/com/xhj/mq/client/java/route/TopicRouteManager.java)、[TopicRouteData](../common/src/main/java/com/xhj/mq/model/route/TopicRouteData.java)、[RpcClient](../client/src/main/java/com/xhj/mq/client/java/rpc/RpcClient.java)。

再把服务端与客户端保存的数据按位置对应：

| 位置                                                        | 为 `hello` 保存什么               | 谁能修改                                                     |
|-----------------------------------------------------------|------------------------------|----------------------------------------------------------|
| 服务端 `MessageStore.getMessage` 返回的 `StoredMessage`         | Broker 分配的消息编号与不可变 `Message` | 保存和读取使用同一种记录；确认不改正文                                      |
| 存储记录的 `deliveryTimestamp`                                 | Broker 最早允许消费者领取消息的绝对时间      | 定时线程扫描到期且未放行的记录，再登记放行位置                                  |
| 服务端 `MessageStore.readyOffsets(queue)`                    | 已放行的原记录位置                    | Broker 立即登记普通消息的位置，定时消息到期后再登记；Broker 处理 Ack 时不删除位置       |
| 服务端 `ConsumerGroupState`                                  | 某组已订阅队列的逐条运行状态               | 同组客户端通过 Broker 操作；FIFO 批次另由 QueueLevelConsumerManager 管理 |
| 服务端 `MessageDeliveryState` 与其引用的 `MessageConsumeProgress` | 当前凭据、期限、次数、确认状态和失败信息         | Broker 校验请求后修改                                           |
| 客户端 `ProcessQueueImpl.handle2Message`                     | 原投递凭据 → 接收到的 `MessageView`   | 接收后放入；本次处理结束或失效后移除                                       |
| 客户端 `ReceiptHandleManager.handle2Registration`            | 原凭据 → 最新凭据及首次登记时间            | 接收时登记、续期后更新、结束后移除                                        |
| 应用 `MessageListener`                                      | 本次收到的消息和处理上下文                | 应用执行业务，不直接修改服务端投递状态                                      |

因此不需要为每条消息重新创建 Store、Broker 或管理器；变化的是它们内部的记录。客户端的两个 Map 也不能合并理解：一个保存待处理消息，一个跟踪凭据续期。

源码入口：[消息模型](../common/src/main/java/com/xhj/mq/model/message)与[客户端连接接口](../client/src/main/java/com/xhj/mq/client/java/rpc/RpcClient.java)、[Broker 与存储](../broker/src/main/java/com/xhj/mq/broker)、[消费者与管理器](../client/src/main/java/com/xhj/mq/client/java/impl/consumer)。

定时主题还有一个 Broker 自己的单线程定时器，第一次保存未到期消息时启动，直到 Broker 关闭时停止。它只把到期记录加入可消费列表，不执行监听器，也不替消费者确认。完整数据变化见[首次延迟投递](02-message-delivery.md#31-发送成功以后先等到指定时间)。

#### 包结构与阅读入口

手写包以 `com.xhj.mq` 为根；模块划清依赖，包划清职责。不是给各层再套一个 model 目录。

| 模块      | 包                                                 | 主要入口与职责                                                                                        |
|---------|---------------------------------------------------|------------------------------------------------------------------------------------------------|
| common  | model.message / model.route                       | 共享消息、领取凭据、发送回执、路由值，不启动线程或访问文件                                                                  |
| common  | protocol / protocol.converter                     | proto 生成类型和 ProtocolValueConverter；不解释 Broker 私有状态                                             |
| client  | client.apis.producer / client.apis.consumer       | Producer、PushConsumer、MessageListener 等应用契约                                                    |
| client  | client.java.impl.producer                         | ProducerImpl：路由、选节点、构造请求、解释发送结果                                                                |
| client  | client.java.impl.consumer                         | PushConsumerImpl、ProcessQueueImpl、ConsumeService、ConsumeTask：领取、缓存、业务执行与结果处理                   |
| client  | client.java.impl / client.route / client.java.rpc | ClientImpl 的等待/状态边界、ClientManagerImpl 的地址管理、TopicRouteManager 的路由缓存、RpcClientImpl 的 FutureStub |
| client  | client.java.message                               | MessageViewImpl：在共享领取内容上增加 SDK 本地次数与业务异常                                                       |
| client  | client.apis / client.java.exception               | checked ClientException 与具体 SDK 异常                                                             |
| client  | config / model.consumer / protocol.converter      | ConsumerConfig、ConsumeResult 与客户端字段转换                                                          |
| broker  | proxy.grpc.v2 及 producer/consumer/client/common   | Application → Activity 契约与分派 → 各操作 Activity，协议响应与 Proxy 错误                                     |
| broker  | broker / broker.processor / broker.consumer       | Controller 装配、各 Processor 状态操作、FIFO 当前批次管理                                                     |
| broker  | store / store.queue / store.codec / store.config  | DefaultMessageStore、CommitLog、队列索引、JSON codec、磁盘配置                                             |
| broker  | model.store / model.consumer                      | 可恢复的消费进度与记录、运行期领取/心跳等状态；不导出给 SDK                                                               |
| broker  | config / protocol.converter / proxy.common        | 服务配置、服务端转换和 ProxyException/ProxyExceptionCode                                                  |
| example | example/src/main/java                             | 分角色程序与应用监听器，只调用公开 SDK/Broker 入口                                                                |
| example | example/src/test/java                             | 对应职责的 TestXxx 与必要 support 工具，集成验证两端                                                            |

**只有一组根级 model 包，但不是一个模块拥有全部模型。** 共享值在 common，SDK 本地状态在 client，Broker 私有保存/运行状态在 broker；不存在 client.model.model 这样的多层命名。相同包前缀用于归类，不代表同一个 Java 类在不同模块重复定义。

消息正文只定义一次 `Message`。`StoredMessage` 是 Broker 分配编号后的保存记录，`MessageView` 是一次领取返回的内容与凭据；SDK 的 `MessageViewImpl` 额外记录本地执行次数与真实业务异常，因此不是只换后缀的重复值对象。跨网络后，SDK 不持有服务器的 StoredMessage 或 MessageConsumeProgress。

MessageConsumeProgress 保存本组对原消息的进度，MessageDeliveryState 引用它并补上进程内领取身份和时间。两者在 Broker 内引用同一进度，避免每次操作复制整组数据；落盘时正文走日志、进度走检查点。

### 2.3 哪个线程执行哪一步

```mermaid
sequenceDiagram
    participant App as 生产者应用线程
    participant Sender as 生产者连接
    participant Server as Broker 的请求线程
    participant Receiver as 消费者 SDK 接收线程
    participant Worker as 消费者 SDK 工作线程
    participant Timer as 消费者 SDK 定时器
    App->>Sender: 应用线程调用 Producer.send 发送 hello
    Sender->>Server: 生产者连接向 Broker 发送 SendMessage 请求
    Server-->>App: Broker 保存消息，向生产者返回发送回执
    Timer->>Receiver: SDK 定时器唤醒本地接收线程，检查能否继续领取
    Receiver->>Server: SDK 接收线程向 Broker 发送 ReceiveMessage 请求
    Server-->>Receiver: Broker 向 SDK 返回消息正文、尝试次数和领取凭据
    Receiver->>Receiver: SDK 接收线程先登记凭据，再缓存消息
    Receiver->>Worker: SDK 接收线程向工作线程池提交消费任务
    Worker->>Worker: SDK 工作线程运行 ConsumeTask.call 调用 MessageListener
    Timer->>Server: SDK 定时器按本地计时向 Broker 申请调整不可见时间
    Worker->>Server: 监听器返回 SUCCESS 后，SDK 向 Broker 发送 AckMessage 请求
    Server-->>Worker: Broker 向 SDK 返回确认结果
    Worker->>Worker: SDK 释放本地缓存，唤醒接收线程继续领取
```

- **服务端 Netty IO 线程：**处理连接和网络读写；解码后由独立的请求线程池调用 Broker。
- **客户端 Netty IO 与 gRPC 回调线程：**每个 `RpcClientImpl` 自己创建，不与服务端共用。
- **接收线程：**发起领取请求、缓存、提交，不执行应用监听器。
- **消费线程池：**保证 ConsumeTask 中的应用业务在工作线程执行；线程数控制同时工作的数量，不直接定义 FIFO 顺序。服务的结果回调交给 ProcessQueueImpl；消费者异步接口将阻塞结果 RPC 提交到工作池。directExecutor 回调不保证固定线程，但监听器业务和结果 RPC 通常交给工作池；领取 RPC 由接收线程等待，心跳和续期 RPC 由定时线程等待。
- **同步完成回调：**Guava 回调使用 `MoreExecutors.directExecutor()`，不自动切线程。当前业务和结果请求由消费执行器运行；结果结束后通常由同一个工作线程释放缓存并推进 FIFO。若登记回调时 Future 已完成，也可能由登记回调的接收线程推进下一条的任务提交，不在该线程直接执行业务。上面的时序图展示常见的工作线程完成路径，不能把它当成固定线程绑定。接收线程仍不直接执行应用监听器。
- **单个定时线程：**检查续期、唤醒接收、提交延迟重试，不执行慢业务。此简化版本使用阻塞 RPC，因此一次续期请求会占用该定时线程，适合小规模教学。

#### 从同族名称找到资源、循环和单次任务

同一个 PushConsumerImpl 持有接收线程、消费工作池和消费者定时器。名字中的共同词根表示相关职责，后缀表示角色，不代表它们是同一种对象：

```text
receiveThread：普通 Java Thread
  └─ runReceiveEventLoop：持续接收的循环方法
       ├─ receiveLoopEnabled：是否继续接收的控制条件
       └─ receiveSignalQueue：空轮询后等待的本地唤醒标记

consumeWorkerExecutor：消费者拥有的共享工作线程池
  ├─ ConsumeService.consume：立即或延迟提交 Callable
  └─ PushConsumerImpl 的异步结果请求：在专用任务中等待 FutureStub 结果并检查 Status

ConsumeTask：一次业务尝试
  └─ call：调用 MessageListener，返回 ConsumeResult

ProcessQueueImpl：领取缓存与结果处理
  ├─ eraseMessage：普通消息确认或请求 Broker 安排重新领取
  ├─ eraseFifoMessage：FIFO 本地业务重试、确认或最终转死信
  └─ evictCache：移除本地缓存与续期登记，通知接收与关闭等待方
```

一次领取可以经历多个 `ConsumeTask.call()`：FIFO 每次尝试由 ConsumeService 创建一个新任务，但消息视图、原领取身份和本地尝试次数沿同一结果链衔接。任务不持有执行器、队列缓存或 Broker 客户端。

consumerTimer 的实际类型为 ScheduledExecutorService，配置为一个调度工作线程；consumeWorkerExecutor 的线程数由 `ConsumerConfig.consumeWorkerThreadCount` 决定。两种消费策略接收的是同一个 PushConsumerImpl 创建并注入的资源，不为每条消息、每个缓存或每次重试再创建线程池。

```text
consumerTimer
  ├─ 周期执行 runHeartbeatAndReceiptRenewalTask
  │    ├─ 向 Broker 发送本消费者实例的心跳
  │    ├─ receiptHandleManager.renewExpiringReceiptHandles：按需续期即将到期的领取
  │    └─ 通知接收循环重新检查消息
  └─ 一次性延迟业务提交或发起异步结果请求，不直接执行监听器或阻塞结果 RPC
```

周期回调每次执行一轮，由 `heartbeatAndReceiptRenewalInterval` 控制固定延迟；不是在方法内部再建立一个长期 while 循环。当前心跳和续期直接调用阻塞 RPC，会占用这个唯一调度线程，所以也可能推迟其他重试任务的到期提交。配置间隔不是毫秒级执行保证。

Broker 的延迟消息资源是另一组对象，与这个客户端定时器不共享：

```text
startDelayedMessageReleaseTimerIfNeeded
  → delayedMessageReleaseTimer
    → 每轮 runDelayedMessageReleaseTask
      → MessageStore.releaseDueMessages：把已到首次时间的原 offset 加入 readyOffsets
      → saveBrokerState：保存已发生的变化
```

`DELAYED_MESSAGE_RELEASE_CHECK_INTERVAL_MILLIS` 是上述任务的检查周期，不是每条消息的等待时长。每条消息何时首次可领，仍由 Message.deliveryTimestamp 决定。Timer 字段是调度资源，EventLoop/Task 是现有方法的职责名称，没有额外的 Timer 或 EventLoop 包装类。

网络资源也按实际类型区分：GrpcServer 的 acceptEventLoopGroup 接收连接，ioEventLoopGroup 处理网络读写，requestExecutor 执行 RPC 服务方法；RpcClientImpl 的 ioEventLoopGroup 管网络读写，rpcTaskExecutor 承担 gRPC 回调及 offload 工作。它们与 receiveThread、consumerTimer 和 consumeWorkerExecutor 相互独立，不能把网络回调线程当成应用业务线程。 两处同名 ioEventLoopGroup 各自创建、各自关闭；PushConsumerImpl 与 ConsumeService 共用 consumerTimer，ProcessQueueImpl 经所属消费者取得同一个调度器；ConsumeTask 不持有它。共同词根表明职责相关，是否同一实例仍要看组装代码。

每个 PushConsumerImpl 自己的 `BlockingQueue<Boolean>` 只保存**该消费者本地**的唤醒通知。ClientManager 和 RpcClientImpl 不持有这个队列；共享通信资源的消费者不会取走彼此的唤醒信号。服务端不会把 Java 队列或对象引用交给客户端。客户端定时发起短轮询，空批次后等待下一次本地通知；本例未实现 RocketMQ 的长轮询。

### 2.4 一条消息为什么对应多个模型

生产者交给 MQ 的是“要处理什么”；Broker 还要记录“存在哪里”；消费者领取后，又需要证明“这一次领取是否仍然有效”。三个问题的有效期不同，所以不能只用一个对象包办。

仍看正文为 `hello` 的普通消息，Topic 为 `events`，消费者组为 `search`。下文把某次运行的消息编号简写为 `M1`，队列记为 `Q=(broker-a, events, 0)`，首次领取令牌简写为 `receiptHandle1`。实际编号、令牌由程序生成；这些代号不是要求填入配置的固定值。

```mermaid
classDiagram
    class Message {
        String topic
        byte[] body
        String messageGroup
        Long deliveryTimestamp
    }
    class StoredMessage {
        String messageId
    }
    class SendReceipt {
        String messageId
        long offset
    }
    class MessageView {
        String messageId
        int deliveryAttempt
    }
    class ReceiptHandle {
        long offset
        String deliveryId
    }
    class MessageQueue {
        String brokerName
        String topic
        int queueId
    }
    StoredMessage --> "1" Message : message
    MessageView <|-- MessageViewImpl
    class MessageViewImpl {
        Throwable consumeThrowable
    }
    MessageView --> "1" Message : message
    MessageView --> "1" ReceiptHandle : receiptHandle
    SendReceipt --> "1" MessageQueue : messageQueue
    ReceiptHandle --> "1" MessageQueue : messageQueue
```

图中的普通箭头表示字段引用；空心三角箭头表示 MessageViewImpl 继承 MessageView。`MessageView` 并不是 `Message` 的子类。图内只列本对象的标量字段，引用字段写在箭头上；例如 `StoredMessage` 的完整内容就是 `messageId + message`。

| 对象                                | 本例内容                                               | 谁创建、谁使用                            | 为什么不能互相替代                                    |
|-----------------------------------|----------------------------------------------------|------------------------------------|----------------------------------------------|
| `Message`                         | `topic=events`，`body=hello` 的 UTF-8 字节；另两项为 null   | 应用构造，Broker 保存，监听器读取               | 只有内容，没有 Broker 分配的编号、保存位置或领取资格               |
| `StoredMessage`                   | `messageId=M1`，引用 Message                          | MessageStore.putMessage 创建，存储读取返回它 | 表示已经保存的记录，不代表任何消费者已经领取                       |
| `SendReceipt`                     | `M1 + Q + offset=0`                                | 存储追加时创建，Broker 保存成功后返回生产者          | 证明保存结果；不含当前领取令牌，不能拿它确认消费                     |
| `ReceiptHandle`                   | `Q + offset=0 + deliveryId=receiptHandle1`                     | Broker 为一次领取创建，SDK 用它请求续期或确认       | 同一条原消息可以先后产生 receiptHandle1、receiptHandle2；凭据不是消息编号                  |
| `MessageView` / `MessageViewImpl` | `M1 + Message + ReceiptHandle + deliveryAttempt=1` | Broker 组装共享视图，SDK 转换器重建自己的实现       | SDK 实现另外保留本地重试次数和业务异常，不把 Throwable 传给 Broker |
| `MessageQueue`                    | `broker-a + events + 0`                            | Broker 和客户端各自构造                    | 只是队列身份，不是保存正文的 List，也不是 TCP 连接               |

`Message` 的四个字段分别参与不同步骤：`topic` 选择 Topic 配置与候选队列，`body` 供业务读取并参与容量计算，FIFO 的 `messageGroup` 使同组消息路由到同一队列，DELAY 的 `deliveryTimestamp` 指定首次允许领取的 Unix 毫秒时间。普通消息的后两项为空；一条消息不能同时使用 FIFO 分组与首次延迟时间。消息类型由 Topic 决定，`MessageType.NORMAL/DELAY/FIFO` 不是消息处理的三个先后状态。

**这些模型主要保存事实，不负责组织线程。** Getter、Setter、Builder、构造参数检查以及字节数组的防御性复制，不等于又执行了一次发送或消费。`Message.getBody()` 返回副本是为了防止调用方改坏已保存的内容；`MessageViewImpl.incrementAndGetDeliveryAttempt()` 只修改当前 SDK 视图，不会暗中发送 RPC。

磁盘读取会重新解析不可变 `Message`，不保证与发送参数是同一个 Java 对象。跨网络后，客户端收到的是重建对象，不能用 Java 的 `==` 判断它是否就是服务器内存中的对象；对应的是编号、内容和位置等值。字段转换器负责在本地对象与 Protobuf 生成对象之间搬运这些值，Protobuf/gRPC 负责字节编解码与传输，二者不是同一职责。见 [BrokerProtocolConverter](../broker/src/main/java/com/xhj/mq/protocol/converter/BrokerProtocolConverter.java) 与 [ClientProtocolConverter](../client/src/main/java/com/xhj/mq/protocol/converter/ClientProtocolConverter.java)。

源码入口：[Message](../common/src/main/java/com/xhj/mq/model/message/Message.java)、[StoredMessage](../broker/src/main/java/com/xhj/mq/model/store/StoredMessage.java)、[MessageView](../common/src/main/java/com/xhj/mq/model/message/MessageView.java)、[ReceiptHandle](../common/src/main/java/com/xhj/mq/model/message/ReceiptHandle.java)。

### 2.5 RPC 入口与 Broker 操作怎样对应

Application 持有 `GrpcMessagingActivity`，当前实现 `DefaultGrpcMessagingActivity` 持有各操作 Activity。Activity 持有同一个 BrokerController，通过它取得 Processor。**Controller 是装配与共享状态入口，Processor 才执行对应操作**，不再让 Controller 暴露一套与 Processor 重复的业务转发方法。

| 分区      | RPC                                 | Activity                        | Broker 核心入口                                          |
|---------|-------------------------------------|---------------------------------|------------------------------------------------------|
| 配置查询    | getConfig                           | RouteActivity                   | Controller 只读配置/路由                                   |
| 消息发送    | sendMessage                         | SendMessageActivity             | SendMessageProcessor.sendMessage                     |
| 消息领取    | receiveMessage                      | ReceiveMessageActivity          | PopMessageProcessor.receiveMessage                   |
| 消费确认    | ackMessage                          | AckMessageActivity              | AckMessageProcessor.ackMessage                       |
| 失败延期/续期 | changeInvisibleDuration             | ChangeInvisibleDurationActivity | ChangeInvisibleTimeProcessor.changeInvisibleDuration |
| 死信转移    | forwardMessageToDeadLetterQueue     | ForwardMessageToDLQActivity     | SendMessageProcessor.forwardMessageToDeadLetterQueue |
| 心跳/注销   | heartbeat / notifyClientTermination | ClientActivity                  | ClientManageProcessor.heartBeat / unregisterClient   |

Application 的各接口采用相同模式：**调用 Activity → 在 Future 完成时写回响应**；Default Activity 只按接口分派。具体 Activity 采用 **读取并校验请求 → 转换输入并调用 Processor → 生成响应**。Processor 采用 **在共享锁内校验当前状态 → 修改并保存 → 返回结果**。有些只读方法无需锁或保存，不为追求表面一致而增加空步骤。

例如 Ack 与 changeInvisibleDuration：对应 Activity 都先读取 group/token，将 token 解析为 ReceiptHandle，再调用相应 Processor，最后构造带 Status 的响应。前者确认本组进度，后者允许本组消费者稍后重新领取，不能把两者当成同一种业务结果。

当前具体 Activity 直接调用同步的本地 Processor，并在返回前正常或异常完成自己的 `CompletableFuture`；没有再把 Processor 提交到另一套线程池。Application 随后注册 `whenComplete` 时，结果通常已经可用，可以在当前 Broker 请求线程继续写回 Observer。这个 Future 是响应完成契约，不是“用了 Future 就另起线程”。客户端 FutureStub 的网络 Future 则由 gRPC 在响应/传输结束时完成，两者不是同一个对象。

协议层和核心层不合并：生成 request/observer 不进入保存模型；Store、FIFO 批次与领取进度不暴露到网络。各类中同类方法按长等号职责区排列，先读外层稳定流程，再进入当前操作的细节。

源码入口：[GrpcMessagingApplication](../broker/src/main/java/com/xhj/mq/proxy/grpc/v2/GrpcMessagingApplication.java)、[DefaultGrpcMessagingActivity](../broker/src/main/java/com/xhj/mq/proxy/grpc/v2/DefaultGrpcMessagingActivity.java)、[SendMessageActivity](../broker/src/main/java/com/xhj/mq/proxy/grpc/v2/producer/SendMessageActivity.java)、[SendMessageProcessor](../broker/src/main/java/com/xhj/mq/broker/processor/SendMessageProcessor.java)。

#### 怎样点击对照 RocketMQ 的 Activity 骨架

这不是本例自创的三层命名。固定版本 RocketMQ 中实际存在以下结构，本例保留其角色与持有关系：

| 本例入口                                                                                                               | 官方源码                                                                                                                            | 对照重点                               |
|--------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------|------------------------------------|
| [GrpcMessagingApplication](../broker/src/main/java/com/xhj/mq/proxy/grpc/v2/GrpcMessagingApplication.java)         | [官方 Application](../../../sources/rocketmq/proxy/src/main/java/org/apache/rocketmq/proxy/grpc/v2/GrpcMessagingApplication.java) | 持有 Activity 契约，调用操作并集中写回结果         |
| [GrpcMessagingActivity](../broker/src/main/java/com/xhj/mq/proxy/grpc/v2/GrpcMessagingActivity.java)               | [官方 Activity 接口](../../../sources/rocketmq/proxy/src/main/java/org/apache/rocketmq/proxy/grpc/v2/GrpcMessagingActivity.java)    | 定义请求处理入口；不是 proto 生成的服务基类          |
| [DefaultGrpcMessagingActivity](../broker/src/main/java/com/xhj/mq/proxy/grpc/v2/DefaultGrpcMessagingActivity.java) | [官方默认分派](../../../sources/rocketmq/proxy/src/main/java/org/apache/rocketmq/proxy/grpc/v2/DefaultGrpcMessagingActivity.java)     | 实现接口，init 组装各 Activity，同名操作分派到相应对象 |

在 IDEA 中，每个类的 Javadoc 可跳到官方类；Default 的字段可跳到官方同名字段；方法旁先给出官方方法，再给出本例下一步。例如沿 sendMessage 阅读：

```text
本例 GrpcMessagingApplication.sendMessage
  → 本例 GrpcMessagingActivity.sendMessage
  → 本例 DefaultGrpcMessagingActivity.sendMessage
  → 本例 SendMessageActivity.sendMessage
  → 本例 SendMessageProcessor.sendMessage
```

前四处分别能点击到官方对应的方法，因而可以逐层核对，而不是从一张总图猜测内部关系。接收、确认、续期、死信报告、心跳与注销同样提供这种双向对照入口。

**骨架对应不等于签名、协议与所有功能都相同。** 方法旁明确区分：

- **同名核心操作**：sendMessage、ackMessage、changeInvisibleDuration、forwardMessageToDeadLetterQueue、heartbeat、notifyClientTermination。本例省略 ProxyContext 等参数，使用自己的精简请求/响应。
- **响应形态简化**：官方 receiveMessage 将 StreamObserver 传入 Activity，支持服务端流式返回；本例返回一个包含消息批次的 unary 响应 Future。它们的接收职责对应，返回契约不是原样复制。
- **职责改写**：本例 getConfig 参考官方 RouteActivity.queryRoute 的 Topic 路由查询职责，同时返回本例需要的消费配置，不是官方名为 getConfig 的 RPC。
- **精简边界**：发送、领取、确认、调整不可见期、转死信和客户端管理沿官方 Activity 组织；路由查询合并本例必需配置。只读诊断保留在 Broker 本地，不向消费者 SDK 添加管理 RPC。

官方的具体 Activity 还继承 AbstractMessagingActivity，并调用 MessagingProcessor；本例裁剪设置、通道、鉴权、生命周期聚合及远程 Remoting/集群适配，直接进入同进程 Broker 的 Processor。Future 在这里表示结果容器，不保证另起一个线程；当前请求线程可以先完成处理，再完成这个 Future。

响应出口也可以继续对照：Application.writeResponse → ResponseBuilder.buildStatus / ResponseWriter.write → writeResponse → isCancelled。对应类与方法都保留 Javadoc 源码链接，业务错误与传输错误的边界仍按 [2.7](#27-错误怎样跨过这几层) 阅读。

### 2.6 Broker 的 synchronized 到底保护什么

假设两个请求线程同时为 search 组领取 Q 的 offset=0。只给 Map.put 加锁不够：两个线程仍可能先读到“未领取”，然后各自生成凭据。需要互斥的是**检查状态 → 建立领取 → 修改次数 → 保存结果**这一整段。

```mermaid
sequenceDiagram
    participant A as 请求线程甲
    participant B as 请求线程乙
    participant P as 同一个 PopMessageProcessor
    participant C as 同一个 BrokerController 监视器
    A->>P: receiveMessage
    P->>C: synchronized brokerController 获锁
    B->>P: 另一 receiveMessage 请求
    Note over B,C: 乙等待同一 Controller 锁，不是另一个 Processor 锁
    Note over A,C: 甲登记 receiptHandle1 和期限，增加次数并保存检查点
    P-->>A: 返回结果并释放锁
    P->>C: 乙随后获锁，重新检查当前进度
    P-->>B: offset 0 仍被占用，本次不返回它
```

| 位置                        | 锁对象与约定                          | 原因                                   |
|---------------------------|---------------------------------|--------------------------------------|
| Application / Activity    | 不给协议入口自身加监视器锁                   | request、observer 和局部 Future 是本次调用的对象 |
| 各 Processor 的状态操作         | synchronized (brokerController) | 不同处理器共享同一份状态，不能每个 Processor 锁自己      |
| Controller 的统计、观察、关闭、到期扫描 | synchronized 实例方法或同一监视器         | 与处理器读写同一状态，保存边界必须一致                  |
| 三参数 receiveMessage        | 委托四参数核心入口                       | 只补默认字节预算，不在锁外修改状态                    |
| 固定配置和路由                   | 构造完成后只读，不取状态锁                   | 读取配置不等于对运行存储有访问保证                    |
| 内部辅助 / saveBrokerState    | 调用方已经持有 Controller 锁            | 保持检查、修改和磁盘保存不可穿插                     |
| 构造恢复                      | 发布对象前由构造线程独占                    | 验证恢复状态并 start 存储完成后才启动网络             |

` synchronized(brokerController)` 与 Controller 内的 `synchronized(this)` 是同一把锁。Java 监视器可重入，正常返回或异常退出都会释放；不是手工 lock/unlock。磁盘日志/索引 force 和进度检查点保存在这把锁内，这是本例简化的一致性边界，不是 RocketMQ 完整的细粒度存储并发设计。业务监听器在客户端工作线程运行，不占这把锁。

解析 token 与确认是两个阶段：之间可能续期，因此 AckMessageProcessor 必须再次核对令牌和期限。锁不会冻结时钟，消费者还需要给网络耗时留余量。

`awaitAcknowledged` 是测试观察方法，不是 SDK 拉消息。它在 Controller 的监视器上循环检查目标组与回执；timedWait 暂时释放锁，确认保存后 notifyAll 唤醒它。其他消息确认也可能触发唤醒，所以必须重新检查条件，不能把被唤醒等同于目标已确认。

### 2.7 错误怎样跨过这几层

| 边界                | 当前类型                                                                        | 后续处理                                                  |
|-------------------|-----------------------------------------------------------------------------|-------------------------------------------------------|
| Processor / Proxy | ProxyException + ProxyExceptionCode，参数错误等                                   | Activity 完成异常 Future；Application 经 ResponseBuilder 解释 |
| 正常 RPC 响应         | 协议 Code/Status                                                              | 与成功相同的响应类型；客户端先查状态再读成功字段                              |
| SDK API           | checked ClientException 与 BadRequest/NotFound/InternalError/ProxyTimeout 子类 | 应用捕获或声明；凭据失效通过业务 responseCode 区分                      |
| 无正常响应的网络失败        | Future 的原始 gRPC cause                                                       | ClientImpl 等待边界保留 cause；responseCode 为 -1，不伪造业务响应     |
| 本地业务异常 | MessageViewImpl.consumeThrowable | 普通失败只请求调整不可见时间；FIFO 最终转死信时可传诊断文字 |

两端不共享同一个 Java 异常基类。异常的层次与 RocketMQ 的 Proxy、协议状态、SDK 错误分工对应；本例不复制尚未使用的全部错误码。完整状态表、截止时间和重试区别见 [gRPC 的结果边界](03-grpc-usage.md#63-三种结束不要混在一起)。

## 3. 多个客户端怎样连接多个 Broker

先把数量说清楚：下面案例有两个生产者、两个属于 `search` 的消费者，以及两个服务端节点。为了展示实例独立性，四个使用者各自创建 ClientManager，其中各有两个地址的 RpcClientImpl。生产者和消费者也可以共享 ClientManager；共享时消费者的唤醒、缓存和线程仍独立。服务端各有一份 Store，不共享正文列表或对象锁。

```mermaid
flowchart LR
    subgraph senders[生产者：独立客户端]
        ProducerA[生产者甲及自己的 ClientManager]
        ProducerB[生产者乙及自己的 ClientManager]
    end
    subgraph brokers[两个独立服务端]
        BrokerA[broker-a：GrpcServer + BrokerController]
        BrokerB[broker-b：GrpcServer + BrokerController]
    end
    subgraph receivers[search 组：两个独立消费者]
        ConsumerA[消费者甲：自己的连接、接收线程和工作池]
        ConsumerB[消费者乙：自己的连接、接收线程和工作池]
    end
    ProducerA -->|生产者甲向 broker-a 发送 SendMessage 请求| BrokerA
    ProducerA -->|生产者甲向 broker-b 发送 SendMessage 请求| BrokerB
    ProducerB -->|生产者乙向 broker-a 发送 SendMessage 请求| BrokerA
    ProducerB -->|生产者乙向 broker-b 发送 SendMessage 请求| BrokerB
    ConsumerA -->|消费者甲向 broker-a 发送领取、确认、续期请求| BrokerA
    ConsumerA -->|消费者甲向 broker-b 发送领取、确认、续期请求| BrokerB
    ConsumerB -->|消费者乙向 broker-a 发送领取、确认、续期请求| BrokerA
    ConsumerB -->|消费者乙向 broker-b 发送领取、确认、续期请求| BrokerB
```

图中箭头表示客户端向目标 Broker 发起请求；Broker 通过同一次 RPC 返回结果。各客户端拥有自己的通信资源，同一 Channel 上可复用多次 RPC；箭头不表示每次请求新建 TCP 连接。可直接运行 [TestMultiBrokerMessaging](../example/src/test/java/com/xhj/mq/client/java/impl/TestMultiBrokerMessaging.java) 的 `testTwoProducersAndTwoConsumersShareTwoBrokers`。测试先让两个生产者各发送四条，再启动两个独立 `PushConsumerImpl`，等待两个实例都进入监听器后放行，最后核对全部确认。

### 3.1 发送到哪里，确认又回到哪里

两个 Broker 都配置 `topic=events`，各有队列 0。按 `brokerName` 排序后，普通消息在节点之间轮询，目标节点再选择本地队列。一次 SendMessage 只写一个节点，不同时向两边保存。

**`MessageQueue` 是可传给客户端的队列身份，不是装消息的集合。**它包含 `brokerName + topic + queueId`。在一个 Broker 内部，调用方确实已经知道所属节点；但客户端汇集多个 Broker 的队列后，不能再依赖服务端的对象包含关系。

| 客户端持有的队列身份              | 消费者应向谁请求领取或确认 |
|-------------------------|---------------|
| `(broker-a, events, 0)` | broker-a 的连接  |
| `(broker-b, events, 0)` | broker-b 的连接  |

若两项都只剩 `(events, 0)`，客户端就无法区分。`ClientManagerImpl.getRpcClientByQueue` 先按 Topic 取得路由并核对完整队列身份，再用 `brokerName` 查到地址，最后从 `endpoint2RpcClient` 取得通信客户端。`brokerName` 是逻辑名称，不是 IP、端口，也不是一个嵌入的 Broker 对象；客户端连接另行保存网络地址。消息正文仍由服务端的 `MessageStore` 保存。

例如生产者甲顺序发送 `created`、`edited`，在每节点只有一条队列时，保存结果是：

| 所属 Broker | topic  | queueId | offset | 正文      |
|-----------|--------|---------|--------|---------|
| broker-a  | events | 0       | 0      | created |
| broker-b  | events | 0       | 0      | edited  |

两个位置的 `queueId`、`offset` 相同，但不是同一条记录。`MessageQueue` 必须包含 `brokerName`。领取 `edited` 后，`ReceiptHandle` 带着 `broker-b` 的完整队列身份；`ClientManager.acknowledge` 找到 `broker-b` 的连接，再提交确认。续期、重试、死信也遵循这个规则。

FIFO 发送先对 `messageGroup` 的 UTF-8 字节做 SipHash，再对节点数量取模，得到固定节点；节点内部按已有的一致性哈希公式选队列。前一步参考 SDK 的 `PublishingLoadBalancer`，后一步参考 Proxy 的 `SendMessageActivity`。本例候选列表由固定地址上的 Topic 配置查询得到，再按 Broker 身份排序，并未复制 RocketMQ 的路由发现和故障规避设施。

访问同一 Topic 的生产者必须使用相同地址配置并得到相同候选节点集合。两个生产者同时发送同一消息组时，MQ 保存的是请求实际到达服务端的先后；业务若要求“创建一定先于修改”，生产者仍需协调发送先后，不能靠两个互不相干的线程推断业务顺序。

`TopicRouteData` 是 SDK 在发请求前使用的查询结果，不保存消息正文。它的字段分为三组：

| 字段                                                               | SDK 在什么步骤使用                                                    |
|------------------------------------------------------------------|----------------------------------------------------------------|
| `topic / messageQueues / brokerName2Endpoint`                    | 用 Topic 找可用队列，再把队列的 brokerName 换成远端地址，交给 ClientManager 复用通信客户端 |
| `messageType / consumerGroups`                                   | PushConsumerImpl 启动时核对订阅组，并按 NORMAL/DELAY 或 FIFO 选择消费服务        |
| `maxMessageBytes / maxAttempts / invisibleDuration / retryDelay` | 分别用于校验客户端缓存是否装得下单条消息、FIFO 本地尝试上限、续期检查阈值与配置校验、本地失败重试等待时间        |

这些值由 TopicRouteManager 汇集 GetConfig 响应、检查各节点是否一致后保存。`TopicRouteData` 的构造器主要复制并固定集合，不在那里发 RPC；持有路由也不表示已持有消息。源码入口：[TopicRouteData](../common/src/main/java/com/xhj/mq/model/route/TopicRouteData.java)、[TopicRouteManager](../client/src/main/java/com/xhj/mq/client/java/route/TopicRouteManager.java)。

### 3.2 为什么每个组都要有自己的状态

两个组都订阅 `events`：`search` 维护搜索数据，`audit` 记录审计。`broker-a` 保存一条 `hello`，消费前的逻辑内容如下：

| 容器                                              | 保存的内容                                       |
|-------------------------------------------------|---------------------------------------------|
| `messageStore`                                  | 队列0、偏移0：StoredMessage 保存编号和正文 `hello`，只保存一份 |
| `group2State["search"].queue2DeliveryStateList` | 队列0、偏移0：未确认、尚未被本组消费者领取                      |
| `group2State["audit"].queue2DeliveryStateList`  | 队列0、偏移0：未确认、尚未被本组消费者领取                      |

`search` 的消费者甲领取并确认后：

| 容器                                              | 保存的内容                           |
|-------------------------------------------------|---------------------------------|
| `messageStore`                                  | 队列0、偏移0：仍是同一份 `hello` 和消息编号     |
| `group2State["search"].queue2DeliveryStateList` | 队列0、偏移0：已确认，不再交给 search 的其他实例   |
| `group2State["audit"].queue2DeliveryStateList`  | 队列0、偏移0：仍未被本组消费者领取，audit 可以独立领取 |

因此，给一个组增加消费者只增加客户端，不复制正文、不新增一套组进度；在启动配置中增加订阅组才需要另一套进度；当前请求不动态创建组。FIFO 的 `QueueLevelConsumerManager` 同样按组保存：`search` 的旧批次未完成不能挡住 `audit`。

#### 保存进度和运行状态为什么分成两个对象

前面的 `group2State` 是 Broker 为快速处理请求建立的运行索引；它不是另一份消息库。MessageStore 持有唯一的 `BrokerState`，Controller 引用同一个对象。两者的关系如下：

```mermaid
classDiagram
    MessageStore --> "1" BrokerState : state
    BrokerController --> "1" BrokerState : brokerState
    BrokerState --> "0..*" MessageQueueState : queues
    MessageQueueState --> "0..*" StoredMessage : messages
    BrokerState --> "0..*" MessageConsumeProgress : group2Deliveries 按组保存
    BrokerController --> "0..*" ConsumerGroupState : group2State 按组索引
    ConsumerGroupState --> "0..*" MessageDeliveryState : queue2DeliveryStateList 按队列和下标索引
    MessageDeliveryState --> "1" MessageConsumeProgress : progress 引用同一记录
```

对 `search` 组的 `events/Q0/offset=0`，两条路径找到的是**同一个 `MessageConsumeProgress` 对象**。容器类型和对象访问关系如下：

```text
BrokerState.group2Deliveries：Map<String, List<MessageConsumeProgress>>
  brokerState.getGroup2Deliveries().get("search") 中对应 events/Q0/offset=0 的元素
    → MessageConsumeProgress messageConsumeProgress

BrokerController.group2State：Map<String, ConsumerGroupState>
  group2State.get("search")
    → ConsumerGroupState.queue2DeliveryStateList
        类型为 Map<MessageQueue, List<MessageDeliveryState>>
    → getQueue2DeliveryStateList().get(messageQueue).get(0)
        得到 MessageDeliveryState messageDeliveryState
    → messageDeliveryState.getProgress()
        得到前面同一个 MessageConsumeProgress messageConsumeProgress
```

因此，`messageDeliveryState.getProgress().setAcknowledged(true)` 不是先改一份临时数据、再同步复制到持久化模型，而是直接修改该 `MessageConsumeProgress` 对象。随后 `saveBrokerState()` 调用 DefaultMessageStore.save()：先 force 已追加日志和索引，再保存不包含正文的消费进度检查点。**已修改工作内存和已成功保存文件仍是两个时刻**，所以 Broker 必须等保存成功才报告相关操作成功。

| 模型与字段                                        | 记录什么                                | 哪个步骤读取或修改                                  |
|----------------------------------------------|-------------------------------------|--------------------------------------------|
| `MessageQueueState.topic / queueId`          | 当前列表属于哪条队列                          | 存储根据 Q 查找该对象；brokerName 由外层 BrokerState 确定 |
| `messages`                                   | 按追加顺序保存 StoredMessage；下标是 offset    | putMessage 追加，getMessage 按位置读取，Ack 不删除     |
| `readyOffsets`                               | 已经允许首次领取的原 messages 下标              | 普通/FIFO 保存后加入；延迟消息到期加入；receive 按此顺序扫描      |
| `ConsumerGroupState.queue2DeliveryStateList` | 当前组：队列 → 逐条 MessageDeliveryState 列表 | Broker 根据组、队列和 offset 找本组运行状态              |
| `MessageDeliveryState.progress`              | 指向本组这条原消息的保存进度                      | 领取递增次数、Ack 写确认结果；保存时读取同一对象                 |
| `handle`                                     | 服务器当前认可的领取凭据                        | 领取、续期替换；调整不可见时长时替换；Ack 核对它                 |
| `availableAt`                                | Broker 单调时钟上的再次可领取期限                | 领取设为现在加租期；失败后设为现在加重试间隔；receive 判断是否到期      |
| `lastRequestFailure`                         | Broker 最近一次死信保存/确认收尾时遇到的异常对象              | 转死信等请求失败时留下当前进程诊断，不写 JSON                  |

`readyOffsets=[1,0]` 的含义是：Broker 扫描时先检查保存位置 1，再检查位置 0；不是“把 messages 重新排成 1、0”，也不是“返回列表的下标”。Broker 仍要检查本组进度和接收容量，实际响应可能只是候选中的一部分。更完整的先后到期案例见[延迟消息的保存与领取](05-disk-storage.md#47-延迟消息怎样保存到期和被领取)。

#### 动态结构何时改变：从 Activity 找到实际对象

先区分四个时点：**生产者发送 → 消费者领取 → 客户端业务结束 → SDK 向 Broker 确认或报告失败**。Broker 不会直接观察客户端监听器何时结束；没有收到对应请求，就不会因为“业务成功了”而自动把进度标为已确认。

还要分清“Map 增加键”“List 增加成员”“已有成员字段变化”与“只读判断结果变化”。外层键数量不变，不等于其中的状态没变化。

| 时机 / 入口                                                 | 取得与修改的位置                                                                                                                                                                                  | 本次不做什么                                                          |
|---------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------|
| Broker 构造                                               | 先按订阅配置建立 group2State 的组/队列/空 List；再 load，restoreConsumerProgress 为已加载的 MessageConsumeProgress 创建 MessageDeliveryState，并让 progress 引用它                                                     | 不从磁盘直接反序列化出整份 group2State                                       |
| SendMessageActivity.sendMessage                         | SendMessageProcessor.sendMessage → appendMessage：`List<MessageConsumeProgress>` 追加进度对象；`List<MessageDeliveryState>` 追加引用该进度的运行状态对象；追加正文并维护候选/轮询                                           | 不创建消费组键，不登记 FIFO 批次                                             |
| ReceiveMessageActivity.receiveMessage                   | PopMessageProcessor → getQueueDeliveryStates：取已有 List[offset]，设置 MessageDeliveryState.handle 与 MessageDeliveryState.availableAt，递增 MessageConsumeProgress.deliveryAttempt；FIFO 再按本轮偏移更新批次 | 不为每次领取新建一份 MessageConsumeProgress 或 MessageDeliveryState，不删除原消息 |
| 客户端业务完成但尚未发送结果请求                                        | Broker 没有进入新的状态修改入口                                                                                                                                                                       | 不会自动 Ack，也不会因监听器返回就改服务端字段                                       |
| AckMessageActivity.ackMessage                           | AckMessageProcessor → getMessageDeliveryState → MessageDeliveryState.progress：写 acknowledged/acknowledgedDeliveryId 并保存                                                                   | 不删运行 List 项、持久进度项或 FIFO 批次偏移                                    |
| ChangeInvisibleDurationActivity.changeInvisibleDuration | 复核当前领取，替换 MessageDeliveryState.handle 并设置 availableAt                                                                                                                                     | 失败重试和续期共用；不追加进度、不递增次数、不保存运行期限                                   |
| ChangeInvisibleDurationActivity.changeInvisibleDuration | 复核当前领取，替换 MessageDeliveryState.handle 并设置 availableAt                                                                                                                                     | 失败重试和续期共用；不追加进度、不递增次数、不保存运行期限                                   |
| 首次延迟到期任务                                                | runDelayedMessageReleaseTask → releaseDueMessages：原位置加入 readyOffsets，有变化才提交                                                                                                               | 不新增正文，不主动扫描消费次数转死信                                              |
| ClientActivity 心跳/注销                                    | ClientManageProcessor 只 put/remove clientId2Registration                                                                                                                                  | 不创建/删除消费组和逐条进度，不给客户端独占队列                                        |
| 时间经过 / 领取检查                                             | isDeliveryActive 的计算结果可改变，原字段可完全没写入                                                                                                                                                       | 不会在时间一到时自动清空 handle 或删除批次 Map 项                                 |
| Broker.close                                            | 清理工作容器和 FIFO 批次，释放存储；group2State 的队列 List 清空，外层键保留                                                                                                                                        | 不将清空后的工作状态重新保存为磁盘空库                                             |

这里“Receive 实际返回消息时修改领取字段”不是说**空响应必然无修改**：扫描可能先完成死信兜底和原记录确认；如果死信收尾尚未完成，FIFO 也可以只登记阻挡位置而返回零条消息。是否修改应看执行的分支，不看响应条数猜测。

**从发送 Activity 到两份容器中的同一进度：**

```text
SendMessageActivity.sendMessage
  → SendMessageProcessor.sendMessage
    → appendMessage
      → 创建 MessageConsumeProgress messageConsumeProgress
      → brokerController.getBrokerState().getGroup2Deliveries()
          .get(group).add(messageConsumeProgress)
      → 将源码中的构造表达式展开为完整类型：
          MessageDeliveryState messageDeliveryState =
              new MessageDeliveryState(messageConsumeProgress)
      → brokerController.getGroup2State().get(group)
          .getQueue2DeliveryStateList().get(messageQueue)
          .add(messageDeliveryState)
```

持久列表的元素类型是 `MessageConsumeProgress`，运行队列列表的元素类型是 `MessageDeliveryState`。`new MessageDeliveryState(messageConsumeProgress)` 将已经创建的进度对象交给 `progress` 字段，并没有复制它。发送时两个列表的追加由代码显式完成；后续修改同一 `MessageConsumeProgress` 的字段不需要再复制回填。列表成员的增删仍要分别执行，不会自动同步。

相关类型可直接进入 [MessageConsumeProgress](../broker/src/main/java/com/xhj/mq/model/store/MessageConsumeProgress.java)、[MessageDeliveryState.progress](../broker/src/main/java/com/xhj/mq/model/consumer/MessageDeliveryState.java) 和 [ConsumerGroupState.queue2DeliveryStateList](../broker/src/main/java/com/xhj/mq/model/consumer/ConsumerGroupState.java) 对照源码。

**从确认 Activity 找到刚才那个 MessageConsumeProgress 对象：**

```text
AckMessageActivity.ackMessage
  → AckMessageProcessor.ackMessage
    → BrokerController.getMessageDeliveryState(group, handle)
      → getQueueDeliveryStates(group, handle.messageQueue)
        → group2State[group].queue2DeliveryStateList[Q]
      → List[handle.offset]，得到原来的 MessageDeliveryState 对象
    → MessageDeliveryState.progress，得到原来的 MessageConsumeProgress 对象
    → 修改确认标记与令牌
    → saveBrokerState → DefaultMessageStore.saveState
```

Getter 与查找方法在这里返回已有对象，不再 load 磁盘，也不复制另一份状态；解析 token 只是找到身份，核心操作还要重新校验当前令牌与期限。相关入口可以从 [BrokerController 的动态属性与定位方法](../broker/src/main/java/com/xhj/mq/broker/BrokerController.java)、[ConsumerGroupState 的队列列表](../broker/src/main/java/com/xhj/mq/model/consumer/ConsumerGroupState.java)、[MessageDeliveryState 的共享引用](../broker/src/main/java/com/xhj/mq/model/consumer/MessageDeliveryState.java) 和 [BrokerState.group2Deliveries](../broker/src/main/java/com/xhj/mq/model/store/BrokerState.java) 的 Javadoc 点击进入。

**不要用 queueOffset 直接索引组的持久 List。** 沿[六消息案例](05-disk-storage.md#45-两个-topic三条队列六条消息逐步核对完整文件)，search 的两种视图是：

```text
Map<String, List<MessageConsumeProgress>> group2Deliveries
  "search" → List<MessageConsumeProgress>：
    messageConsumeProgress1：events/Q0/offset=0
    messageConsumeProgress3：events/Q1/offset=0
    messageConsumeProgress4：events/Q0/offset=1
    messageConsumeProgress6：events/Q1/offset=1

Map<String, ConsumerGroupState> group2State
  "search" → ConsumerGroupState
    Map<MessageQueue, List<MessageDeliveryState>> queue2DeliveryStateList
      events/Q0 → List<MessageDeliveryState>：
        messageDeliveryState1.progress → messageConsumeProgress1
        messageDeliveryState4.progress → messageConsumeProgress4
      events/Q1 → List<MessageDeliveryState>：
        messageDeliveryState3.progress → messageConsumeProgress3
        messageDeliveryState6.progress → messageConsumeProgress6
```

要找 events/Q0 的 offset=1，应该取运行视图的 Q0 List[1]，得到 `messageDeliveryState4` 及它引用的 `messageConsumeProgress4`；持久组 List[1] 却是 `messageConsumeProgress3`。恢复时之所以按 Topic、queueId、offset 逐条关联，就是要重建这条正确的访问路径。

外层 Map 的键、内层 List 的成员、共享 `MessageConsumeProgress` 对象的字段和磁盘检查点，是四个不同观察层次。先在属性注释看触发时机，再沿链接进入实际 Setter/add/put 所在的方法，最后看保存边界，才能把请求与状态变化对上。

#### 每条触发链都从根入口开始

字段旁的 Javadoc 将触发链分成请求、构造恢复、后台任务、生命周期 API；每条写成独立编号项。这里以 `BrokerState.commitLogOffset` 的提交入口为例。**箭头表示这条入口下的执行顺序；子方法返回后由外层继续时单独注明，不能把相邻步骤都看成直接嵌套调用。**

**请求入口逐条看：**

1. 生产者发送：`SendMessageActivity.sendMessage → SendMessageProcessor.sendMessage → appendMessage`；appendMessage 返回外层 sendMessage 后，继续 `BrokerController.saveBrokerState → DefaultMessageStore.save → saveState`。
2. 正常领取：`ReceiveMessageActivity.receiveMessage → PopMessageProcessor.receiveMessage → BrokerController.saveBrokerState → DefaultMessageStore.save → saveState`。只有 messageViewList 非空时执行这个保存分支。
3. 领取内保存死信：`ReceiveMessageActivity.receiveMessage → PopMessageProcessor.receiveMessage → SendMessageProcessor.completeDeadLetter → forwardMessageToDeadLetterQueue → BrokerController.saveBrokerState → DefaultMessageStore.save → saveState`。
4. 领取内确认原记录：`ReceiveMessageActivity.receiveMessage → PopMessageProcessor.receiveMessage → SendMessageProcessor.completeDeadLetter → AckMessageProcessor.ackMessage → BrokerController.saveBrokerState → DefaultMessageStore.save → saveState`。它与上一条同根请求，但修改和提交阶段不同。
5. 客户端直接确认：`AckMessageActivity.ackMessage → AckMessageProcessor.ackMessage → BrokerController.saveBrokerState → DefaultMessageStore.save → saveState`。相同已确认令牌的重复 Ack 不再进入保存。
6. 普通/延迟失败只调整本次领取期限，不修改持久进度或保存检查点：`ChangeInvisibleDurationActivity.changeInvisibleDuration → ChangeInvisibleTimeProcessor.changeInvisibleDuration`。下一次领取才递增并保存次数。
7. 客户端主动转死信：`ForwardMessageToDLQActivity.forwardMessageToDeadLetterQueue → SendMessageProcessor.forwardMessageToDeadLetterQueue → BrokerController.saveBrokerState → DefaultMessageStore.save → saveState`。重复请求复用记录，不重复新增。

调整不可见时间请求、心跳请求、配置查询不走这条提交路径。不能写成“任意 Processor 修改状态后都会保存”；有的只读，有的只修改不持久化的运行字段。

**构造恢复不是后台线程：**

1. 新目录首次保存：`BrokerController 三参数构造 → DefaultMessageStore.load → saveState`。在无正式检查点且日志为空时，先保存空库元数据。
2. 旧目录读取：`BrokerController 三参数构造 → DefaultMessageStore.load → StoreCheckpoint.load`，从正式文件恢复原边界，不是新追加一条消息。
3. 恢复验证完成后：三参数构造依次调用 `restoreBrokerState`、`DefaultMessageStore.start`、`releaseDueMessages`；它们各自返回构造方法后，由构造方法继续 `saveBrokerState → DefaultMessageStore.save → saveState`。这一步可补放行已到首次时间的消息，但没有切换到定时线程。

**后台线程的三个启动根入口分别是：**

1. 构造/重启恢复：`BrokerController 三参数构造 → startDelayedMessageReleaseTimerIfNeeded → scheduleWithFixedDelay`；之后由调度器的 ThreadFactory 创建守护工作线程，执行 `runDelayedMessageReleaseTask → DefaultMessageStore.releaseDueMessages`，返回 released 后，仅在 released 大于 0 时由任务继续 `saveBrokerState → DefaultMessageStore.save → saveState`。
2. 生产者发送：`SendMessageActivity.sendMessage → SendMessageProcessor.sendMessage → appendMessage → startDelayedMessageReleaseTimerIfNeeded → scheduleWithFixedDelay`；之后由该守护线程执行 `runDelayedMessageReleaseTask → DefaultMessageStore.releaseDueMessages`，返回数量后，有放行变化才继续 `saveBrokerState → DefaultMessageStore.save → saveState`。

三条路径都会到达**启动检查**，但只有调度器尚未创建且存在未到首次时间的消息，才真正创建/提交周期任务。线程名为 `mq-delayed-message-release-timer-<brokerName>`，单 Broker 共用一个调度器，不是每次请求创建一个线程。初始延迟和每轮结束后的调度间隔当前都是 10ms，不意味着严格每 10ms 准点运行。

生产者路径在 appendMessage 内提交周期任务时，仍持有 Broker 监视器；后台线程要进入同步任务方法，需等待这把锁释放，不能越过未完成的追加/保存去读中间状态。管理重发的新记录本身立即可领；进入启动检查不表示它会重新等待原消息的首次延迟。

`BrokerController.close` 会关闭调度器；保存失败且存储已记录失败时，saveBrokerState 的 finally 也会 shutdownNow。任务抛出未捕获异常后，该周期任务不继续调度。这些停止事件不会把字段自动设为 null。

消费者登记过期清理是另一回事：它没有 Broker 定时线程。当前仅有 `ClientActivity.heartbeat → ClientManageProcessor.heartBeat → removeExpiredConsumers`、观察 API `getRegisteredConsumerCount → removeExpiredConsumers`、关闭 API `close → removeExpiredConsumers` 三条入口；每条也在属性与方法注释中单独列出。

源码入口：[完整提交根清单](../broker/src/main/java/com/xhj/mq/model/store/BrokerState.java)、[线程创建、调度、执行与停止](../broker/src/main/java/com/xhj/mq/broker/BrokerController.java)、[首次可领清单的直接/后台写入](../broker/src/main/java/com/xhj/mq/model/store/MessageQueueState.java)。构造/关闭 API 是框架生命周期入口；应用的 main 或测试属于外层装配，不假设只有某一个 main 才能启动 Broker。

#### 逐条状态与 FIFO 批次为什么同时存在

`ConsumerGroupState` 对应**一个消费者组的多条队列**，并非一条队列的一种状态。Broker 用逐条领取状态和 FIFO 批次表协作，但模型本身不持有管理器：

| 成员                                                                                           | 实际保存什么                            | 回答的问题                         |
|----------------------------------------------------------------------------------------------|-----------------------------------|-------------------------------|
| `queue2DeliveryStateList`：`Map<MessageQueue, List<MessageDeliveryState>>`                    | 按队列、offset 保存本组的确认标记、领取凭据、期限和尝试次数 | 这条消息对本组来说，是否已确认、能否再次领取？       |
| `queueLevelConsumerManager.group2QueueBatchMap`：`Map<String, Map<MessageQueue, List<Long>>>` | 按消费组、队列保存当前批次的 offset 列表          | 上一批包含哪些消息，需要检查哪些记录才能决定是否继续领取？ |

普通、定时、FIFO 消息都需要逐条状态。FIFO 在此基础上额外记录当前批次，不能把两部分理解为“普通队列用 Map，FIFO 队列改用管理器”。管理器没有复制确认标记，它根据偏移去查同一份 `MessageDeliveryState`。

例如，消费者组 `group-a` 订阅一个 FIFO Topic `events`。队列 `Q=(broker-a, events, 0)` 中已经保存三条消息，偏移为 0、1、2。消费者甲先领取两条，随后只确认偏移 0：

**消费者甲确认前：**

| `queue2DeliveryStateList[Q]` 下标 | 本组是否确认 | 当前领取情况       |
|---------------------------------|--------|--------------|
| 0                               | 否      | 消费者甲已领取，期限未到 |
| 1                               | 否      | 消费者甲已领取，期限未到 |
| 2                               | 否      | 尚未领取         |

`queueLevelConsumerManager.group2QueueBatchMap["group-a"][Q] = [0, 1]`，表示本批次的成员。

**消费者甲确认偏移 0 后：**

| `queue2DeliveryStateList[Q]` 下标 | 本组是否确认 | 当前领取情况        |
|---------------------------------|--------|---------------|
| 0                               | 是      | 已解除占用         |
| 1                               | 否      | 消费者甲仍在处理，期限未到 |
| 2                               | 否      | 尚未领取          |

批次列表仍是 `[0, 1]`，不需要删除已经确认的偏移。此时同组消费者乙请求领取，Broker 按以下顺序判断：

1. Broker 取得本组、本队列的 `queue2DeliveryStateList[Q]`。
2. `checkBlock` 遍历当前批次 `[0, 1]`，通过 Broker 提供的判断函数逐条回查状态。
3. 偏移 0 已确认，不再阻挡；偏移 1 仍被有效领取占用，所以 Broker 暂不向消费者乙返回下一批。
4. 消费者甲再确认偏移 1 后，两条记录都不再占用。下一次领取可以返回偏移 2，批次列表更新为 `[2]`。

如果偏移 1 不是被确认，而是领取期限到期，Broker 也会解除旧批次的阻挡，但偏移 1 仍未确认。Broker 处理下一次领取请求时，会重新扫描队列，将这条未确认的旧消息返回给请求领取的消费者，而不是把超时当成成功。其他消费者组拥有自己的逐条状态和批次列表，不受 `group-a` 的确认进度影响。

源码入口：[PopMessageProcessor.receiveMessage](../broker/src/main/java/com/xhj/mq/broker/processor/PopMessageProcessor.java) 与 [QueueLevelConsumerManager.checkBlock](../broker/src/main/java/com/xhj/mq/broker/consumer/QueueLevelConsumerManager.java)。前者负责状态判断与修改，后者只保存并检查批次成员。

### 3.3 某个客户端或 Broker 失联时怎样继续

- **消费者失联**：其他消费者仍在领取。该消费者已持有的消息等不可见期限结束后可再领取；新凭据替代旧凭据。服务端消费者登记也有租期，但登记过期不直接修改消息。
- **某个 Broker 暂时不可达**：接收线程记录`ProxyTimeoutException`，继续检查其他节点；维护线程继续发其他节点的心跳和续期请求。心跳既遇到超时又遇到明确拒绝时，`ClientManager` 报告拒绝，并保留超时作为附加异常。顺序 RPC 会增加轮询耗时，并不等于每个节点都有独立接收线程。
- **SendMessage 超时**：报告结果不确定，不改投其他 Broker。同一正文可能已在原节点写入，自动重发可能产生重复。
- **Broker 进程重启**：磁盘存储恢复本节点保存的消息和进度，未确认消息可重新领取。其他节点没有它的副本，多个节点分担存储不等于故障自动接管。

业务成功但 Ack 超时仍可能导致重投，幂等要求没有因为增加客户端或 Broker 而消失。可从[并发领取与重复处理](02-message-delivery.md#76-多个消费者怎样避免同时领取为什么仍可能重复处理)继续对照状态变化。

消费者心跳使用另一类模型：[ConsumerRegistration](../broker/src/main/java/com/xhj/mq/model/consumer/ConsumerRegistration.java)。`PushConsumerImpl.clientId` 标识当前消费者实例，Broker 的 `clientId2Registration[clientId]` 保存它的 `group`、`topic` 和 Broker 单调时钟上的 `expiresAt`。心跳刷新登记，注销删除登记。**登记证明实例还活跃，不证明它独占某队列或某消息**；具体消息能否被其他消费者领取，仍取决于上面的逐条状态和 FIFO 批次限制。

### 3.4 从 RPC 入口追到模型读写

下面沿同一条普通消息走一遍。相比只列“谁调用谁”，这里同时标出每次调用读写的对象。`M1/receiptHandle1/receiptHandle2` 仍是阅读代号；假定消息最终正常确认，失败、续期和死信作为分支单独说明。

#### 发送：先保存内容和各组进度，再返回保存位置

```mermaid
sequenceDiagram
    participant R as RPC 请求处理
    participant B as SendMessageProcessor
    participant S as DefaultMessageStore
    participant D as BrokerState 工作数据
    R->>B: sendMessage(Message) 请求保存 hello
    B->>B: appendMessage 校验 Topic 并选择 Q
    B->>S: putMessage(Q, Message)
    S->>D: 向队列状态的 messages 追加 StoredMessage(M1, Message)
    S-->>B: SendReceipt(M1, Q, offset=0)
    B->>D: 向各订阅组追加各自的 MessageConsumeProgress
    B->>B: 创建各组运行状态<br/>引用对应保存进度
    B->>S: makeAvailableAt 将普通消息的 offset=0 加入 readyOffsets
    B->>S: saveBrokerState 调用 save 保存工作状态
    B-->>R: 保存成功后返回 SendReceipt
```

图中的 BrokerState 是被修改的工作数据，不是另一个执行线程；指向它的箭头表示写入对应集合。

1. [GrpcMessagingApplication.sendMessage](../broker/src/main/java/com/xhj/mq/proxy/grpc/v2/GrpcMessagingApplication.java) 经 Activity 分派；SendMessageActivity 从生成请求中取出消息，转成本地 Message。生产者不提供 `messageId`、`offset` 或 `deliveryId`。
2. [SendMessageProcessor.sendMessage → appendMessage](../broker/src/main/java/com/xhj/mq/broker/processor/SendMessageProcessor.java) 按 `Message.topic` 查 TopicConfig。普通消息选本 Topic 的下一轮询队列；FIFO 根据 `messageGroup` 选择队列。`TopicState.nextQueueId` 只推进非 FIFO 的轮询位置，不是消息编号，也不是 offset。
3. [MessageStore.putMessage](../broker/src/main/java/com/xhj/mq/store/MessageStore.java) 用 `messages.size()` 得到新 offset，生成消息编号，追加 StoredMessage；实际正文由 CommitLog 保存，ConsumeQueue 记录其字节位置。保存元数据检查点后返回 SendReceipt。正文只追加一份。
4. Controller 为每个订阅该队列的组创建独立的 MessageConsumeProgress，并让新 MessageDeliveryState 引用它。例如 `search` 与 `audit` 共享原消息，但不共享确认进度。新消息的 `deliveryAttempt=0`、`acknowledged=false`；尚无领取凭据。
5. 普通消息立即进入 `readyOffsets`；未到首次时间的延迟消息暂不进入。Controller 完成保存后才向生产者返回回执；RPC 层转换回执并结束响应，不替消费者执行业务。

这里的调用层次分别是**网络边界、Broker 业务协调、存储操作、数据对象**。`getMessages().add(saved)` 中 Getter 只是取得列表，真正的数据变化是 `add`，并不是每多一个点号就多了一层业务。

#### 领取：内容不变，为当前组建立一次有期限的领取

消费者 SDK 发出 `ReceiveMessage(group=search, Q, batchSize, maxBytes)` 后：

1. `GrpcMessagingApplication.receiveMessage` 还原队列身份并调用 `PopMessageProcessor.receiveMessage`，不是根据 `messageId` 全库搜索。
2. Broker 根据 `group2State[search].queue2DeliveryStateList[Q]` 取得本组逐条状态；FIFO 还检查该组该队列的旧批次。随后按 `readyOffsets` 扫描保存位置。
3. 对每个候选位置，Broker 排除本组不参与的记录、已确认记录，以及尚未到再次可领取时间的记录；达到次数上限的记录走死信处理。普通可领取记录还要符合本次条数和正文字节预算。
4. 对最终选中的 `offset=0`，Broker 创建 `ReceiptHandle(Q, 0, receiptHandle1)`，写入 `state.handle`；把 `state.availableAt` 设为当前 Broker 单调时间加不可见时长；把 `state.progress.deliveryAttempt` 从 0 改为 1。
5. Broker 读取同一 StoredMessage，组装 `MessageView(M1, Message, handle, 1)`。有消息返回时先保存进度；RPC 响应携带正文、原保存位置、尝试次数和令牌。客户端重新构造本地 MessageView，再进入 ProcessQueue 缓存。

`maxBytes` 是本次还能接收的正文字节，不是网络包总大小；0 字节预算仍可能接收空正文。若遇到下一条正文放不下，当前实现结束本批次，不越过它去寻找更小的消息。

| 本例阶段          | Q 对应的 MessageQueueState.messages[0] | search 的 progress   | search 的运行状态                | 返回给谁                   |
|---------------|-------------------------------------|---------------------|-----------------------------|------------------------|
| 发送完成          | `M1 + Message(hello)`               | 次数 0，未确认            | handle=null                 | 生产者得到 SendReceipt      |
| 首次领取          | 仍是同一保存记录                            | 次数 1，未确认            | handle=receiptHandle1，availableAt=本次期限  | 消费者 SDK 得到 MessageView |
| 有效期内续期        | 不变                                  | 次数仍为 1，未确认          | handle 换成 receiptHandle2，availableAt 更新 | SDK 得到新凭据              |
| SDK 用 receiptHandle2 确认成功 | 不变                                  | 次数 1，已确认，保存已确认令牌 receiptHandle2 | 保留可识别的已确认凭据                 | SDK 得到确认成功响应           |

续期不是生产者再发一条消息，也不是消费者重新领取；所以不增加保存条数、offset 或 Broker 领取次数。如果不续期，本例直接使用 receiptHandle1 确认。其他组的进度在上述步骤中不随 search 改变。

#### 确认与失败：先找到当前领取，再决定改哪个字段

消费者发 Ack 时，RPC 请求携带 `consumerGroup` 和不透明的令牌字符串，例如 receiptHandle2；不是把整个 Broker 状态传回服务器。`GrpcMessagingApplication.ackMessage` 先用 `findReceiptHandle(group, token)` 在本组运行状态中找到对应 ReceiptHandle，再调用 `acknowledge`。查到身份不等于通过有效期校验，后者仍由具体操作判断。

[MessageConsumeProgress](../broker/src/main/java/com/xhj/mq/model/store/MessageConsumeProgress.java) 的字段按处理阶段理解，比把它看成一堆布尔标记更直观：

| 字段                         | 谁在何时写入                       | Broker 后续用它判断什么                             |
|----------------------------|------------------------------|---------------------------------------------|
| `topic / queueId / offset` | 追加消息时记录原位置                   | 恢复或回查时定位原消息；消费者组来自 group2Deliveries 的 Map 键 |
| `deliveryAttempt`          | Broker 为本组建立一次新领取时递增，响应也可能丢失 | 判断 Broker 领取次数是否耗尽；空轮询、续期、FIFO 本地重试不增加      |
| `acknowledged`             | Broker 接受有效确认后设为 true        | 本组之后不再领取原记录；不是删除正文                          |
| `acknowledgedDeliveryId`   | 接受确认时保存当时的令牌                 | 重启时还原已确认凭据，使确认响应丢失后的相同 Ack 仍能成功             |
| `deadLetterId`             | 保存死信成功时关联死信记录                | 防止同一原记录重复建死信，并在确认未完成时继续收尾                   |

- **业务成功**：SDK 用当前凭据请求 Ack，Broker 校验后设置 `acknowledged` 和 `acknowledgedDeliveryId`，保存后返回；原 Message、StoredMessage、readyOffsets 都不用删除。
- **普通或延迟消息业务失败**：SDK 请求 changeInvisibleDuration，Broker 替换运行期 `handle` 并将 `availableAt` 设为现在加重试间隔，不接收或持久化该业务异常。后续消费者领取同一原位置，得到新凭据和增加后的 Broker 次数；生产者不补发。
- **FIFO 业务失败**：SDK 先在当前 MessageView 上增加 `deliveryAttempt` 并安排本地重试，不为每次尝试回写 Broker 进度。因此 SDK 视图次数可以为 3，而持久化的 Broker 领取次数仍为 1。
- **确认请求失败**：SDK 重试结果请求，不因为没收到 Ack 响应就重新执行已成功业务；凭据已失效时结束旧领取，不能覆盖新领取的结果。

#### 死信：诊断记录引用原位置，不另存一份正文

```mermaid
classDiagram
    BrokerState --> "0..*" DeadLetterRecord : deadLetters
    MessageConsumeProgress --> "0..1" DeadLetterRecord : deadLetterId 对应记录编号
    DeadLetterRecord ..> StoredMessage : 通过 topic queueId offset 查原记录
```

`DeadLetterRecord` 保存 `deadLetterId`、`consumerGroup`、原 `topic/queueId/offset`、最终 `deliveryAttempts` 和诊断 `failure`。Controller 的 `deadLetterId2Record` 是按编号查这批记录的运行索引，不是另一套正文存储。

转死信响应仅含 `Status`，SDK 不拿到 Broker 内部记录。测试在真实消费失败后检查既有存储状态，不为测试增加查询接口或另一套死信返回模型。

`forwardMessageToDeadLetterQueue` 保存死信，Ack 结束原领取，是两个独立动作；保存死信不自动等于原记录已确认。转死信不追加新消息、不登记重发回执。失败原因缺失时只记录 Broker 已知的事实，不凭空推断业务异常。完整 JSON 变化见[死信保存](05-disk-storage.md#46-死信怎样保存在-broker-和-json-中)。

#### 重启：恢复保存事实，重建当前进程的索引

`BrokerState.formatVersion` 检查文件格式，`brokerName` 校验节点身份；`topics` 中的 TopicState 保存 `topicName/messageType/queueCount/nextQueueId`，`group2Topics` 保存订阅定义。它们让恢复时可以核对“还是不是原来这组队列与订阅”，不只是为了展示 JSON。

`queues/group2Deliveries/deadLetters` 恢复消息、各组进度和死信诊断。Controller 再建立 `topicName2State`、`group2State`、`deadLetterId2Record` 等运行索引，继续引用恢复出的记录。未确认领取的旧 `handle/availableAt`、心跳登记和 FIFO 运行批次不恢复；已确认令牌通过 acknowledgedDeliveryId 还原。保存模型与运行索引的边界见[重启时恢复什么](05-disk-storage.md#5-重启时恢复什么重新建立什么)。

## 4. 消费者 SDK 的接收、调度与结果处理

线程池解决“能同时执行多少工作”，FIFO 解决“哪些消息必须等前一条完成”。例如，同一文章的两个变更通知有先后含义，而两篇文章的处理可以互不等待。MQ 只按应用提供的消息组识别顺序，不内置文章业务。

这里的“完成链”指：**一条消息的业务执行、必要重试和结果确认全部结束后，才安排下一条。**代码用 Guava `ListenableFuture` 的完成关系表达这种等待，不是额外的一种队列。

### 4.1 从一次领取走到业务与确认

Broker 返回正文前先按保存位置查找消息。例如一个队列先保存 late、后保存 early，清单 `readyOffsets=[1,0]` 让 Broker 先检查第二条保存的 early，再检查第一条保存的 late；已被本组确认或占用的消息会被跳过。它不是消费线程池执行顺序。SDK 保留响应里每条消息的原保存位置：early 即使是响应第 1 项，保存位置仍是 1，不会重新编号。以下分析从这批响应进入 SDK 缓存与业务任务开始；两个列表与数字如何对应，见[延迟消息的完整保存与读取示例](05-disk-storage.md#47-延迟消息怎样保存到期和被领取)。

假设 `broker-a/events/Queue 0` 的偏移 0 保存 `hello`，消费者组为 `search`。客户端对象先取得 Topic 路由，然后按以下步骤处理这条消息：

```text
PushConsumerImpl 接收线程
  → ProcessQueueImpl.receiveMessage：按余量领取
  → ProcessQueueImpl.onReceiveMessageResult：cacheMessages 登记续期与缓存，非空批次交给服务
  → ConsumeService.consume(ProcessQueue, List)：普通独立提交，FIFO 控制推进顺序
  → ConsumeService.consume(MessageView)：创建任务并提交一次业务
  → ConsumeTask.call：调用 MessageListener.consume，返回 ConsumeResult
  → ProcessQueueImpl.eraseMessage / eraseFifoMessage：解释业务结果
      → 普通失败：请求 Broker 安排后续重新领取
      → FIFO 未耗尽：增加本地次数，经 consume(messageView, delay) 再执行一次业务
      → 成功：发起 Ack；最终失败：保存死信并确认原领取
  → ProcessQueueImpl.evictCache：移除续期登记与缓存，通知等待者
  → FIFO 的结果处理 Future 成功结束，consumeIteratively 才推进下一条
```

接收线程不执行慢业务。没有取得消息时，它在本消费者的 `receiveSignalQueue` 等待；consumerTimer 的周期任务唤醒接收检查，释放缓存也会通知它。这里是 SDK 后台短轮询，不是 Broker 主动向客户端推送。

#### ProcessQueue 的 Queue 指什么

ProcessQueue 是处理契约，ProcessQueueImpl 是状态实现；名字对齐上游，含义是“一个服务端队列在当前消费者中的处理组件”，不是 `java.util.Queue`。它主要保存 `Map<ReceiptHandle, MessageView> handle2Message` 和正文字节占用，没有通过 `poll` 给工作线程分发消息。

假设本批收到 M0、M1、M2，原始凭据分别为 H0、receiptHandle1、receiptHandle2：

| 时刻            | 本 ProcessQueueImpl 的完整缓存 | 工作调度              |
|---------------|--------------------------|-------------------|
| 刚领取           | `{H0→M0, receiptHandle1→M1, receiptHandle2→M2}`  | 把收到的 List 交给消费服务  |
| M0 正在执行       | `{H0→M0, receiptHandle1→M1, receiptHandle2→M2}`  | 正在运行也占缓存，不能提前释放容量 |
| M0 已完成本次处理并释放 | `{receiptHandle1→M1, receiptHandle2→M2}`         | 是否提前运行其他消息由消费策略决定 |
| 本批全部结束        | `{}`                     | 接收线程获得新的缓存额度      |

List 与 Map 引用同一批消息对象，不再次复制正文。Map 本身不保证顺序；NORMAL、DELAY 或 FIFO 由 `TopicRouteData.messageType` 决定，`PushConsumerImpl.createConsumeService` 据此选择消费服务。续期后 Map 的键仍是原始凭据，`ReceiptHandleManager` 另存“原凭据→当前凭据”，确认时再转换。

#### 续期后为什么仍能用原凭据找到消息

一条已领取消息要同时回答两个问题：**它是否仍占客户端缓存？当前该用哪个凭据请求 Broker？** 所以 SDK 分别保存两张表，二者都以最初收到的 ReceiptHandle 作键。

```mermaid
classDiagram
    class ProcessQueueImpl {
        long cachedBytes
    }
    class Registration {
        long startedAt
    }
    ProcessQueueImpl --> "0..*" MessageView : handle2Message 以原凭据作键
    ProcessQueueImpl --> "1" PushConsumerImpl : consumer
    PushConsumerImpl --> "1" ReceiptHandleManager : receiptHandleManager
    ReceiptHandleManager --> "0..*" Registration : handle2Registration 以原凭据作键
    Registration --> "1" ReceiptHandle : currentReceiptHandle 当前凭据
    MessageView --> "1" ReceiptHandle : receiptHandle 原凭据
```

`Registration` 是 ReceiptHandleManager 内部的一条登记，不是额外的 Broker 数据模型。假设初次领取使用 receiptHandle1，续期后 Broker 换成 receiptHandle2：

| 阶段        | ProcessQueueImpl.handle2Message      | ReceiptHandleManager.handle2Registration                     | Broker 的运行状态                |
|-----------|--------------------------------------|--------------------------------------------------------------|-----------------------------|
| 接收并登记完成   | `receiptHandle1 → MessageView(receiptHandle=receiptHandle1)` | `receiptHandle1 → Registration(currentReceiptHandle=receiptHandle1, startedAt=登记时刻)` | state.handle=receiptHandle1             |
| 续期成功      | 键和视图原凭据仍为 receiptHandle1                         | 原键仍为 receiptHandle1，currentReceiptHandle 改为 receiptHandle2                           | state.handle=receiptHandle2，期限更新        |
| 业务成功，请求确认 | 从 MessageView 取得原 receiptHandle1，不先删缓存           | 用 receiptHandle1 查到 currentReceiptHandle=receiptHandle2                              | Broker 只接受当前 receiptHandle2；旧 receiptHandle1 不能替它确认 |
| 结果处理结束    | 按原 receiptHandle1 移除视图并减去正文字节                    | 按原 receiptHandle1 移除登记                                                   | 确认结果已保存；不受本地 Map 删除影响       |

这里的 receiptHandle1、receiptHandle2 在表中简写整个 ReceiptHandle，在网络确认请求中实际只传其 deliveryId。**缓存键用于定位本地任务，currentReceiptHandle 用于当前网络请求，二者用途不同，不必一起改键。** `PushConsumerImpl.ackMessage` 在 receiptHandleManager 的锁内完成“取 currentReceiptHandle → 发送 Ack”，防止本客户端的续期线程插入这两步之间；Broker 仍独立判断远端凭据是否有效。

其余字段也各有直接用途：

- ProcessQueue 的 `clientManager/consumerGroup/messageQueue` 使接收请求回到原组、原 Broker 队列；`consumerConfig` 限制接收容量，`receiptHandleManager` 负责领取登记及释放。ProcessQueueImpl 与上游一样持有所属 PushConsumerImpl，从它取得服务、配置和异步结果接口；ConsumeTask 只接收一次业务执行所需输入。
- `cachedBytes` 统计尚未结束的消息正文字节，`handle2Message.size()` 统计条数。消息已经提交业务线程，不代表这两项可以提前扣减。
- `PushConsumerImpl.onMessageReleased` 在缓存释放后唤醒接收与关闭等待方，不负责 Ack，也不是应用监听器。
- Registration 的 `startedAt` 用客户端单调时钟记录首次登记，限制累计续期时长；续期不重置它。Broker 的 `availableAt` 用 Broker 自己的单调时钟，两端不能直接比较绝对值。`Message.deliveryTimestamp` 则是 Unix 毫秒，属于首次延迟时间，不能与这两个纳秒值相减。

源码入口：[ProcessQueueImpl.receiveMessage/evictCache](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/ProcessQueueImpl.java)、[PushConsumerImpl.ackMessage](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/PushConsumerImpl.java)、[ReceiptHandleManager.register/renewExpiringReceiptHandles](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/ReceiptHandleManager.java)。

#### Callable、业务结果与 ListenableFuture

**应用传入的是 `MessageListener`，不是任务或 Future。** 例如 [TextMessageListener](../example/src/main/java/com/xhj/mq/example/consumer/TextMessageListener.java) 同步处理 MessageView，返回 SUCCESS/FAILURE，或抛出业务异常。`PushConsumer` 是 API，`PushConsumerImpl` 负责实际组装。应用不负责提交 ConsumeTask，也不负责 Ack。

| 对象                       | 谁创建或持有                    | 完成或修改什么                                                        |
|--------------------------|---------------------------|----------------------------------------------------------------|
| `MessageListener`        | 应用传入消费者                   | 同步返回一次业务结果                                                     |
| `MessageViewImpl`        | 接收响应后登记到 ProcessQueueImpl | 保存消息、原凭据和 SDK 次数；consumeThrowable 仅保留当前尝试诊断，不进入协议或 Broker JSON |
| `ConsumeTask`            | ConsumeService 每次尝试创建     | Callable.call 调用一次监听器，不处理确认与释放                                 |
| `consumeResultFuture`    | ConsumeService 提交任务后返回    | 只表示本次业务返回 ConsumeResult，不能据此开始下一条 FIFO 业务                      |
| `resultRequestFuture`    | ProcessQueueImpl 请求确认或转死信 | 等待对应请求，临时通信失败只重发该请求                                            |
| `eraseFifoMessageFuture` | FIFO 结果处理链                | 包含本地业务重试和最终结果处理，本例还等待缓存释放通知返回                                  |

四个核心组件在 `client.java.impl.consumer` 中分别独立成文件；它们与本地 [RocketMQ Java SDK](../client/src/main/java/com/xhj/mq/client/java/impl/consumer) 的职责对应。ProcessQueue/ProcessQueueImpl 保留接口与实现关系，不把结果处理挪到任务中。这里省略拦截器钩子，不省略任务提交、业务结果和结果处理的阶段。

本例在工作线程调用任务前，由 ConsumeService 中的凭据预检 Callable 校验当前领取；它在监听器异常捕获范围之外。应用自己抛出 BadRequestException 仍属于业务失败，预检抛出则不会进入监听器。提交拒绝会让业务 Future 异常结束，由批次层清理本地占用，不留下永不结束的等待。

#### 一次性等待与周期调度

`retryDelay` 来自 TopicRouteData。业务首次执行不人为等待；FIFO 本地再次执行业务与结果 RPC 重试都需要区分“等什么、之后执行什么”：

| 情况             | SDK 执行动作                                                                                   |
|----------------|--------------------------------------------------------------------------------------------|
| 第一次领取          | consume(messageView) 立即向工作池提交 Callable                                                     |
| FIFO 业务失败且次数未尽 | eraseFifoMessage 递增次数，经 consume(messageView, delay) 创建下一次任务；领取视图不变                         |
| 普通或延迟消息业务失败    | nackMessage 经当前通信边界发 ChangeInvisibleDuration；Broker 稍后允许重新领取，SDK 不在本地重跑业务                  |
| 结果 RPC 临时失败    | ackMessageLater、changeInvisibleDurationLater 或 forwardToDeadLetterQueueLater 重发对应请求，不调用监听器 |

间隔为 50 ms 时，第一次失败只安排一次 50 ms 后的尝试；若再次失败，失败分支才另安排下一次。等待不使用消费线程 sleep。

| ScheduledExecutorService 方法                             | 参数和执行含义             | 本例用途          |
|---------------------------------------------------------|---------------------|---------------|
| schedule(task, delay, unit)                             | 等 delay 后执行一次，无周期参数 | 延迟业务提交与结果请求重试 |
| scheduleAtFixedRate(task, initialDelay, period, unit)   | 按 period 推算计划起点     | 此消费链不使用       |
| scheduleWithFixedDelay(task, initialDelay, delay, unit) | 上轮结束后再等 delay       | 心跳与续期检查       |

例如首次不延迟、任务耗时 8 ms、间隔 10 ms：线程可用时固定速率的计划起点为 0、10、20 ms，固定延迟为 0、18、36 ms。单次 schedule(task, 10, MILLISECONDS) 只触发一次。调度资源不是业务线程，回调表达式也不会自动创建线程。

普通模式逐条提交并在结果回调中调用 eraseMessage。FIFO 的 [consumeIteratively](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/FifoConsumeService.java) 则串起两个不同完成条件。下面是其主流程片段，失败清理见完整方法：

```java
MessageView messageView = messageViewIterator.next();
ListenableFuture<ConsumeResult> consumeResultFuture = consume(messageView);
ListenableFuture<Void> eraseFifoMessageFuture = Futures.transformAsync(
        consumeResultFuture,
        consumeResult -> processQueue.eraseFifoMessage(messageView, consumeResult),
        MoreExecutors.directExecutor());
```

transformAsync 会等待回调返回的结果处理 Future，而不是立即把一个 Future 当作普通返回值完成。上游的 Guava 组合方式保留，变量名明确每个阶段；成功回调继续取迭代器下一条，失败回调停止当前链并移除未开始消息的本地缓存，不向 Broker 确认它们。未加速时迭代整批，加速时每组各有一条链。

#### 结果完成与缓存释放为什么仍要区分

业务 Future 完成不等于 Ack 成功。Broker 已收到 Ack 而响应丢失时，业务结果可以已为 SUCCESS，缓存却仍占用；SDK 重发 Ack，不再调用业务。当前请求成功并退出凭据锁后，evictCache 移除续期登记、扣减缓存并通知等待者。

普通 eraseMessage 与上游一样返回 void，内部异步处理请求及释放；FIFO eraseFifoMessage 返回一个结果处理 Future。本例要求这个 Future 等到释放通知返回才成功，避免同组下一条越过未完成的收尾；这是相对上游回调时序的明确适配，不宣称每处 Future 完成时机逐字一致。`testCompletionIncludesResultRetryAndCacheRelease` 同时观察业务先结束、Ack 响应重试、缓存扣减和释放通知返回。

Runnable 表示执行动作，Callable 可以返回业务结果，Future 表示之后可观察的结果，均不是一种线程。JDK CompletableFuture 在其他链路仍可用于诊断和退出通知；若 handle 回调返回 Future 会产生嵌套，thenCompose 可展平。当前消费链使用上游 ListenableFuture/Futures.transformAsync，不需要把所有同步 getter 也包装成异步阶段。

本例 ClientManager 的模型适配方法等待协议 Future，因此 PushConsumerImpl 的异步结果接口将它提交到共享工作池；ProcessQueueImpl 仍按上游方式取得请求 Future 和注册回调。直接回调不保证固定线程，但不会因此在正常接收线程或定时线程执行阻塞请求。关闭超时后，如果原业务线程忽略中断、稍后才返回，允许该仍存活的消费者线程直接完成最后一次结果请求；已关闭的调度器不会开启新重试。这保留“请求中断不等于线程退出”的关闭语义。

本例的 MessageViewImpl.consumeThrowable 仅沿本地业务 Future 发布原始诊断，供普通重试或最终转死信时生成 failure 文本；重试新尝试会重新记录它。failureConsumer 只报告诊断，onMessageReleased 只唤醒等待者，两者都不决定业务消费策略，也不进入协议或保存模型。

#### 业务失败、确认请求失败和旧凭据失效

| 发生的情况                     | SDK 重做什么                     | 本地缓存何时释放                           |
|---------------------------|------------------------------|------------------------------------|
| 普通或延迟消息业务失败               | 请求 Broker 安排稍后重试，后续领取再执行业务   | 本次重试请求成功或旧领取失效后                    |
| FIFO 业务失败                 | 当前链等待后重新执行业务；达到上限后保存死信并确认原记录 | 结果处理结束后，不能因一次业务失败立即放行同组下一条         |
| 业务成功，Ack 遇到临时 RPC 故障      | 重发 Ack，不重新调用成功过的业务           | Ack 成功或此次本地领取异常结束后                 |
| Broker 明确拒绝结果请求（如参数或状态错误） | 不重发；结果回调结束本地处理，FIFO 停止当前串行链  | 当前领取和链中尚未执行业务的消息移除缓存，不代替 Broker 确认 |
| 领取凭据失效或已被替换               | 结束旧领取的本地处理，不用旧凭据覆盖新状态        | 旧处理链异常结束后                          |

例如同组消费者 A 的 receiptHandle1 已过期，B 用新凭据 receiptHandle2 处理并确认，A 随后返回成功：A 从本地映射取得 receiptHandle1 后向 Broker 请求 Ack，Broker 拒绝失效的 receiptHandle1。SDK 记录诊断并释放旧任务缓存，不改变 B 的确认结果；A 已执行的外部业务不会被撤回。

反过来，若 A 的 Ack 已经成功但响应丢失，同一个已确认令牌仍可幂等重发。结果请求使用 `getReceiptHandle` 只做本地映射，不先查询剩余期限；执行业务前才通过 `validateAndGetReceiptHandle` 检查有效期。否则“已确认所以剩余期限查询失败”会反过来挡住合法的重复 Ack。

`ProcessQueueImpl` 的 Ack、延期和死信请求分别处理对应请求的临时通信故障，安排其 Later 方法重试。永久失败使请求 Future 异常完成，普通结果回调移除当前缓存，FIFO 失败回调清理当前及未开始的消息。FIFO 等待缓存释放后才决定下一步：正常完成继续，异常完成停止当前串行链。这个约束只管本 SDK 的当前链路；凭据超期后其他实例可能重新领取，已经执行的外部业务不会回滚。对应的续期与幂等边界见[投递超时与旧结果](02-message-delivery.md#4-投递超时自动续期与旧结果)。

### 4.2 普通消息：同一队列也可以并行

普通主题使用 `MessageType.NORMAL`。单 Broker 的固定队列之间轮询发送。两条消息在同一队列，客户端有两个工作线程时，可以出现：

```text
队列偏移 0：开始处理 ───────────────→ 成功并确认
队列偏移 1：    开始处理 → 成功并确认
```

第二条先完成是正常行为，不会为了第一条等待。对应 `testSameQueueMessagesCanCompleteOutOfOrder`。

### 4.3 FIFO 的顺序不是靠单线程池

FIFO 主题配置 `MessageType.FIFO`，发送时必须提供 `messageGroup`：

```java
new Message("events", body, "article-42");
```

MQ 只把 `article-42` 当普通字符串。它不知道文章是什么，也不会按文章建立专用线程池。

这里的 `queueCount` 是目标 Topic 在当前 Broker 上的队列数，不是所有 Topic 的队列总数。固定队列配置下，同组消息使用 `Hashing.consistentHash(messageGroup.hashCode(), queueCount)` 进入同一队列。不同组仍可能落入同一队列。普通主题不接受分组消息，FIFO 主题不接受缺少分组的消息。

顺序需要三层配合：

1. **发送路由：**同一消息组进入同一队列，以 Broker 接受写入的先后为准。
2. **Broker 批次限制：**当前批次仍有凭据有效且未确认的消息时，Broker 不向同一消费者组的消费者返回下一批消息。
3. **客户端完成链：**前一条业务以及重试、确认完成后，才调用下一条监听器。

多个生产者同时发送时，队列顺序是实际到达 Broker 的顺序，不自动等于业务发生时间。

#### 同一队列有多个消费者，是否必须逐条 Ack 后才能领取下一条

当前实现允许同一消费者组启动多个消费者，但 **领取与执行业务是两步**。Broker 可以一次把多条消息返回给消费者 A；这些消息都已领取，A 的 SDK 再控制它们何时进入业务监听器。

假设队列有偏移 0、1、2、3 四条消息，批次大小为 3，关闭分组加速，且凭据未过期：

| 步骤                 | Broker 与消费者执行的动作                     |
|--------------------|--------------------------------------|
| A 请求领取             | Broker 一次返回偏移 0、1、2，登记当前批次           |
| A 处理偏移 0           | 偏移 1、2 已在 A 的客户端缓存里，但还不调用它们的业务监听器    |
| 同组 B 请求同一队列        | 当前批次仍有有效未确认消息，Broker 暂不向 B 返回下一批     |
| A 完成偏移 0 的业务与 Ack  | A 的 SDK 开始处理已领取的偏移 1，不需要为偏移 1 再发领取请求 |
| A 完成当前批次全部消息的处理与确认 | A 或 B 后续请求时，Broker 才能返回包含偏移 3 的下一批   |

因此准确说法是：**Broker 限制下一批的领取，消费者 SDK 限制当前批内下一条业务的执行。**不是“每 Ack 一条，Broker 才允许拉取一条”。正常成功路径等待业务与 Ack 完成；达到失败上限时，则等待死信保存与原记录确认后继续。

不同队列可以并行；开启分组加速时，同批次不同消息组也可以并行，下一节说明它的范围。消费者失联、凭据过期后，Broker 可以允许重新领取；它不能终止旧消费者仍在运行的业务线程，因此不能把这里的顺序控制理解为故障时旧、新线程绝不重叠。

#### 消息组从发送走到消费

先看[Message 四个字段与两种组的区别](02-message-delivery.md#21-消息组与消费者组)。下面只跟踪生产者指定的 `messageGroup`：**它不是 SDK 收到批次后才发明的分组，也不是从 consumerGroup 推导出来的值。**

| 阶段 | 实际入口与对象 | messageGroup 在哪里，谁使用它 |
|---|---|---|
| 生产者创建消息 | `new Message(topic, body, messageGroup)` | 应用显式选择顺序键，不从正文自动解析 |
| SDK 选择 Broker | `ProducerImpl.send → send0` | FIFO 对消息组的 UTF-8 字节做 SipHash，再对候选 Broker 数取模 |
| 构造发送协议 | `ProtocolValueConverter.toProtocolMessage` | 非 null 时写 `SendMessageRequest.message.message_group`，生成代码负责序列化 |
| Broker 收到发送请求 | `GrpcMessagingApplication → DefaultGrpcMessagingActivity → SendMessageActivity → ProtocolValueConverter.toMessage` | 通过 hasMessageGroup 还原为 Message.messageGroup，不引入消费者组 |
| Broker 选择 Queue | `SendMessageProcessor.sendMessage → appendMessage` | 对当前 Topic 的队列使用 `consistentHash(messageGroup.hashCode(), queueCount)`；不同消息组可以选到同一 Queue |
| 保存原消息 | `DefaultMessageStore.putMessage → CommitLog.putMessage → JsonMessageCodec.encode` | `CommitLogRecord.storedMessage.message.messageGroup` 随正文保存；各消费者组不各复制一份 Message |
| 消费者发起领取 | `PushConsumerImpl.start → runReceiveEventLoop → ProcessQueueImpl.receiveMessage → ClientManagerImpl.receive` | 请求中的 consumer_group 选择该组进度，本步骤不改原消息组 |
| Broker 返回领取结果 | `ReceiveMessageActivity → PopMessageProcessor.receiveMessage → BrokerProtocolConverter.toProtocolMessageView` | 读取原 StoredMessage 的 Message，再经 toProtocolMessage 返回嵌套的 message_group |
| SDK 还原视图 | `ClientProtocolConverter.toMessageView → ProtocolValueConverter.toMessage → new MessageViewImpl` | 消息组位于 `messageView.getMessage().getMessageGroup()`；外层另外持有编号和当前领取凭据 |
| 登记与提交业务 | `ProcessQueueImpl.onReceiveMessageResult → cacheMessages → FifoConsumeService.consume` | 缓存按原领取凭据登记；若开启加速，才按每条 Message 的消息组组织本批完成链 |

```mermaid
flowchart LR
    CreateMessage["生产者创建 Message<br/>messageGroup = order-1001"]
    SendProtocol["发送协议 Message<br/>message_group = order-1001"]
    BrokerMessage["Broker 还原 Message<br/>按原消息组选择 Queue"]
    StoredContent["CommitLogRecord<br/>storedMessage.message.messageGroup"]
    ReceiveProtocol["领取响应 MessageView.message<br/>message_group = order-1001"]
    SdkView["SDK MessageViewImpl<br/>内部 Message 保留原消息组"]
    ConsumeChain["FifoConsumeService<br/>可选消息组分组与顺序完成链"]
    CreateMessage -->|SDK 转换并发送| SendProtocol
    SendProtocol -->|gRPC 接收并还原| BrokerMessage
    BrokerMessage -->|追加消息正文| StoredContent
    StoredContent -->|Broker 读取原消息并返回| ReceiveProtocol
    ReceiveProtocol -->|SDK 转换为本地视图| SdkView
    SdkView -->|读取 getMessageGroup| ConsumeChain
```

两个路由阶段不能说成同一个哈希：SDK 先选 Broker，Broker 再在本机选 Queue。**同一 Topic、相同消息组在候选节点、排序和队列配置稳定时走相同目标；这不代表一组独占一条队列。**同一消息组并发发送时的写入先后仍取决于请求到达 Broker 的次序，消息组不会按正文里的业务时间自动重排。

完整可点击 Javadoc 放在 [TestGrpcMessaging.testFifoRetriesThenForwardsToDeadLetterQueue](../example/src/test/java/com/xhj/mq/client/java/rpc/TestGrpcMessaging.java)。该用例经生产者 SDK 和网络发送，使用一个消息组并验证重试与下一条推进；下面的批次并行用例则直接在 Broker 中构造消息，以专门观察消费侧，不能把两种实验的入口说成完全相同。

### 4.4 分组加速与跨批次限制

`fifoConsumeAccelerator=false`：整个接收批次按队列顺序处理。

`fifoConsumeAccelerator=true`：同批次按 `messageGroup` 分组；组内串行，不同组可并行。两种方式都可以使用多个工作线程。

以第二篇的 `order-sync` 消费者、两个订单和同一条 Queue 为例，开启加速后：

```text
Map<String, List<MessageView>> messageGroup2MessageViewList
  "order-1001" → [messageView1, messageView3, messageView5]
  "order-2002" → [messageView2, messageView4]
```

这里两个 List 都属于同一个 consumerGroup；value 只持有原有 MessageView 引用，没有复制正文。Map 是本次 `consume` 的局部变量，不是服务字段，也不跨批追加。方法返回后，结果回调仍持有各 List 的 Iterator，所以未结束的完成链可以继续使用它们。

`consume` 负责分组并首次提交各条链；`consumeIteratively` 才负责 Iterator.next。它先处理当前视图，等待业务及 `eraseFifoMessage` 的完整 Future（包含必要重试、确认和缓存释放）结束，再取本组下一条。不能把方法名里的 consume 或某个工作线程结束，直接理解为整个批次已经处理完。

默认配置为 false，不会创建这张分组 Map。开启加速也不会绕开 Broker 按 consumerGroup/Queue 记录的旧批次占用；同一消费者组下的多个 PushConsumer 仍受这个限制。


`testAcceleratorDoesNotBypassQueueBatch` 使用一条队列、每批最多 3 条消息：

| 偏移 | 正文 | 分组    | 接收批次 |
|----|----|-------|------|
| 0  | 1  | alpha | 第一批  |
| 1  | 2  | alpha | 第一批  |
| 2  | 3  | beta  | 第一批  |
| 3  | 4  | gamma | 第二批  |

第一条 alpha 阻塞时：

- beta 可以完成，因为它在第一批中的另一条完成链。
- 第二条 alpha 不能开始，因为前一条尚未完成。
- gamma 不能领取，虽然属于另一个组，但它在下一批。

这说明“不同组能并行”有当前批次的范围，不能省略 Broker 的限制。某批未确认消息的凭据全部过期后，Broker 可以允许同组消费者重新领取旧记录；过期并不保证旧工作线程已经停止。

### 4.5 ClientManager 怎样找到原节点，哪些操作访问多个节点

`getRpcClientByQueue` 不是 RocketMQ 原方法名。它先验证 `MessageQueue` 属于当前 Topic 路由，再将 `brokerName` 转成远端地址，最后从 `endpoint2RpcClient` 找已有客户端。收到消息后，领取凭据中的队列身份决定确认回到哪个 Broker，不能随机选一个连接。

`getRpcClientsByRoute` 则取得当前 Topic 涉及的多个 Broker。登记与心跳需要访问这些节点，关闭管理器则需要回收它拥有的全部客户端；`executeOnAllRpcClients` 对传入列表逐个执行指定动作，一个失败后仍访问其余目标，最后汇总异常。它是本例共用循环，不是并行任务，也不是向所有节点广播正文。

这里的 `Function<RpcClient, ListenableFuture<Status>>` 接收一个 RPC 客户端，返回一次状态请求的 Future；不是 MQ 业务消费者。JDK 的 Consumer<T> 则只接收一个参数并执行动作，不返回值。真正的 MQ 业务消费者由 PushConsumerImpl 与 MessageListener 协作完成。

### 4.6 怎样读 Lambda 与多层调用，怎样判断是否写得太绕

先判断“传了一个动作”和“把动作交给别的线程”是不是同一回事：不是。执行位置由调用这个动作的代码决定，Lambda 本身不会启动线程。

| 写法                                                        | 当前代码怎样执行                          | 这个动作不代表什么                 |
|-----------------------------------------------------------|-----------------------------------|---------------------------|
| rpcClient.sendMessage(request)                            | FutureStub 发起请求，返回协议 Future       | 不是同步返回 SendReceipt，也不自动重发 |
| responseFuture.get()                                      | 当前 Java 调用者等待这一份 Future           | 不是阻塞整个 Channel 的网络线程      |
| activity.sendMessage(request).whenComplete(...)           | Activity 完成后写回响应；当前本地处理通常已在请求线程完成 | 不因为有 Future 就另起业务线程       |
| writeResponse 的 Function<Status, T>                       | 传入错误状态时调用 apply，构造该 RPC 的错误响应     | 不是执行业务或注册网络重试             |
| messageViewList.stream().map(...).toList()                | 当前线程逐项进行值转换并组装列表                  | 不会再去 Broker 领取一批          |
| messageGroup2MessageViewList.computeIfAbsent(...)         | 取得或创建本批次某组的 List，再向它加入消息          | 不创建 Broker 队列，也不启动线程      |
| consumeCompletionFuture.whenComplete(...)                 | 缓存释放、结果处理完成后再推进 FIFO              | 不是又执行一次监听器                |
| listeningExecutorService.submit(validatedConsumeCallable) | 交给工作线程；校验凭据后执行一次 Callable         | 这里才出现明确的业务任务调度            |

Function 的泛型只是“输入类型 → 输出类型”。例如 `Function<Status, AckMessageResponse>` 的 apply 接收 Status 并返回响应；Lambda 可展开成匿名类的 `apply` 方法。Supplier 则没有输入，只通过 get 返回值。**声明动作不执行动作；调用 apply/get 才执行；是否异步要看外面有没有执行器或异步 API。** 本例 RPC 通信不再用一个 Function 包装全部 Stub 调用，协议方法直接可见。

转换链可以在脑中展开为“创建结果 List → 遍历本次消息 → 转换一条 → 加入 List”。若转换中还嵌套网络调用、状态更新和业务判断，就应展开中间值与步骤；不能只靠增加一层转发方法把复杂度藏起来。

同样，多层方法不一定多余，要看是否跨过真实职责：

- ProcessQueueImpl 处理结果，PushConsumerImpl 提供异步请求接口，ClientManager 寻址并适配模型，RpcClientImpl 只发协议请求；服务端 Activity 转换，Processor 修改状态。这些职责不能为了少跳转全合并。
- `MessageConsumeProgress progress = state.getProgress()` 是取得同一份共享进度，随后 setAcknowledged 直接改它，不是隐式复制同步。
- ReceiptHandleManager 展开当前凭据、Topic 路由和期限阈值；Processor 展开进度和当前领取对象。中间值无需再包装成 DTO、转发 Getter 或工具壳。

简洁来自**分工清楚、同类流程稳定**，不是 Lambda 越少越好，也不是把所有事情挤成一个方法。

### 4.7 本地唤醒信号怎样连接接收、释放与关闭

PushConsumerImpl 中的 receiveSignalQueue 是 `BlockingQueue<Boolean>`，容量只有 **1**。它不保存待消费的 Message，也不为每条通知保存一项业务记录。Boolean.TRUE 的唯一含义是：**请接收线程再检查一次状态。**

**接收唤醒：三个触发来源合并为一个检查标记。**

```mermaid
flowchart TB
    timer["consumerTimer：心跳与凭据续期检查结束"] -->|offer TRUE| signals["receiveSignalQueue：容量 1 的本地信号队列"]
    released["ProcessQueue：退出缓存锁后调用 messageReleasedRunnable"] --> callback["PushConsumerImpl.onMessageReleased"]
    callback -->|offer TRUE| signals
    fatal["后台设施致命失败：设置 receiveLoopEnabled=false"] -->|offer TRUE| signals
    signals -->|接收线程 take 后重新检查| receive["runReceiveEventLoop：检查 receiveLoopEnabled、队列和缓存余量"]
    receive -->|仍在接收且有缓存容量时请求领取| rpc["ReceiveMessage RPC：返回当前可领批次，可以为空"]
```

同一个 onMessageReleased 回调还会发出另一条本地通知，目标是等待缓存排空的关闭线程，不是接收线程：

```mermaid
flowchart TB
    callback["onMessageReleased"] -->|持有 cacheDrainMonitor 时 notifyAll| monitor["cacheDrainMonitor 上的等待者"]
    monitor -->|醒后重新获得同一监视器| close["关闭线程：while 检查缓存数量"]
    close -->|缓存已经排空时继续| stop["回收工作池和定时器"]
```

| 数据或锁                                    | 实际保存或保护什么               | 谁等待、谁触发                                   |
|-----------------------------------------|-------------------------|-------------------------------------------|
| ProcessQueueImpl.handle2Message         | 已领取、尚未结束的真实 MessageView | 领取结果进入缓存；完整结果处理结束后移除                      |
| receiveSignalQueue                      | 零个或一个 TRUE 标记           | 接收线程空轮询后 take；维护结束、缓存释放或致命失败时 offer       |
| cacheDrainMonitor                       | 不保存消息，是关闭等待所使用的监视器      | close 在此等待，onMessageReleased 在此 notifyAll |
| PushConsumerImpl 的 this                 | 启动、关闭等生命周期操作            | start 和 close 使用它；它不是上面两个通知对象             |
| ConsumeTask 的 `consumeCompletionFuture` | 当前领取的结果处理与缓存释放完成        | FIFO 据此处理下一条，它不是唤醒队列或 Broker 进度           |

例如本地缓存已满，接收线程没有领取到新消息，准备 take：

1. 消费流程完成一条消息的结果处理，ProcessQueue 先移除原凭据登记、扣减缓存条数与字节，然后退出缓存锁。
2. ProcessQueue 调用 messageReleasedRunnable，实际进入 PushConsumerImpl.onMessageReleased；这只是普通 Java 回调，不发送网络消息。
3. 回调 offer(TRUE)。若接收线程已经在 take 中等待，就唤醒它；若尚未开始等待，标记留在队列里，下一次 take 立即取得它。
4. 接收线程重新扫描各队列，按实际缓存余量请求 Broker。它不会把一个 TRUE 当作只能接收一条消息。

若几条消息连续结束，第一次 offer 可能成功，后续 offer 因队列已有标记而返回 false。这是**通知合并，不是业务消息丢失**：真正的 MQ 消息仍由 Broker 保存，本地已领取数据仍由缓存和处理任务管理。醒来后必须重新扫描实际状态，不能按标记数量安排消费。

另一条链服务于关闭：close 已停止接收并等待接收线程退出，随后在 cacheDrainMonitor 上循环检查 `getCachedMessageCount() > 0`。timedWait 释放的只是 cacheDrainMonitor 的锁，不是外层生命周期的 this 锁；释放回调不需要获取生命周期锁，所以已领取任务仍能继续处理并通知关闭线程。

cacheDrainMonitor.notifyAll 只是让等待者重新检查，不表示这一刻所有消息都结束。最后一条消息也释放后，关闭线程才继续回收工作池和定时器。ProcessQueue 退出自己的缓存锁之后才回调；结果请求也在退出 ReceiptHandleManager 锁之后才释放缓存，避免关闭线程查缓存与释放线程通知之间形成相反的锁顺序。

生产者向远端 Broker 保存新消息，不会直接 offer 当前 SDK 的 receiveSignalQueue。当前实现是短轮询：consumerTimer 周期执行 runHeartbeatAndReceiptRenewalTask 并唤醒接收线程，再由接收线程发 RPC 检查 Broker。正常 close 则设置 receiveLoopEnabled=false 并 interrupt 接收线程，使正在 take 或阻塞 RPC 的线程退出；致命失败路径使用本地信号使循环及时发现停止条件。三者不是同一种通知。

源码入口：[PushConsumerImpl.runReceiveEventLoop/runHeartbeatAndReceiptRenewalTask/onMessageReleased/close](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/PushConsumerImpl.java)、[ProcessQueueImpl.receiveMessage/evictCache](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/ProcessQueueImpl.java)。容量与唤醒的观察案例见 testRunningMessagesCountTowardsCacheLimits 和 testMessagesSentAfterStartAreEventuallyAcknowledged；关闭是否等待结果处理，见 testCloseWaitsForLocalRetryAndAcknowledgement。

## 5. 网络故障、容量与关闭

### 5.1 网络失败与对象锁不能沿用进程内的理解

**一次 RPC 超时，可能发生在服务端已保存消息之后。**`testUncertainSendResultsDoNotAutomaticallyResend` 让服务端追加后暂停响应，客户端得到`ProxyTimeoutException`（原 gRPC 状态为 `DEADLINE_EXCEEDED`），Broker 中却已有一条记录。Channel 配置禁用 gRPC 自动重试，也不自行重发 `SendMessage`；业务主动重发仍可能产生重复。

服务端把业务拒绝写入响应体 Code/Status，SDK 在 ClientImpl.checkResponseStatus 解释；没有正常响应的传输失败则在 ClientImpl.handleClientFuture 保留并解释原始 cause，状态对照见 [gRPC 使用](03-grpc-usage.md#63-三种结束不要混在一起)。这条异常路径与业务诊断上报独立：普通失败只传新的不可见时长，主动转死信可以携带监听器错误摘要；两者都不序列化 Java `Throwable`。

**客户端锁不能锁住远端 Broker。**续期管理器按本地计时决定是否续期，结果请求先取当前凭据，再确认，这两步在同一把客户端锁内执行，避免自己的定时器在中途换凭据；过期和服务端重新投递仍可能发生，最终以 Broker 的校验为准。续期请求传“还允许延长多久”，不传 `System.nanoTime()` 的绝对值；不同 JVM 的单调时钟起点不能直接比较。

续期响应丢失时，客户端可能不知道新凭据。此实现记录网络失败并继续检查其他消息；若服务端已换发凭据，旧凭据会被拒绝，不能猜测一个新凭据继续确认。该条消息的确认期限到达后，Broker 可以允许同组消费者再次领取它。网络异常不能撤销已经执行的业务，应用需要幂等。

### 5.2 哪些东西占容量

| 配置                           | 限制的对象                               |
|------------------------------|-------------------------------------|
| `BrokerConfig.capacity`      | 原始消息保留条数，包含已确认记录                    |
| `maxStoredBytes`             | 原始正文总字节数                            |
| `maxMessageBytes`            | 单条正文最大字节数                           |
| `deadLetterCapacity`         | 独立死信记录数量；正文按原位置读取，不在记录中另存           |
| `cachedMessageCountPerQueue` | 每队列客户端缓存条数，包含执行中、FIFO 重试中、等待请求结果的消息 |
| `cachedMessageBytesPerQueue` | 上述缓存的正文总字节数                         |
| `receiveBatchSize`           | 一次接收最多条数，允许 1～64                    |

正文容量不是整个 JVM 的精确内存上限；对象、集合、异常栈等也占内存。缓存字节上限必须能容纳 Broker 允许的单条正文，否则消费者可能永远无法领取合法消息。

`testRunningMessagesCountTowardsCacheLimits` 中，每条消息 2 字节，缓存允许 8 条但总字节只允许 2。因此第一条运行时，只能缓存 1 条；确认并释放容量后才能接收第二条。

字节额度只计算正文：两字节额度已满时，非空正文要等已有消息释放；零字节正文仍可能被领取，但照样占用一条缓存和一次领取状态。因此 `maxBytes=0` 是合法额度，不代表“无限制”，也不代表所有消息都不能领取。Broker 仍按候选顺序检查，遇到下一条放不下的正文便结束本批次，不为寻找空正文而越过它。上述测试通过当前线程连续调用缓存接口，确定性验证零字节正文、空批次及释放后继续领取；前面的 SDK 场景仍验证真实线程中的业务执行。

`maxStoredBytes` 同样统计二进制正文，不等于 JSON 文件大小；字段名、数值数组表示、消费进度和诊断记录另占空间。

工作池使用固定线程数。任务队列本身不是限流依据；接收端的缓存条数和字节数限制，才约束进入处理过程的消息数。

### 5.3 正常关闭与超时关闭

正常使用顺序：停止生产 → 等待目标消息确认并检查死信 → 关闭 PushConsumerImpl → 关闭 ClientManager（由它关闭各 RpcClientImpl）→ 关闭 GrpcServer → 关闭 Broker。

客户端 `close` 的内部顺序：

1. 停止新接收，等待接收线程退出。
2. 等待已经领取的处理链；此时工作池和定时器仍可用，FIFO 还能继续重试和处理批内下一条。
3. 工作完成后关闭消费线程池，再关闭定时器。
4. 线程真实退出后注销消费者。

普通消费者执行业务失败后，SDK 请求 Broker 安排稍后重试，并释放本地缓存；该消息不再属于当前客户端正在处理的任务。因此 `close` 不是“清空 Broker 全部消息”的命令。

关闭超时会停止续期、取消待运行任务并请求中断工作线程，然后报告未完成。业务若忽略中断，`isTerminated()` 仍为 false；解除阻塞后再次 `close`，才能确认该实例的本地线程已退出。其他实例可以一直运行，但旧实例已领取的消息仍要等确认、交回重试或到期，不能因启动了另一个实例就立即再发一遍。

多节点注销会逐个通知。某节点暂时不可达时，SDK 保留诊断，本地线程仍可正常退出；远端残留登记到期后，由 Broker 在后续心跳或登记统计时清理。如果节点明确拒绝注销，`close()` 会报告错误，调用方仍可再次关闭。有后台停止原因时，`close()` 优先报告该原因，注销错误作为附加异常保留。停止消费者之后再关闭 `ClientManager`，它会关闭自己管理的全部 gRPC 连接。

`firstFailureFuture` 是 `CompletableFuture<Throwable>`：调用方可以等待第一条后台诊断。`stopCauseAtomicReference` 是 `AtomicReference<Throwable>`：它保存真正导致停止接收的异常，并非另一个待完成任务。`close` 从引用中取出 `Throwable` 再报告，短暂故障留下的第一条诊断不会盖住后来真正停止的原因。

关闭 Broker 前应停止活跃消费者；未过期登记仍存在时拒绝关闭，失联登记到期后可清理。关闭后释放运行时内存及存储资源。磁盘文件保留，下一次打开时校验并恢复。

存储配置与重启恢复另见[磁盘存储：日志、队列索引与检查点](05-disk-storage.md)。`BrokerController` 装配各 Processor 并持有一个 MessageStore；唯一运行实现 DefaultMessageStore 负责日志、索引与检查点，不是内存容器加一个可选备份。

## 6. 配置与测试入口

### 6.1 最小配置从默认值开始

`BrokerConfig`、`TopicConfig`、`SubscriptionGroupConfig` 和 `ConsumerConfig` 都是不可变配置，使用 Lombok builder 创建，不在运行时修改队列数量或消费模式。

`brokerName` 默认生成 UUID；多节点案例显式使用 `broker-a`、`broker-b`，不能重复。每次 `.consumerGroup(consumerGroupConfig)` 增加一条已经构造好的组订阅定义，所有组地位相同，没有默认组。构建后组与 Topic 的订阅关系固定。查询待处理数量、确认状态、等待确认结果时都必须传组名；`readStoredMessage(receipt)` 只读原消息，不依赖任何消费者组。默认最多登记 1000 个后台消费者，登记租期等于配置的不可见时长。

默认：每个已配置 Topic 有 1 个队列；整个 Broker 最多保留 1000 条消息、正文总计 16MiB，单条最多 1MiB；最多处理 3 次，不可见时间 30 秒，重试间隔 50ms。客户端默认 2 个工作线程、每队列缓存 16 条/1MiB、每批最多 16 条、分组加速关闭、自动续期开启、10ms 心跳与凭据续期检查间隔、最多续期 5 分钟。

`heartbeatAndReceiptRenewalInterval` 须小于不可见时间的一半；客户端最大续期时间不能短于首次不可见时间。较短的测试配置仅用于受控案例，不表示生产推荐值。

### 6.2 测试与阅读顺序

先读输入、监听器和最终断言，再沿该方法的 Javadoc 进入实现。下表按知识顺序选入口，不要求先读完所有参数校验和故障注入用例。

| 顺序 | 测试入口 | 重点观察 |
|---|---|---|
| 1 | [TestSdkUsage](../example/src/test/java/com/xhj/mq/example/TestSdkUsage.java) | 应用分别创建 Broker、生产者和消费者；业务只实现监听器，不操作缓存或凭据 |
| 2 | [TestMessageConsumption](../example/src/test/java/com/xhj/mq/client/java/impl/consumer/TestMessageConsumption.java) | 从发送、领取、监听器返回到确认与释放缓存；普通消息可乱序完成，提交线程池不等于释放容量 |
| 3 | [TestPushConsumerLifecycle](../example/src/test/java/com/xhj/mq/client/java/impl/consumer/TestPushConsumerLifecycle.java) | 相同环境比较未启动关闭、重复启动和已启动关闭；停止接收与线程真正退出分开观察 |
| 4 | [TestFifoMessageConsumption](../example/src/test/java/com/xhj/mq/client/java/impl/consumer/TestFifoMessageConsumption.java) | 重试成功、耗尽转死信、结果请求被拒绝；批内按消息组加速但不能越过 Broker 的下一批限制 |
| 5 | [TestDelayedMessageDelivery](../example/src/test/java/com/xhj/mq/broker/TestDelayedMessageDelivery.java) | 首次十秒等待、日期回拨与单调时钟重试；Broker 无消费者时也可到期放行，关闭后停止定时线程 |
| 6 | [TestMessageDeliveryLifecycle](../example/src/test/java/com/xhj/mq/client/java/impl/consumer/TestMessageDeliveryLifecycle.java) | 凭据替换、累计续期上限、超时接管；旧/新业务可能重叠，旧凭据不能确认新领取；结果请求重试不重复监听器 |
| 7 | [TestGrpcMessaging](../example/src/test/java/com/xhj/mq/client/java/rpc/TestGrpcMessaging.java) | 两个生产者、两个消费者以独立线程经真实 TCP 通信；发送结果不确定、断连、确认及最终死信请求 |
| 8 | [TestMultiTopicMessaging](../example/src/test/java/com/xhj/mq/broker/TestMultiTopicMessaging.java) 与 [TestConsumerSubscriptions](../example/src/test/java/com/xhj/mq/broker/TestConsumerSubscriptions.java) | Topic 类型/轮询独立；订阅多对多、组间确认独立；未订阅请求被拒绝，无消费者时生产者仍可保存 |
| 9 | [TestClientRouting](../example/src/test/java/com/xhj/mq/client/java/impl/TestClientRouting.java) 与 [TestMultiBrokerMessaging](../example/src/test/java/com/xhj/mq/client/java/impl/TestMultiBrokerMessaging.java) | 按地址复用 Channel、按 Topic 缓存路由；结果回到原 Broker，故障节点不自动转移未确认记录 |
| 10 | [TestBrokerStorage](../example/src/test/java/com/xhj/mq/broker/TestBrokerStorage.java) | 日志/CQ/检查点的真实内容、恢复与锁；错误元数据不覆盖原文件，正常重开与强制结束 JVM 分开观察 |
| 按需 | [TestMqProtocol](../example/src/test/java/com/xhj/mq/client/java/rpc/TestMqProtocol.java) | 请求/响应结构、连续字段号、序列化、optional 的缺失与零值，以及 Timestamp/Duration 转换 |

订阅案例中的 `search` 组同时订阅文章与商品，`audit` 只订阅文章、`inventory` 只订阅商品：两条原消息对应四条组进度，确认其中一组不影响其他组。并发领取、重启和订阅配置变更继续使用这组关系检查，不把配置变化当成空目录重新初始化。

以下三个方法适合做全局链路入口：

- `TestMessageConsumption.testSendReceiveConsumeAndAcknowledge`：成功主线。
- `TestGrpcMessaging.testFifoRetriesThenForwardsToDeadLetterQueue`：从 Message.messageGroup、网络发送、磁盘保存到 SDK 结果处理。
- `TestFifoMessageConsumption.testAcceleratorDoesNotBypassQueueBatch`：比较批内并行与跨批阻挡。它直接向 Broker 构造消息以聚焦消费侧，不把它当作生产者网络发送示例。

并发案例 `TestGrpcMessaging.testTwoProducersAndTwoConsumersUseIndependentThreads` 使用主测试线程控制两个阶段：先让两个发送任务保存消息，再等待两个监听器都进入屏障后统一放行。这样能观察“已经领取但尚未确认”，不靠睡眠碰运气，也不假定哪位消费者一定领取哪条消息。

```mermaid
sequenceDiagram
    participant T as 主测试线程
    participant P as 两个生产者工作线程
    participant B as Broker请求线程
    participant C as 两个消费者SDK
    T->>P: 放行两个发送任务
    P->>B: 经TCP调用Send RPC
    B-->>P: 返回各自保存回执
    T->>C: 分别启动消费者
    C->>B: 经TCP领取消息
    B-->>C: 各自返回一条消息
    C-->>T: 两个监听器都已进入屏障
    T->>B: 观察两条仍未确认
    T->>C: 放行监听器返回SUCCESS
    C->>B: SDK经TCP发送Ack RPC
    T->>B: 核对确认与线程隔离结果
```

`ProcessInstance`、命令组装和文件锁等待仅服务进程退出实验，放在 `example/src/test`。需要读这部分时再看[进程工具专题（选读）](06-process-instance.md)，不必先学进程封装才能理解 MQ。

### 6.3 运行方式

在 IDEA 中关联 `study-code/settings.gradle`，选择 JDK 17，并将 **Build and run using** 与 **Run tests using** 设为 **Gradle**。同步后直接点击测试方法旁的运行或调试按钮，proto 生成和编译由插件自动安排。

命令行在 `study-code` 目录执行：

```powershell
gradle test
```

已用 Gradle 8.5 验证；构建脚本不强制这一版本，也不修改读者的 Gradle 启动参数。`test`、`check`、`assemble`、`clean` 使用 Gradle 插件提供的标准任务，没有另外编排根项目任务。

依赖版本、Proto 生成目录、两类 `MessageType` 与 IDEA 跳转排查集中放在 [gRPC 的代码生成](03-grpc-usage.md#3-构建后生成什么我们还需要写什么)和[IDEA 调试](03-grpc-usage.md#7-在-idea-中生成跳转和调试)。

测试报告位于 `mini-rocketmq/example/build/reports/tests/test/index.html`。调用链在测试方法的 JavaDoc 中直接阅读和跳转，无需生成单独的 HTML 文档。

## 7. 与 RocketMQ 源码的对应关系

本节是按需阅读的源码对照：先读完消息主线，再比较这些实现差异。采用以下固定发布版本：

- `rocketmq`：`rocketmq-all-5.5.1`。
- `rocketmq-clients`：`java-5.2.2`。
- SDK 的 `protos` 协议子模块：`bc8e1845a8b0a1b5ec828690324401a323244354`，按 SDK 引用的固定提交阅读。

[rocketmq](../../../sources/rocketmq/README.md) 包含 Broker、存储、Proxy 和传统客户端；[rocketmq-clients/java](../../../sources/rocketmq-clients/java/README-CN.md) 包含这里对照的新版 Java SDK；[protos](../../../sources/rocketmq-clients/protos) 是 SDK 引用的协议。`rocketmq/client` 与 `rocketmq-clients/java/client` 是两套客户端实现，不能混成一条调用链。本例对照后者与 Proxy 的 gRPC 接入流程，使用自己的 proto，不与原版 SDK 协议兼容。

这里对照各自的实现职责；本模块的自定义协议只能在本模块的客户端与服务端之间通信。

### 7.1 名称与 RocketMQ 源码怎样对应

在服务端，固定版本 RocketMQ 的 [TopicConfigManager.topicConfigTable](../../../sources/rocketmq/broker/src/main/java/org/apache/rocketmq/broker/topic/TopicConfigManager.java) 按主题名称管理 `TopicConfig`，[TopicConfig.getTopicMessageType()](../broker/src/main/java/com/xhj/mq/config/TopicConfig.java) 从主题属性中读取类型。本例用 `topicName2TopicConfig` 和精简后的 `TopicConfig` 保留这层关系，不复制动态建主题、权限、读写队列配置等管理功能。

核心接口与行为参考 Java SDK 随附的 [service.proto](../../../sources/rocketmq-clients/protos/apache/rocketmq/v2/service.proto) 与 [definition.proto](../../../sources/rocketmq-clients/protos/apache/rocketmq/v2/definition.proto)。Java 层还要区分 SDK 模型和线上协议模型：**本例 `SendMessageResponse.receipt` 使用生成类 `com.xhj.mq.protocol.SendReceipt`；SDK 对外返回普通 Java 类 `com.xhj.mq.model.message.SendReceipt`。两者职责对应，但不是同一个类。上游协议仍使用 `SendResultEntry`，本例不为了名称一致保留单元素结果列表。**

| 操作或数据     | 本例使用的名称                                                                                                  | 上游对应位置                                                                       |
|-----------|----------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------|
| 发送        | `SendMessage`、`SendMessageRequest.message`、`SendMessageResponse.receipt`、`SendReceipt.message_id/offset` | `service.proto` 中的发送接口及结果条目                                                  |
| 领取        | `ReceiveMessage`、`ReceiveMessageRequest.message_queue/batch_size`                                        | `service.proto` 中的领取接口                                                       |
| 确认        | `AckMessage`、`AckMessageRequest.consumer_group/receipt_handle`                                           | `service.proto` 中的确认接口                                                       |
| 调整不可见时长   | `ChangeInvisibleDuration`、`invisible_duration`、响应中的 `receipt_handle`                                     | `service.proto` 中的续期接口                                                       |
| 转入死信队列    | `ForwardMessageToDeadLetterQueue` 及同名请求、响应                                                               | `service.proto` 中的死信接口                                                       |
| 客户端存活与退出  | `Heartbeat`、`NotifyClientTermination` 及各自请求、响应                                                           | `service.proto` 中的客户端管理接口                                                    |
| 消息属性      | `message_group`、`delivery_timestamp`、`delivery_attempt`                                                  | 上游集中在 `SystemProperties`；本例区分生产者提交的 `Message` 与 Broker 返回的 `MessageView`     |
| 队列编号      | Java `queueId`，proto `MessageQueue.queue_id`                                                             | SDK `MessageQueueImpl.queueId` 与协议 `MessageQueue.id`                         |
| Broker 名称 | Java `brokerName`，proto `MessageQueue.broker_name`                                                       | Broker 配置的 `brokerName` 与协议 `Broker.name`；上游 `Broker.id` 是主从副本编号，不能用于表达这里的名称 |

**本例借鉴 RocketMQ 的机制，不复制未实现的协议能力。** 阅读两份源码时需要区分以下设计：

- 上游 `ReceiveMessage` 是服务端流式 RPC，逐项返回消息或状态；本例是一元 RPC，一次返回消息列表。
- 本例直接用 `string topic`、`string consumer_group` 和 `string broker_name` 表达名称，不实现资源命名空间或主从副本编号。生产者只提交 `Message`，Broker 向消费者返回 `MessageView`。
- 上游在凭据中编码定位信息；本例的 `receipt_handle` 只传不透明令牌，由 Broker 按消费者组查找领取状态，不在客户端手写凭据编解码。SDK 内部的 `ReceiptHandle` 仍携带队列与位置，供客户端选择要连接的 Broker。
- 本例没有主从地址发现，`MessageView.broker_name` 明确表示 Broker 名称。不要把它当作主机 IP；名称对应哪个连接，由客户端已有的连接列表决定。
- 本例 `HeartbeatRequest.client_id` 显式传客户端编号；上游使用 `x-mq-client-id` 请求元数据。上游发送前由 SDK 的 [PublishingMessageImpl](../../../sources/rocketmq-clients/java/client/src/main/java/org/apache/rocketmq/client/java/message/PublishingMessageImpl.java) 生成消息编号，本例仍在 Broker 保存时生成，不把编号生成方式的差别掩盖成同一种实现。
- 本例业务拒绝通过响应体 `Status` 返回，传输失败由 gRPC 状态表达；未复制上游的批量部分成功协议。发送、确认的请求直接定义为单条，领取响应才使用列表；`message_queue` 与 `max_bytes` 表达本例领取定位和容量边界，最终转死信请求的诊断文字用于保存已知失败原因，不向 SDK 返回内部死信结构。
- `GetConfig` 合并本例的路由和固定消费配置，不是官方线上兼容协议。普通失败延期和自动续期共用 `ChangeInvisibleDuration`；FIFO 本地重试只改 SDK 视图，最终转死信请求才报告次数。

**本例的 Proto 文件组织见 [gRPC 使用](03-grpc-usage.md#22-文件声明和-java-生成配置)，只有一份 service.proto。** RPC、请求响应和公共类型按长等号注释分块，核心名称参考 RocketMQ，字段号则在每个消息内从 1 连续排列。上游仍使用 service.proto 与 definition.proto 分文件管理；文件组织相似不是互通的前提，协议必须逐字段核对。

相比完整 RocketMQ 协议，本例保留的是已实现功能所需的字段。未纳入的字段各有用途，不能称为“冗余无用字段”：

| 上游定义                                                     | 用途              | 本例的处理                                                      |
|----------------------------------------------------------|-----------------|------------------------------------------------------------|
| `SystemProperties.tag/keys`、`Message.user_properties`    | 标签、消息键及自定义属性    | 未提供这些元数据能力；需要传递的业务内容放在正文中，不等于实现了服务端标签过滤                    |
| `body_digest/body_encoding`                              | 正文摘要、正文编码方式     | 没有实现这套消息级摘要校验与压缩编码协议                                       |
| `born_timestamp/born_host/store_timestamp/trace_context` | 生产与存储信息、链路追踪上下文 | 未纳入这些观测信息                                                  |
| `TRANSACTION`、`EndTransaction`                           | 事务消息及事务结果通知     | 未实现事务消息                                                    |
| `QueryRoute/QueryAssignment`                             | 查询路由及消费分配       | 本例从固定 Broker 地址查询 Topic 路由，消费者共同竞争领取；没有实现这两个官方 RPC 或独占队列分配 |

具体定义可对照固定源码中的 [definition.proto](../../../sources/rocketmq-clients/protos/apache/rocketmq/v2/definition.proto) 和 [service.proto](../../../sources/rocketmq-clients/protos/apache/rocketmq/v2/service.proto)。其中的 `Status`、流式响应等差异见上面的接口说明，不能因为 Java 方法名称相同，就直接替换成官方 SDK。

还有一种情况是**服务端需要，但客户端不需要接收**：`BrokerConfig` 的磁盘路径、总存储容量等仍由服务端使用，不放入 `GetConfigResponse`。客户端在 `GetConfigRequest.topic` 中指定目标，响应只返回这个 Topic 的类型与队列数，以及消费者需要的 Broker 通用参数；它不是整个 Broker 的完整配置。从响应中移除它们，不是删除服务端的存储或容量控制功能。

Java 类按职责对应，避免把同一概念换一套名字，也避免为了名字相同而增加无用的接口和实现类：

| 类                                                                                                                              | 对应关系                                                                             |
|--------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------|
| `Message`、`MessageView`、`SendReceipt`、`Producer`、`PushConsumerImpl`、`MessageListener`、`ConsumeResult`                          | 沿用 SDK API 名称；本例直接用精简模型和实现，没有复制整套 API/Impl 分层                                    |
| `MessageType`、`MessageQueue`                                                                                                   | 沿用消息类型、队列概念；SDK 队列实现类名为 `MessageQueueImpl`，本例没有另加只为名称配套的接口                       |
| `ConsumeService`、`StandardConsumeService`、`FifoConsumeService`、`ProcessQueue`                                                  | 对应 SDK 消费执行和缓存职责，详见本节下方的源码对照                                                     |
| `GrpcServer`、`GrpcMessagingApplication`                                                                                        | 沿用 Proxy 的服务启动与生成接口实现类名称                                                         |
| `ReceiptHandle`、`ReceiptHandleManager`、`QueueLevelConsumerManager`、`BrokerConfig`、`TopicConfig`、`SubscriptionGroupConfig`      | 对照 Broker/Proxy 的同名概念；字段和实现只保留本例需要的部分                                            |
| `BrokerController`                                                                                                             | 名称对应上游 Broker 总体协调类；这里只实现路由、投递和状态管理等核心过程，不复制上游完整服务                               |
| `MessageStore` / `DefaultMessageStore`                                                                                         | 存储接口与磁盘实现；保留日志/索引/检查点职责，不复制完整上游接口                                                |
| `CommitLog`、`ConsumeQueueStore`、`StoreCheckpoint`、`BrokerState`                                                                | JSONL 日志/队列索引与 JSON 检查点；不是 RocketMQ 二进制格式                                        |
| `RpcClient`、`RpcClientImpl`、`ClientManager`、`TopicRouteManager`                                                                | 本例区分远端通信、按地址管理客户端和按 Topic 缓存路由；RpcClientImpl 对应 RpcClientImpl 的网络职责，并负责本例必要的模型转换 |
| `ConsumerConfig`、`ProtocolValueConverter/ClientProtocolConverter/BrokerProtocolConverter`、SDK ClientException 和 ProxyException | 本例配置、简化协议转换、死信诊断和 MQ 异常，不声称与某个上游类一一等价                                            |

### 7.2 核心逻辑的源码入口

| 本地实现                                                                                 | 对照上游方法                                                                                                     | 保留与替换                                                                                                 |
|--------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------|
| `Message.scheduled`、`MessageStore.releaseDueMessages`、`runDelayedMessageReleaseTask` | SDK `MessageBuilderImpl.setDeliveryTimestamp`；Broker `HookUtils.transformTimerMessage`、`TimerMessageStore` | 保留先等待、到期再可消费；用到期扫描和原记录位置代替时间轮及到期重新写入；可选 JSON 保存时间与放行顺序                                                |
| `ClientManager`                                                                      | SDK `PublishingLoadBalancer`、Proxy `RouteActivity.queryAssignment`                                         | 保留候选选择和按地址复用通信；用固定地址查询 Topic 路由替代动态发现，普通接收仍逐个真实队列请求                                                   |
| `BrokerController.group2State`                                                       | Broker `PopMessageProcessor`、`QueueLevelConsumerManager`                                                   | 按消费者组分别检查领取状态和 FIFO 批次；在本例状态上处理竞争领取；磁盘元数据检查点恢复，不实现 RocketMQ 原生二进制检查点                                  |
| `RpcClientImpl`                                                                      | SDK `RpcClientImpl`                                                                                        | 为一个远端地址管理 Channel、Stub、IO 与回调线程；统一 deadline 和错误解释，并完成本例的请求/响应模型转换                                     |
| `GrpcMessagingApplication`                                                           | Proxy `GrpcMessagingApplication`                                                                           | 保留继承生成服务基类、独立线程执行的入口职责；不复制完整代理设施                                                                      |
| `SendMessageProcessor.sendMessage`                                                   | Proxy `SendMessageActivity`、`ProducerProcessor.sendMessage`                                                | 保留分组一致性哈希；普通选择简化为固定队列轮询，不复制端点发现                                                                       |
| `StandardConsumeService`                                                             | SDK `StandardConsumeService.consume`                                                                       | 保留各消息独立提交                                                                                             |
| `FifoConsumeService`                                                                 | SDK `FifoConsumeService.consume/consumeIteratively`                                                        | 保留整批串行与按组完成链；保留 Guava ListenableFuture/SettableFuture 的完成链                                                      |
| `ConsumeService`、`ConsumeTask`                                                       | SDK 同名类的 `consume`、`call`                                                                                  | 保留独立 Callable、消费服务提交和 Guava Future 组织；省略拦截器钩子                                                         |
| `ProcessQueue`                                                                       | SDK `ProcessQueueImpl.onReceiveMessageResult/eraseMessage/eraseFifoMessage`                                | 保留接口与实现、领取缓存、结果处理和本地重试；网络仍经 ClientManager 定位原 Broker                                                  |
| `QueueLevelConsumerManager`                                                          | Broker 同名类 `checkBlock`、`OrderInfo.needBlock`                                                              | 保留未确认有效投递对批次的限制；偏移列表替代位图，省略请求 attemptId 重试协议                                                          |
| `ReceiptHandleManager`                                                               | Proxy `DefaultReceiptHandleManager`、`AckMessageActivity`                                                   | 保留定时续期、累计上限、凭据转换；省略跨 Proxy 同步                                                                         |
| 普通过期与重投                                                                              | Broker `PopMessageProcessor`、`PopReviveService`                                                            | 使用内存期限和扫描替代磁盘检查点与重试 Topic                                                                             |
| `PopMessageProcessor.receiveMessage` 的次数检查                                           | Proxy `PopMessageResultFilterImpl.filterMessage`、`ConsumerProcessor.filterPopResult`                       | 将 Proxy 的过滤与转死信决策合进本例 Broker；NORMAL、DELAY、FIFO 均检查，只有后续领取才触发                                          |
| FIFO 本地重试与最终转死信                                                                      | SDK `ProcessQueueImpl.eraseFifoMessage`、`MessageViewImpl.incrementAndGetDeliveryAttempt`                   | ProcessQueueImpl.eraseFifoMessage 本地递增并经 ConsumeService 重新提交，最终请求才报告 delivery_attempt；Broker 领取次数独立保存 |
| 死信保存及确认                                                                              | Proxy `ProducerProcessor.forwardMessageToDeadLetterQueue`                                                  | 上游 Proxy 在 Broker 写入成功后发起 Ack；本例由 SDK 显式发送保存与确认两次请求，或由 Broker 领取扫描依次执行；均不当成事务                         |

从生产者构造请求开始，依次看客户端选择目标、服务端选择队列，再看领取与处理结果：

- [ProducerImpl：构造发送请求和处理回执](../client/src/main/java/com/xhj/mq/client/java/impl/producer/ProducerImpl.java)
- [PublishingLoadBalancer：客户端选择发送目标](../../../sources/rocketmq-clients/java/client/src/main/java/org/apache/rocketmq/client/java/impl/producer/PublishingLoadBalancer.java)
- [ClientImpl：按 Topic 缓存路由](../client/src/main/java/com/xhj/mq/client/java/impl/ClientImpl.java)
- [ClientManagerImpl：按 Endpoints 管理 RPC 客户端](../client/src/main/java/com/xhj/mq/client/java/impl/ClientManagerImpl.java)
- [RpcClientImpl：创建 Channel 和生成的 Stub](../client/src/main/java/com/xhj/mq/client/java/rpc/RpcClientImpl.java)

- [FIFO 客户端调度](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/FifoConsumeService.java)
- [一次业务任务 ConsumeTask](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/ConsumeTask.java)
- [客户端缓存与结果处理](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/ProcessQueueImpl.java)
- [Broker 顺序批次管理](../broker/src/main/java/com/xhj/mq/broker/consumer/QueueLevelConsumerManager.java)
- [Proxy 最终队列选择](../broker/src/main/java/com/xhj/mq/proxy/grpc/v2/producer/SendMessageActivity.java)
- [Proxy 自动续期](../../../sources/rocketmq/proxy/src/main/java/org/apache/rocketmq/proxy/service/receipt/DefaultReceiptHandleManager.java)
- [Proxy 次数过滤：PopMessageResultFilterImpl](../../../sources/rocketmq/proxy/src/main/java/org/apache/rocketmq/proxy/grpc/v2/consumer/PopMessageResultFilterImpl.java)
- [Proxy 按过滤结果处理：ConsumerProcessor](../../../sources/rocketmq/proxy/src/main/java/org/apache/rocketmq/proxy/processor/ConsumerProcessor.java)
- [Proxy 转死信](../../../sources/rocketmq/proxy/src/main/java/org/apache/rocketmq/proxy/processor/ProducerProcessor.java)

Guava 通过 Gradle 依赖调用，不把库源码或 jar 复制进仓库。

### 7.3 类名对齐不等于所有方法原样复制

核心方法的 Javadoc 同时链接本例实现与固定版本源码。首次阅读先跟本例链路，比较时再打开上游方法；源码关联与编译期类型可见性的配置见[gRPC 与 Java 本地源码导航](03-grpc-usage.md#74-本地源码链接与示例目录)。

| 本例方法或类型                                                  | 与上游的关系                                                | 阅读时怎样理解                                    |
|----------------------------------------------------------|-------------------------------------------------------|--------------------------------------------|
| ProcessQueue / ProcessQueueImpl                          | 保留独立的 ProcessQueue 接口和 ProcessQueueImpl 实现                                      | 消费者本地缓存，不是先进先出容器                           |
| ProcessQueueImpl.receiveMessage / onReceiveMessageResult | 保留上游两个阶段名称，适配当前同步接收                                   | 领取一批、登记缓存与凭据，再交给消费服务                       |
| StandardConsumeService.consume                           | 与上游 `consume` 的独立提交思路对应                               | 各条独立提交，不等待前一条完成                            |
| FifoConsumeService.consumeIteratively                    | 对应上游 `consumeIteratively` 的完成后推进思路                    | 保留上游 ListenableFuture 与 transformAsync 完成链 |
| ConsumeService.consume / ConsumeTask.call                | consume/call 名称与单次业务职责对应上游                                | 独立 Callable 任务只返回一次业务结果，队列处理后续结果           |
| ProcessQueueImpl.eraseMessage / eraseFifoMessage         | 职责对照上游 ProcessQueueImpl.eraseMessage/eraseFifoMessage | 保留上游结果处理归属，FIFO 本地重试通过所属消费者取得消费服务          |
| MessageViewImpl.incrementAndGetDeliveryAttempt           | 对应上游 MessageViewImpl 同名方法                             | 本地视图原地递增，只有一条处理链拥有它，不是 Broker 全局原子计数       |
| ClientManagerImpl.getRpcClientByQueue                    | 本例方法名；涉及路由查询及 ClientManagerImpl.getRpcClient 的职责      | 从队列找到所属地址，再调用 getRpcClient 取得已有客户端；候选节点也复用相同地址查找，不延迟创建连接             |
| ClientManager.getRpcClientsByRoute                       | 本例方法名                                                 | 根据当前 Topic 路由取得候选节点，不是 SDK 原样接口            |
| ClientManagerImpl.executeOnAllRpcClients                 | 本例错误汇总循环，没有上游同名方法                                     | 为登记、心跳与关闭复用逐个执行的机制                         |
| RpcClientImpl.sendMessage 等协议方法                          | 与上游同属 FutureStub/RPC 资源层                              | 原样返回协议 Future，不转换业务模型或重发                   |
| ReceiptHandleManager                                     | 适配 Proxy 的 DefaultReceiptHandleManager 职责             | 续期职责移到本客户端执行，没有额外 Proxy 进程                 |

`client.apis.consumer` 放 PushConsumer、MessageListener，`client.java.impl.consumer` 放 PushConsumerImpl、ProcessQueue/ProcessQueueImpl、两种消费服务与 ConsumeTask；对应上游 API 和 Java 实现的核心职责包。ProcessQueueImpl 与上游一样持有所属消费者，取得消费服务、调度器和异步结果请求接口；不为每个缓存另建线程。MessageView 在 common 中表达共享领取内容，SDK MessageViewImpl 另外持有真实业务异常与本地重试次数；Broker 保存/运行状态分别放在其 `model.store`、`model.consumer`。本例仍有固定路由、同步应用 API 等待 RPC Future 和客户端凭据续期等适配，不据此宣称整个 SDK 或 Proxy 都已原样实现。

直接从 [ClientManager](../client/src/main/java/com/xhj/mq/client/java/impl/ClientManagerImpl.java)、[PushConsumerImpl](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/PushConsumerImpl.java)、[ProcessQueue](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/ProcessQueue.java) 、[ConsumeService](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/ConsumeService.java)、[ConsumeTask](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/ConsumeTask.java)的 JavaDoc 进入对应上游方法。读链路时先跟模块内链接理解输入与输出，再用源码对照链接检查保留了哪些机制、简化了哪些部分。

方法命名按实际边界判断：`ForwardMessageToDeadLetterQueue` RPC 名称与上游对齐；`SendMessageProcessor.forwardMessageToDeadLetterQueue` 只保存、不确认，`PushConsumerImpl.forwardMessageToDeadLetterQueue` 在当前通信边界显式组合保存与确认两步，因此不强行改成一个上游同名方法。服务端检查与 FIFO SDK 本地次数的区别见[死信处理与 RocketMQ 的对应关系](02-message-delivery.md#64-与-rocketmq-的对应关系和简化边界)。要观察这条链实际改了哪些内容，继续看[死信 JSON 变化](05-disk-storage.md#46-死信怎样保存在-broker-和-json-中)与[延迟消息的保存和领取](05-disk-storage.md#47-延迟消息怎样保存到期和被领取)。

## 8. 从核心类回看设计目的

- `MessageStore` 管理的 BrokerState 同时保存消息和各组进度；BrokerController 协调修改，并建立引用同一进度的运行状态。消费者未完成确认时，Broker 仍有依据决定何时允许同组消费者再次领取原消息。
- `ProcessQueue` 限制已经交给客户端但尚未结束的工作量；`ConsumeService` 提交单次业务，`ConsumeTask.call` 返回业务结果；`ProcessQueueImpl` 处理确认、重试与释放，FIFO 等待它返回的结果处理 Future。缓存容量、业务执行和结果处理因此可以分别理解。
- `ReceiptHandleManager` 跟踪“原凭据对应的当前凭据”，让业务监听器不用操心续期；Broker 独立校验，客户端自己认为有效还不够。
- `QueueLevelConsumerManager` 限制服务端 FIFO 批次，`FifoConsumeService` 限制客户端执行先后；只保证一侧顺序还不够。
- `TopicRouteManager` 按 Topic 管理路由，`ClientManager` 按地址复用通信客户端；消费者选择 Topic，不把 Topic 变成网络连接身份。
- `RpcClientImpl` 与 `GrpcMessagingApplication` 负责跨进程传递请求和结果，不能把两边的锁、时钟或 Java 对象当作共享数据。

沿测试阅读时，可以按下面的顺序逐个检查输入、状态与输出：

```text
Producer.send → ProducerImpl.send0：应用交出带 Topic 的 Message
  → 读取 Topic 路由，按消息类型选择目标地址
    → TopicRouteManager：首次查询 GetConfig，随后读取 TopicRouteData 缓存
  → RpcClientImpl.sendMessage：复用 Channel/FutureStub，返回本次协议 Future
  → GrpcMessagingApplication → DefaultGrpcMessagingActivity → SendMessageActivity
  → SendMessageProcessor：保存正文与初始状态
  → DefaultMessageStore：CommitLog 正文 / ConsumeQueue 位置 / StoreCheckpoint 进度
  → 响应 Status + receipt；ProducerImpl 先查状态，再返回 SendReceipt

PushConsumerImpl：接收线程开始领取
  → ProcessQueueImpl.receiveMessage / cacheMessages：按缓存余量接收，保存 MessageView，登记凭据
  → ConsumeService.consume：编排批次、创建并提交单次 Callable
  → ConsumeTask.call：应用通过 MessageListener 处理 hello 并同步返回 SUCCESS
  → ProcessQueueImpl.eraseMessage / eraseFifoMessage：解释结果并发起后续请求
  → PushConsumerImpl.ackMessage：在工作线程取得当前凭据
  → ClientManager.acknowledge：由凭据中的队列身份定位地址，再通过通信客户端发送确认
  → AckMessageProcessor.ackMessage：校验并修改服务端状态
  → ProcessQueueImpl.evictCache：移除缓存与续期登记；FIFO 的结果处理 Future 随后结束
```

网络调用的服务端方法可从 [GrpcMessagingApplication](../broker/src/main/java/com/xhj/mq/proxy/grpc/v2/GrpcMessagingApplication.java) 跟进；业务与确认的调用链可从 [testSendReceiveConsumeAndAcknowledge](../example/src/test/java/com/xhj/mq/client/java/impl/consumer/TestMessageConsumption.java) 的 JavaDoc 跟进。完整网络案例位于 [TestGrpcMessaging](../example/src/test/java/com/xhj/mq/client/java/rpc/TestGrpcMessaging.java)。
