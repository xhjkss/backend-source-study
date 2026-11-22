# 01 数据同步总览：架构、处理链路与一致性

本章介绍 data-sync 的同步目标、一致性模型与公共架构，再按照源事务、变化采集、MQ 发布、消息消费和索引提交的顺序展开实现。第 02、03 章分别说明文章与商城案例，第 04 章集中解释 Lucene 公共 API。

## 1. 同步目标与数据模型

| 案例 | 源业务数据              | 目标文档                           | 最终要观察的结果                      |
|----|--------------------|--------------------------------|-------------------------------|
| 文章 | 一张 article 表       | 一篇已发布文章对应一份 ArticleDocument    | 修改标题更新搜索结果；下架或删除后不能命中         |
| 商城 | 商家、款式、SKU、仓库、库存五张表 | 一个可搜索 SKU 对应一份 ProductDocument | 关联名称、价格和可售库存随源变化更新；下架或删除后不能命中 |

源数据库保存业务状态，目标索引保存便于检索的数据。业务线程只修改源数据库；Canal 捕获已提交变化，MQ 传递事件，目标消费者更新索引。数据库提交完成不等于搜索已经更新。

```text
application：业务 Service → DAO → H2 行与同事务变化日志
    → mini-canal：采集、解析、缓冲与发布
    → mini-rocketmq：保存消息、领取与 SDK 消费调度
    → sync：业务适配器筛选事件 → 搜索接口 apply → Lucene 转换/关联并提交
    → SDK 向 Broker 确认消费；查询方独立读取已提交索引
```

CDC 是 Change Data Capture，即捕获数据变化。这里的 MQ 生产者属于 Canal 发布侧，不是 ArticleService/MallService。源业务提交后不再另外发送一条 id 通知，否则会形成另一套变化来源。

同步链路使用三类数据模型，具体字段在各案例中展开：

- Entity：源业务表的 Java 模型。
- Dml：已经发生的一次行变化，包含操作类型及当时的行值。
- Document：目标搜索需要的数据，不等于源表的完整行，也不等于 Lucene 内部 Document。

### 1.1 异步同步与最终一致性

**本例以最终一致性为目标：源数据库暂时停止修改，且相关变化全部正确应用并提交后，索引中的业务数据应与源库的对应状态一致。** 这里比较的是搜索文档所表达的业务结果，例如标题、商家名、价格与可售状态，而不是要求源表和索引具有相同的字段或存储结构。

源数据库和 Lucene 分别提交，二者之间通过异步采集和消息消费衔接。因此，源事务提交只表示源数据已生效；在采集、发送或消费尚未完成时，搜索结果仍可能是旧值。读者需要区分以下保证：

| 一致性层次   | 当前实现的含义                                                       | 与其他层次的区别                          |
|---------|---------------------------------------------------------------|-----------------------------------|
| 源事务原子性  | H2 业务行和 Trigger 日志在同一事务中提交或回滚                                 | 不会把 MQ 与 Lucene 纳入源事务             |
| 行变化顺序   | 正常 FIFO 链路按源表主键保持同一记录的处理顺序                                    | 不表示不同表、不同记录具有全局处理顺序               |
| 目标提交可见性 | 查询中新打开的目录 Reader 读取已提交索引；商品 apply 将本次关联行修改和商品重建交给同一 Writer 提交 | 一次目标 commit 不等于一个完整源事务            |
| 最终一致性目标 | 相关变化正确处理完毕后，目标业务结果逐步收敛到源状态                                    | 不要求源库与索引在每个时刻都相同，也不提供源事务的跨系统原子可见性 |

以一个同时修改商家名和 SKU 价格的源事务为例，假设修改前为 `A、100`，修改后为 `B、120`。这是说明可见性边界的独立示例：

| 阶段                  | 源数据库状态 | 搜索索引可能呈现的状态 |
|---------------------|--------|-------------|
| 源事务提交前              | A、100  | A、100       |
| 源事务提交后，消费者尚未处理      | B、120  | A、100       |
| 消费者先应用价格变化          | B、120  | A、120       |
| 消费者再应用商家改名并重建相关 SKU | B、120  | B、120       |

如果先处理商家变化，目标也可能经历 `A、100 → B、100 → B、120`。两条事件分开消费时，目标可以出现源事务提交前后都没有完整呈现过的字段组合；这属于本例允许的中间状态。最终结果的判定应在相关事件处理完成后进行，而不是以 JDBC 提交完成作为索引已经同步的依据。

### 1.2 收敛条件与实现边界

上述最终一致性目标依赖以下条件：

1. **变化完整。** 已提交且属于同步范围的源变化能够进入采集、MQ 和目标处理链路，没有遗漏。
2. **单行顺序有效。** 同一源记录的变化按正常顺序应用，没有未受控制的旧事件晚到并覆盖新状态。
3. **目标处理最终成功。** 适配器按业务规则重算受影响文档并完成提交，消息没有永久滞留在失败或死信状态。
4. **存储状态有效。** 比较使用的源数据和目标关联数据仍然可用；数据丢失时需要补偿或重建，当前案例没有完整的灾难恢复协议。

本例演示这些条件下的正常同步、一次消费失败后的恢复，以及使用原索引继续消费。已有重试可以处理部分短暂失败，但不等于对任意故障自动保证一致：遗漏消息需要补采或重建，永久消费失败需要处理死信或修复后重放，过期事件覆盖需要版本控制或受控重放等额外机制。当前没有实现这些完整机制。

源事务的完整原子可见性、同一 SKU 全部关联事件的统一排序、不同 SKU 的独立并行处理，是不同的设计目标，不能从“使用 FIFO”或“消费者有多个工作线程”直接推导。第 5 节说明当前分组和执行粒度，第 7 节说明各类提交与失败处理的边界。

## 2. 模块职责与类关系

| 所在位置                      | 主要对象                                                      | 职责                     |
|---------------------------|-----------------------------------------------------------|------------------------|
| data-sync/application     | 文章与商城的 Entity、按表 DAO、ArticleService/MallService           | 业务状态、SQL 读写、源事务与文章离线读取 |
| mini-canal/example，安装到 H2 | H2RowChangeTrigger、canal_change_log                       | 为本例提供可采集的同事务日志         |
| mini-canal 内核             | Parser、Sink、Store、Meta、Instance、Server、MQStarter          | 采集、解析、缓冲、批次管理及发布       |
| mini-rocketmq             | Broker、Producer、PushConsumer                              | 消息保存、真实网络通信、消费调度、确认与重试 |
| mini-canal/client-adapter | AdapterProcessor、OuterAdapter                             | 解码事件并调用具体目标适配器         |
| data-sync/sync            | ArticleAdapter/ProductAdapter、各自 Document、搜索端口与 Lucene 实现 | 事件筛选、文档转换、索引写入及查询      |

`data-sync` 本身只是目录和学习入口，不是额外的运行角色，也不新增 Java 公共模块。

两个案例均使用下列四类目标角色：

| 职责       | 文章                                 | 商城                                 |
|----------|------------------------------------|------------------------------------|
| 目标数据     | ArticleDocument                    | ProductDocument                    |
| Canal 回调 | ArticleAdapter                     | ProductAdapter                     |
| 搜索/写入接口  | ArticleDocumentSearchService       | ProductDocumentSearchService       |
| 实际索引实现   | LuceneArticleDocumentSearchService | LuceneProductDocumentSearchService |

两侧均为 Adapter → 搜索接口.apply(Dml) → Lucene 实现。商品实现承担多表关联，关联行与最终文档都保存在 Lucene；文章实现直接转换单行数据。

### 2.1 编译依赖与运行链路

生产依赖：

```text
application → JDBC 与模型注解
sync → mini-canal:client-adapter、Lucene
```

**sync 的生产代码不依赖 application。** 变化通过 Dml 协议交接，目标不需要源端 Entity/DAO/Service 的 Java 类型。

端到端测试同时引入 application、H2 模拟设施、Canal 启动组件和 Broker，以便在同一环境组装两端；这些组装依赖限定在测试范围。

## 3. H2 采集前提与源事务边界

H2 没有提供本例可直接接入的 MySQL binlog 订阅接口；`MODE=MySQL` 也不会产生 binlog。因此沿用 mini-canal 的输入模拟：

1. 为当前案例建业务表：文章使用 article，商城使用五张关联业务表。
2. 建 `canal_change_log(id, body)`，body 保存 Dml JSON。
3. 在需要采集的每张业务表上安装 AFTER INSERT、UPDATE、DELETE 行级 Trigger。
4. Trigger 使用业务 SQL 的同一连接写日志，不自行提交。

**一条业务修改与相应日志在同一 H2 事务中提交或回滚。** 采集连接使用 READ_COMMITTED，只读取已提交日志；Trigger 刚运行并不表示另一个连接已经能读到日志。

这张表不是 H2 原生恢复日志，也不是 MySQL binlog 格式。它是当前实验的数据库侧前提，不是 Canal 内核。JSON 编解码用于保存模拟日志和 MQ 正文，不是 H2 数据库访问所要求的协议。

详细事务机制、行日志数量与采集方式见 [Canal 第 02 章](../../mini-canal/study-docs/02-row-change-and-transaction.md)。

### 3.1 业务连接与事务所有权

文章的一次 DAO 写入是一条自动提交 SQL；商城多表操作由 MallService 将同一 Connection 交给各表 DAO，再统一提交或回滚。独立采集连接不会提交源业务事务。具体业务入口分别见第 02、03 章。

### 3.2 源事务与跨系统可见性

同事务 Trigger 保证源行和日志不会一个提交、另一个回滚；但还不能推出同一个源事务修改多行时，目标也一起可见。

当前 H2 模拟输出行事件，没有提供完整的事务分组提交协议。Canal 领取批次、MQ 消费批次和 Lucene commit 都不能直接当成源事务。这些动作的成功含义在本章第 7 节逐个区分。

## 4. 基于事件行值的同步策略

| 思路          | 事件职责         | 消费者读取的数据   |
|-------------|--------------|------------|
| 本例采用：按变化行同步 | 携带本次变化的操作与数据 | 本条 Dml 的行值 |
| 主键通知后回查     | 提醒某个主键发生了变化  | 消费时源库的当前行  |

后者可以用于当前状态收敛，但可能跳过历史值：处理标题 A 的通知时，源库已经改为 B，消费者直接读到 B。它不代表未提交读，却不再是应用事件 A 的行值。

文章直接使用本条行值；商城先把事件行写成 Lucene 关联行文档，再读取索引中的相关行组合，不把这些行误称为源库同一时刻的事务快照。

本例采用第一种策略，增量消费者不持有源数据库查询入口；因此，按事件值覆盖目标时，需要保留同一源记录的变化顺序。离线全量仍需读取源数据，但这是单独的初始化步骤，不能据此让增量链重新依赖源 DAO。

## 5. 增量同步的完整处理链路

同步链路包含两个职责不同的缓冲位置：**Canal EventStore 保存采集后的源事件；MQ Broker 保存已经发送到 MQ 的消息。** EventStore 不会自己把事件推给 MQ，Broker 也不会访问 Canal 的 Store；两者由 `CanalMQStarter` 的发布线程连接。目标索引消费者只从 MQ SDK 接收消息，不调用 Canal 的领取批次接口。

```mermaid
sequenceDiagram
    participant Business as 业务线程
    participant Database as H2 与 Trigger
    participant Capture as Canal 采集线程
    participant Buffer as Canal Server 与 EventStore
    participant Publisher as Canal 发布线程
    participant Broker as MQ Broker
    participant Consumer as MQ SDK 拉取与消费线程
    participant Adapter as AdapterProcessor 与业务适配器
    participant Index as Lucene 索引服务
    Business->>Database: SQL 修改业务行，Trigger 同事务写日志，业务方提交
    Capture->>Database: H2Connection.dump 查询已提交日志
    Database-->>Capture: 返回日志 id 与 body
    Capture->>Buffer: 解析 Entry，经 Sink 调用 Store.put
    Publisher->>Buffer: Server.getWithoutAck，经 Store.tryGet 取得批次
    Buffer-->>Publisher: 返回 Canal Message：批次号与 Entry 列表
    Publisher->>Broker: 连接器经 Producer 和 gRPC 请求保存 Dml 正文
    Broker->>Broker: 保存 MQ 消息及 Broker 状态
    par 发布线程取得保存回执后确认源批次
        Broker-->>Publisher: 返回 MQ 保存结果
        Publisher->>Buffer: callback.commit 调用 Server.ack
    and 消费者独立领取并更新索引
        Consumer->>Broker: SDK 请求领取可消费消息
        Broker-->>Consumer: 返回 MessageView 所需数据与消费凭据
        Consumer->>Adapter: 调用 consume，解码 Dml，再调用 sync
        Adapter->>Index: apply：保存或删除文档，再 commit
        Index-->>Adapter: 索引提交成功
        Adapter-->>Consumer: AdapterProcessor 返回 SUCCESS
        Consumer->>Broker: SDK 使用本次凭据请求确认消费
    end
```

图中 `par` 表示两段没有固定的完成先后，不表示发布器专门创建了两个线程。Broker 保存消息后，发布端等待发送结果，消费端独立领取消息；很快的消费者可能在发布端完成源 ACK 前就完成索引更新。

以下按“启动入口 → 后台执行 → 数据交接”的顺序说明实际调用链。每个阶段同时列出执行线程、交接对象及源码入口。

### 5.1 采集组件初始化与线程启动

**创建 `H2EventParser` 只是选择输入实现；调用 `CanalController.start()` 才沿实例启动链创建采集线程。** 两个案例分别在 [TestArticleSynchronization](../sync/src/test/java/com/xhj/datasync/sync/TestArticleSynchronization.java) 和 [TestProductSynchronization](../sync/src/test/java/com/xhj/datasync/sync/TestProductSynchronization.java) 中组装、启动这些对象。

```text
测试组装方调用 CanalController.start()
  → CanalServerWithEmbedded.start(destination)
  → 找到该 destination 的 CanalInstance，调用 start()
  → AbstractCanalInstance.start()：依次准备 Meta、Store、Sink，最后启动 Parser
  → AbstractEventParser.start()
  → 创建 canal-parser-<destination> 线程，执行 AbstractEventParser.run()
```

依次点击：[CanalController.start](../../mini-canal/deployer/src/main/java/com/xhj/canal/deployer/CanalController.java) → [CanalServerWithEmbedded.start](../../mini-canal/server/src/main/java/com/xhj/canal/server/embedded/CanalServerWithEmbedded.java) → [AbstractCanalInstance.start](../../mini-canal/instance/core/src/main/java/com/xhj/canal/instance/core/AbstractCanalInstance.java) → [AbstractEventParser.start/run](../../mini-canal/parse/src/main/java/com/xhj/canal/parse/inbound/AbstractEventParser.java)。

`CanalServerWithEmbedded` 在当前模式下是进程内服务对象，不是另一台 Canal 网络服务器；`destination` 标识它管理的某个采集实例。商城的五张表共用本实例的日志输入和采集线程，不是每张表各创建一个 Parser。

### 5.2 日志轮询、解析与事件缓冲

**反复查询的循环在 `H2Connection.dump()`；采集线程在同一条调用栈中解析并把结果写入 EventStore。**

```text
采集线程执行 AbstractEventParser.run()
  → buildParser() 得到 H2LogParser
  → buildErosaConnection() 得到 H2Connection
  → H2Connection.connect()：使用独立的 READ_COMMITTED 连接
  → H2Connection.dump(sinkFunction)：循环查询 canal_change_log
    → 每条尚未成功采集的日志构造成 H2LogEvent(id, body)
    → 调用 sinkFunction.sink(h2LogEvent)，回到 run() 提供的回调
      → H2LogParser.parse(h2LogEvent)：解释 JSON，生成 CanalEntry.Entry
      → EntryEventSink.sink(entryList, destination)：包装为 Event
      → MemoryEventStoreWithBuffer.put(eventList)：写入内存缓冲
    → sink 成功后，把该日志 id 加入 parsedLogIdSet
    → 本轮扫描结束后等待轮询间隔，再查询
```

对应代码：[H2Connection.dump](../../mini-canal/example/src/main/java/com/xhj/canal/parse/inbound/h2/H2Connection.java)、[H2LogParser.parse](../../mini-canal/example/src/main/java/com/xhj/canal/parse/inbound/h2/H2LogParser.java)、[EntryEventSink.sink](../../mini-canal/sink/src/main/java/com/xhj/canal/sink/entry/EntryEventSink.java)、[MemoryEventStoreWithBuffer.put](../../mini-canal/store/src/main/java/com/xhj/canal/store/memory/MemoryEventStoreWithBuffer.java)。

这里的 `sinkFunction` 是普通同步回调，不会因为写成 lambda 就自动另开线程。查询、解析、Sink 和 Store.put 都由当前采集线程推进；缓冲满时，这个线程会在 put 中等待容量。

`dump()` 查询的是当前连接可见的日志集合，SQL 按 id 排列，再跳过 `parsedLogIdSet` 中的精确编号；它不是 `WHERE id > lastId`。先分配小 id 的事务可能晚提交，使用最大 id 作为过滤条件会漏掉这类记录。集合只说明日志已进入采集缓冲，**不说明 MQ 已保存，更不说明 Lucene 已更新**。具体事务例子见 [Canal 第 02 章](../../mini-canal/study-docs/02-row-change-and-transaction.md)。

`AbstractEventParser.run()` 外层还有连接生命周期循环，负责连接退出或异常后的重新建立；日常日志轮询已经在 `dump()` 内进行，不是每采一行都重新启动 Parser。

### 5.3 源批次领取与 MQ 发布

**`CanalMQStarter` 就是“从 Canal 领取源批次，再调用 MQ 生产者”的中间发布器。它不是目标索引消费者。**

在这一段中，三个对象各有明确职责：

- EventStore 保存事件及写入、领取、确认边界。
- Meta 保存源订阅、游标及尚未确认的批次范围。
- Server 提供领取、确认、回退入口，把 Meta 与 EventStore 的操作协调起来。

[CanalMQStarter.start](../../mini-canal/server/src/main/java/com/xhj/canal/server/CanalMQStarter.java) 先向已启动的 Canal Server 订阅 `ClientIdentity`，再创建名为 `canal-mq-publisher` 的发布线程。该线程执行的循环是：

```text
CanalMQStarter.run()
  → canalServer.getWithoutAck(clientIdentity, batchSize)
    → 找到订阅所属的 CanalInstance
    → Meta 确定当前读取位置
    → eventStore.tryGet(startPosition, batchSize)
    → 非空时，Meta 为这份范围登记批次号
    → 返回 Canal 协议 Message(batchId, entryList)
  → 空批次（id 为 -1）：等待轮询间隔，下一轮再读取
  → 非空批次：canalMQProducer.send(message, callback)
    → 连接器把各条行变化转换成 Dml，逐条调用 MQ Producer.send
    → 整批全部取得 MQ 保存回执后，callback.commit()
      → canalServer.ack(clientIdentity, batchId)
      → Meta 移除该批次、更新源游标；Store.ack 推进确认边界并释放容量
```

两端方法分别在 [CanalServerWithEmbedded.getWithoutAck/ack](../../mini-canal/server/src/main/java/com/xhj/canal/server/embedded/CanalServerWithEmbedded.java) 和 [CanalRocketMQProducer.send](../../mini-canal/connector/rocketmq-connector/src/main/java/com/xhj/canal/connector/rocketmq/producer/CanalRocketMQProducer.java)。源批次号和三个 Store 序号的细节见 [Canal 第 03 章](../../mini-canal/study-docs/03-batch-and-acknowledgment.md)。

`getWithoutAck` 是“领取但还不确认”：`tryGet` 推进读取位置；**真正释放缓冲容量要等源 ACK 推进确认位置**。如果发送或源确认失败，发布侧回退尚未确认的领取状态，之后重读 Store 中的事件并重新发送；不会让业务方重新执行原来的 SQL，也不是重新触发 H2 Trigger。

源 ACK 只管理 Canal 的消费位置和缓冲容量，不会删除 `canal_change_log` 中的原始日志，也不会回到源库修改业务行。

连接器在发布线程中同步等待每次 `Producer.send` 的保存结果，整批完成后才调用源确认回调。批次中先发送的消息已经可能被 MQ 消费者领取，不必等最后一条发送完，也不必等整个源批次 ACK。

### 5.4 MQ 生产者调用与 Broker 持久化

**`CanalRocketMQProducer` 通过 mini-rocketmq SDK，经真实 TCP/gRPC 请求 Broker 保存消息。** Adapter 的调用发生在后续 MQ 消费阶段。

```text
CanalRocketMQProducer.send(Canal Message, callback)
  → MessageUtil.parse4Dml(message)：Entry → 按行 Dml
  → DmlCodec.encode(dml)：JSON 字符串 → UTF-8 字节
  → 创建 MQ Message(topic, body, messageGroup)
  → ProducerImpl.send / send0：选路，构造 SendMessageRequest
  → RpcClientImpl.sendMessage：调用 gRPC 生成的 stub
  → TCP/gRPC
  → GrpcMessagingApplication.sendMessage
  → SendMessageActivity.sendMessage
  → SendMessageProcessor.sendMessage：追加消息并保存 Broker 状态
  → 返回 SendReceipt，反向经过 RPC/SDK 回到连接器
```

代码入口：[MessageUtil.parse4Dml](../../mini-canal/common/src/main/java/com/xhj/canal/client/adapter/support/MessageUtil.java)、[DmlCodec](../../mini-canal/common/src/main/java/com/xhj/canal/client/adapter/support/DmlCodec.java)、[ProducerImpl](../../mini-rocketmq/client/src/main/java/com/xhj/mq/client/java/impl/producer/ProducerImpl.java)、[RpcClientImpl](../../mini-rocketmq/client/src/main/java/com/xhj/mq/client/java/rpc/RpcClientImpl.java)、[GrpcMessagingApplication](../../mini-rocketmq/broker/src/main/java/com/xhj/mq/proxy/grpc/v2/GrpcMessagingApplication.java)、[SendMessageActivity](../../mini-rocketmq/broker/src/main/java/com/xhj/mq/proxy/grpc/v2/producer/SendMessageActivity.java)、[SendMessageProcessor](../../mini-rocketmq/broker/src/main/java/com/xhj/mq/broker/processor/SendMessageProcessor.java)。

Broker 保存的是通用 MQ 消息：Topic、消息编号、队列位置、正文等。Broker 不需要知道 `article`、SKU 或 `Dml` 的字段，也不会替业务代码关联多张表。

文章使用 Topic `article-changes` 和消费组 `article-search`；商城使用 Topic `mall-changes` 和消费组 `mall-search`。连接器根据 schema、表名和主键生成每条消息的 `messageGroup`，供 FIFO 保持同一行业务变化的组内顺序；它不是消费组，也不表示多张表的事务边界。具体编码规则见 [Canal 第 04 章](../../mini-canal/study-docs/04-mq-and-adapter.md)。

Dml JSON 是 **MQ 消息正文的应用格式**；gRPC 生成代码负责 **MQ RPC 请求/响应的网络格式**。这两层编码分别处理应用正文和 RPC 外层协议。接收端还需解释正文，才能知道发生了哪张表的什么变化。

### 5.5 SDK 消费调度、业务回调与消费确认

**`PushConsumerImpl` 从 Broker 领取消息；`AdapterProcessor` 是注册给 SDK 的业务回调；SDK 在回调成功后负责向 Broker 确认消费。**

```text
PushConsumerImpl.start()
  → SDK 启动接收循环 runReceiveEventLoop
  → 对 ProcessQueue 请求 receiveMessage，经 RpcClientImpl 到 Broker
  → SDK 接收 MessageView 列表，加入客户端待处理缓存
  → FifoConsumeService.consume / consumeIteratively：安排顺序消费
  → ConsumeService.consume：把 ConsumeTask 交给消费工作池
  → 工作线程执行 ConsumeTask.call()
    → MessageListener.consume(messageView)
    → 当前监听器是 AdapterProcessor.consume(messageView)
      → 解码 JSON 为 Dml
      → writeOut(dmlList) → ArticleAdapter.sync 或 ProductAdapter.sync
      → 搜索接口 apply(dml) → 对应 Lucene 实现 → commit
      → 正常返回 ConsumeResult.SUCCESS
  → ProcessQueueImpl.eraseFifoMessage 处理本次业务结果
    → 成功时走 ackMessage → PushConsumerImpl.ackMessage → Broker
    → 确认成功后释放该消息的 SDK 缓存，再推进这条顺序消费链
```

先看 [PushConsumerImpl](../../mini-rocketmq/client/src/main/java/com/xhj/mq/client/java/impl/consumer/PushConsumerImpl.java)、[FifoConsumeService](../../mini-rocketmq/client/src/main/java/com/xhj/mq/client/java/impl/consumer/FifoConsumeService.java)、[ConsumeTask.call](../../mini-rocketmq/client/src/main/java/com/xhj/mq/client/java/impl/consumer/ConsumeTask.java)，再进入 [AdapterProcessor.consume/writeOut](../../mini-canal/client-adapter/src/main/java/com/xhj/canal/adapter/launcher/loader/AdapterProcessor.java) 和 [ProcessQueueImpl.eraseFifoMessage](../../mini-rocketmq/client/src/main/java/com/xhj/mq/client/java/impl/consumer/ProcessQueueImpl.java)。

应用传给 `PushConsumerImpl` 的不是一个由应用管理完成状态的 Future，而是实现 `MessageListener` 的 `AdapterProcessor`。SDK 自己创建任务和完成信号、处理线程调度；`OuterAdapter.sync` 按同步方法编写，成功就返回，失败就抛出异常。应用适配器不调用源 ACK，也不自己写 MQ ACK 循环。

文章目标链：[ArticleAdapter.sync](../sync/src/main/java/com/xhj/datasync/sync/adapter/ArticleAdapter.java) → [LuceneArticleDocumentSearchService.apply](../sync/src/main/java/com/xhj/datasync/sync/lucene/LuceneArticleDocumentSearchService.java)。商城目标链：[ProductAdapter.sync](../sync/src/main/java/com/xhj/datasync/sync/adapter/ProductAdapter.java) → [LuceneProductDocumentSearchService.apply](../sync/src/main/java/com/xhj/datasync/sync/lucene/LuceneProductDocumentSearchService.java)。

业务回调抛异常时，`ConsumeTask` 报告失败，FIFO SDK 根据现有策略安排本地再次执行业务回调，达到上限后进入死信处理；不是每次索引异常都要求 Canal 重新发送。MQ ACK 自身失败则进入 SDK 的确认处理路径；若 Broker 没有记录成功确认，后续仍可能再次领取并执行目标操作。两者的重试对象不同，详见本章第 7 节及 [Canal 第 04 章](../../mini-canal/study-docs/04-mq-and-adapter.md)。

### 5.6 FIFO 分组粒度与并发边界

**当前按源表的一行分组，不是全部变化共用一组，也不是按最终商品文档分组。** 连接器不知道文章检索或商城关联规则，但 Dml 已经提供 schema、表名、主键列名及行值，所以它能够识别“这是哪张表的哪一行”。

[CanalRocketMQProducer.getMessageGroup](../../mini-canal/connector/rocketmq-connector/src/main/java/com/xhj/canal/connector/rocketmq/producer/CanalRocketMQProducer.java) 的分组依据是：

```text
schema + 表名 + 按 pkNames 顺序排列的每个主键列名及其值
```

实际字符串使用长度前缀编码；上式只表达组成部分，不是原样拼接代码。它不使用 H2 日志编号、Canal 批次号或 MQ messageId 分组。于是，同一行先 INSERT、再 UPDATE、再 DELETE，虽然是三次变化、三条日志和三条正常发送的 MQ 消息，它们仍使用相同的 messageGroup。

要分清三件事：

| 概念            | 语义                          | 语义边界                      |
|---------------|-----------------------------|---------------------------|
| messageGroup  | 一组需要保持处理先后关系的消息             | 不是每组各创建一条物理队列             |
| MessageQueue  | Broker 为 Topic 创建的实际存储/领取队列 | 不要求不同消息组各占一条队列            |
| consumerGroup | 一批消费者共享的消费进度身份              | 不会因为一个消费组就只能有一个消息组或一个工作线程 |

[SendMessageProcessor](../../mini-rocketmq/broker/src/main/java/com/xhj/mq/broker/processor/SendMessageProcessor.java) 按 messageGroup 哈希选择 Topic 内的队列。**同一消息组映射到同一队列，不同消息组也可能映射到同一队列。** 当前两个案例都没有覆盖 [TopicConfig](../../mini-rocketmq/broker/src/main/java/com/xhj/mq/config/TopicConfig.java) 的默认队列数，因此各自的 Topic 在当前 Broker 中只有一条队列；这不妨碍一条队列中的消息保留不同 messageGroup。

消费端也读取这个分组字段，并非仅生产端填了一个无效字段。两个案例都显式配置 `consumeWorkerThreadCount(2)` 和 `fifoConsumeAccelerator(true)`。[FifoConsumeService.consume](../../mini-rocketmq/client/src/main/java/com/xhj/mq/client/java/impl/consumer/FifoConsumeService.java) 会把同一个领取批次按 messageGroup 分开：

```text
领取批次原顺序：[文章1的变化A，文章2的变化A，文章1的变化B]

按消息组组织后：
文章1组：[变化A → 业务处理及消费确认完成 → 变化B]
文章2组：[变化A]

两组可以共用工作池中的不同线程推进；组内不会同时执行A和B。
```

这个例子用于说明调度规则，不要求每次轮询恰好取得这三条消息。同一组也没有专属线程，它的顺序由前一条处理及确认完成后再推进下一条来保证。

**不同组具有并发调度的条件，不代表整条链对每个业务 id 都完全独立：**

- 当前发布器只有一条发布线程，并逐条等待 Producer.send 的保存结果；不是每个消息组各有一个发送线程。
- SDK 分组加速只作用于本次领取批次。若当前批次只有一条消息，就没有多组可并行；两条工作线程也不代表必然同时处理两条消息。
- Broker 仍以“消费组＋物理队列”限制在途 FIFO 批次。该队列上一批还有有效的未完成领取时，不放行新批次；某组长时间重试，可能连带推迟同队列下一批其他组的消息，见 [PopMessageProcessor](../../mini-rocketmq/broker/src/main/java/com/xhj/mq/broker/processor/PopMessageProcessor.java)。
- 商城的 `LuceneProductDocumentSearchService.apply` 保护完整的关联行更新和 SKU 重建，当前是整个方法串行执行。SDK 即使把不同组交给两个线程，两个线程也不能同时进入这段商品索引更新。

因此，文章的一行就是一篇目标文章，按行分组与按文章 id 分组吻合；商城的一篇 SKU 文档来自多张表，按各表主键分组不等于“同一 SKU 的全部关联变化都属于一组”。文章的具体分组例子见[第 02 章](02-article-synchronization.md)，商城关联边界见[第 03 章](03-mall-synchronization.md)。

### 5.7 跨阶段数据类型与数量关系

| 所在阶段         | 具体数据                                       | 数据职责                           |
|--------------|--------------------------------------------|--------------------------------|
| H2 日志表       | `canal_change_log(id, body)`               | 保存一次已发生的行变化；body 是 Dml JSON    |
| 数据库输入适配      | `H2LogEvent`                               | 将日志 id 与正文交给 Parser            |
| Canal 协议     | `CanalEntry.Entry`，内部为 `RowChange/RowData` | 把行变化交给 Canal 骨架处理              |
| Canal 缓冲     | `Event`                                    | 包装 Entry，供 EventStore 按位置保存与领取 |
| Canal 发布领取结果 | `com.alibaba.otter.canal.protocol.Message` | 一份批次号加 Entry 列表；不是 MQ 消息       |
| MQ 发送输入      | `com.xhj.mq.model.message.Message`         | Topic、JSON 正文字节、messageGroup   |
| gRPC 请求      | 生成的 `SendMessageRequest`                   | 让远程 Broker 执行保存请求              |
| MQ 消费输入      | `MessageView`                              | 正文与本次消费所需的消息编号、凭据等信息           |
| 目标事件         | 消费端重新解码得到的 `Dml`                           | 告诉 Adapter 哪张表、什么操作、当时什么行值     |
| 目标业务文档       | `ArticleDocument` / `ProductDocument`      | 只保留搜索所需字段                      |
| 引擎写入对象       | Lucene `Document`                          | 通过 Field 表达检索、存储和排序能力          |

H2 当前逐行模拟中，一条日志对应一个 Entry；连接器按行发送 Dml，因此正常一次发送时，一条行变化对应一条 MQ 消息。一个 Canal 批次可以装多条变化，也就可以产生多条 MQ 消息；失败后重发还可能让同一源变化产生重复的 MQ 消息。目标端得到的是重新解码的对象，不是跨线程、跨网络共享采集端的 Java 引用。

### 5.8 文章更新过程中的状态变更时机

下面是独立的教学输入，不要求日志号、批次号或消息编号与某次运行恰好相同。假设已发布文章 `id=101` 的源标题和索引标题原本都是 `lucene draft`，业务方把标题改成 `lucene guide`，期间没有其他修改。

| 触发动作                                 | 已更新的状态                                                     | 尚未保证的状态                      |
|--------------------------------------|------------------------------------------------------------|------------------------------|
| 业务线程执行 UPDATE，Trigger 同连接写日志，但未提交    | 当前事务内的新标题和一条 UPDATE 日志                                     | 独立采集连接仍不能读到这条未提交日志           |
| 业务线程提交 JDBC 事务                       | H2 对外呈现新标题及已提交日志                                           | EventStore、Broker、索引可能都还没更新  |
| Parser 读到日志，经 Sink 调用 Store.put 成功   | EventStore 加入包含新标题的 Event；`putSequence` 推进；随后解析编号集合加入日志 id | MQ 还不一定有这条变化                 |
| 发布线程 getWithoutAck 取得它               | `getSequence` 推进，Meta 登记尚未确认的批次范围                          | 只领取不能释放该批缓冲，也不能说明 Broker 已保存 |
| Broker 完成保存                          | MQ 有包含新标题的正文，消息可按领取规则被消费                                   | 源 ACK 与目标消费此时各自继续，索引不一定已改    |
| 发布器取得本批全部保存回执后调用源 ACK                | Meta 源游标和 Store 的 `ackSequence` 推进，已确认缓冲容量可释放              | 这不是“文章搜索已更新”的通知              |
| SDK 工作线程调用目标 apply 并完成 Lucene commit | 查询方新开的已提交 Reader 可以读到 `lucene guide`，旧标题不再作为该文档标题命中        | Broker 可能还没收到消费 ACK          |
| SDK 成功确认消费                           | Broker 记录该消费组已完成这次消息处理，SDK 释放对应缓存                          | 不会把前面几个独立提交合成全局事务            |

表的后半段按职责分别列出，不要求源 ACK 必须早于索引 commit；允许的并行关系以本节开头时序图为准。

所以，业务方法返回时只证明源事务完成；要判断“这次同步是否达到应用目标”，测试应查询目标搜索结果。观察 MQ 保存日志、源批次确认日志，都不能替代对最终索引结果的核对。

文章 Lucene 实现使用本条 Dml 的完整行，商城 Lucene 实现读取当前及此前已经应用到索引的关联行；两者都不回查源 H2。查询方独立打开 Reader 读取已提交视图，不需要等 MQ 消费确认才允许查询。

## 6. 运行角色、线程与组装入口

`@Before setUp` 平铺组装真实组件，`@After tearDown` 回收环境。只有端到端测试的组装同时知道源端与目标端类型；生产的 sync 不依赖 application。

| 角色      | 实际组件                                                            | 运行方式                                 |
|---------|-----------------------------------------------------------------|--------------------------------------|
| 编排与结果查询 | JUnit、Awaitility、搜索服务                                           | 发出业务任务，反复查询最终结果                      |
| 业务输入    | ArticleService/MallService → 各自 DAO                             | 独立业务线程；文章 DAO 自取连接，商城 Service 管理事务连接 |
| 日志模拟    | H2RowChangeTrigger                                              | 业务 SQL 所在线程，同事务记录日志                  |
| 采集      | H2EventParser → Sink → Store                                    | Controller 启动的采集线程                   |
| 发布      | CanalMQStarter → CanalRocketMQProducer → Producer               | 发布器自己的线程                             |
| MQ 服务   | BrokerController、GrpcServer                                     | 真实 TCP 与服务端工作线程                      |
| 索引消费    | PushConsumer → AdapterProcessor → ArticleAdapter/ProductAdapter | SDK 拉取与消费工作线程                        |
| 目标      | 一个 IndexWriter、按次打开的 Reader                                     | 消费线程写，查询线程独立读                        |

生产者和消费者各有独立的 ClientManager/RpcClient，通过实际网络请求与 Broker 交互。组件的 start 方法负责启动其后台任务，组装方直接调用该入口。

环境使用由系统分配的 TCP 端口、随机 H2 库名与 JUnit 临时目录。日志配置来自测试资源 logback.xml。

同步测试按文章、商城两个应用组织，索引重开验证放在商城连续业务流程中，从真实源操作观察目标查询结果。

文章与商城分别组装服务、源库、消费组和索引，复用中间件代码，各自持有独立的索引。测试环境在对应类的 @Before 中创建，在 @After 中回收。

### 6.1 运行组件缺失时的数据停留位置

| 缺少的运行角色              | 已启动组件的行为                  | 链路停在哪里                                            |
|----------------------|---------------------------|---------------------------------------------------|
| 未调用 Controller.start | 业务方仍能提交源行及 Trigger 日志     | 没有 Parser 读取，EventStore 不会自动出现事件                  |
| 采集已启动，发布器未启动         | Parser 可以把日志放入 EventStore | 没有人调用 getWithoutAck；缓冲满后 Parser 等待，不会绕过 MQ 直接进入目标 |
| 发布器已启动，MQ 消费者未启动     | 发布器可以把消息存进 Broker 并确认源批次  | MQ 等待消费者领取；Canal 源 ACK 不等待 Lucene                 |
| 消费者已启动，目标处理失败        | SDK 已领取消息，但业务回调没有成功       | SDK 按消费失败策略再次执行目标处理，不能报告消费成功                      |

启动多个组件不等于每个对象各有一条线程：H2 Trigger 在业务 SQL 线程执行；embedded Server、Sink、Store、连接器和 Adapter 都是被相应线程调用的对象。主要后台推进者是采集线程、发布线程、MQ 服务端线程以及 SDK 的接收与消费工作线程。

## 7. 提交、消费确认与失败后的重复处理

| 动作            | 发起方           | 成功语义                  | 保证边界                    |
|---------------|---------------|-----------------------|-------------------------|
| JDBC 提交       | 业务 SQL / H2   | 业务行修改与 Trigger 日志一起生效 | 索引已经更新                  |
| Canal 源批次确认   | MQ 发布器        | 源批次已成功交给 MQ，缓冲可推进     | 目标已经消费完成                |
| Lucene commit | 业务适配器经搜索端口调用  | 修改形成索引提交              | Broker 已确认消费，或多行源事务原子复制 |
| MQ 消费确认       | SDK 请求 Broker | Broker 记录本组本次消费完成     | 源库与索引组成全局事务             |

OuterAdapter 不声明检查异常，因此业务适配器只在这一边界将索引 IO 异常包装为带原异常的运行时异常。其他坏数据异常也向外传播，不伪装成成功；AdapterProcessor/SDK 进入已有失败链。

- commit 前失败：可能尚未更新，也可能已有部分待提交修改。SDK 重试当前消息时重新应用事件行数据；本例没有批次回滚或跨主键原子应用保证。
- commit 成功但消费确认没到 Broker：同一消息可能再次被领取，重复按主键保存/删除不会增加可见文档数量。确认结果由 SDK 处理，不在适配器中另写 ACK 循环。
- 目标长期不可用：重试不是无条件恢复。达到已有重试上限或组件无法继续工作时，需要排查和补偿/重建。

当前没有源事务分组、全局事务、在线全量切换或生产级断电恢复协议。H2 与 Canal 缓冲使用现有模拟/内存路径；Broker 和 Lucene 使用磁盘不等于整个链路已经具备生产级持久恢复保证。

同一事件重复写入与拒绝过期事件是不同保证。正常消费的同主键顺序沿用 FIFO；具体的重放影响见第 02 章，商城关联行索引及恢复边界见第 03 章。

### 7.1 分阶段失败处理与重试对象

| 失败位置                  | 恢复责任方           | 重新执行的动作                       | 不属于本次重试的动作       |
|-----------------------|-----------------|-------------------------------|------------------|
| 采集连接、解析或 Sink 写入失败    | Parser          | 按现有连接/采集规则重读尚未成功交给 Sink 的日志   | 不重新执行业务 SQL      |
| MQ 发送或源批次确认失败         | 发布器与发送回调        | 回退未确认的 Canal 领取范围，重新向 MQ 发送事件 | 不要求业务方重新修改源表     |
| Adapter / Lucene 处理失败 | MQ SDK          | 再次调用这条 MQ 消息的业务回调；受重试上限约束     | 不要求 Canal 再发一份批次 |
| MQ 消费 ACK 失败          | MQ SDK / Broker | SDK 按确认规则处理；未成功确认的消息后续可能再次被领取 | 不保证目标只执行过一次      |

例如发布器已发送本批第一条、发送第二条时失败，整批未获源确认；重读该批后第一条可能再次进入 MQ。另一个不同情况是索引已 commit、MQ 消费确认结果不确定，此时重复发生在目标消费侧。按主键覆盖/删除可以应对同一事件重复执行，但不等于支持任意历史事件乱序覆盖。

### 7.2 各层标识的作用域与用途

| 标识                                     | 在哪个范围内有意义           | 当前链路用来做什么                      |
|----------------------------------------|---------------------|--------------------------------|
| Canal `destination` / `ClientIdentity` | 采集实例 / 该实例的源订阅      | 找到实例、登记该源订阅的游标与批次，不是 MQ 消费组    |
| 源业务主键，如 `article.id`                   | 源表中的一行业务身份          | 定位目标文档；同一行多次修改仍用同一主键           |
| H2 日志 `id`                             | 模拟日志表               | 区分每次变化，不表示事务提交先后               |
| Store 的 put/get/ack 序号                 | 当前 EventStore 缓冲实例  | 标记写入、领取、确认边界                   |
| Canal Message 批次号                      | 源订阅的批次管理            | 确认一份领取范围，不是单行业务主键              |
| MQ messageId、队列 offset                 | MQ 保存的消息及其队列        | 定位某条已保存消息；源重发可能生成另一条 MQ 消息     |
| ReceiptHandle                          | 某消费组的一次领取           | 让 SDK 对本次领取执行确认等操作，不标识源事务      |
| gRPC 所用 HTTP/2 stream ID               | 一条 HTTP/2 连接内的请求流   | 关联这次 RPC 请求/响应，不用于业务去重或索引主键    |
| Lucene 业务键与内部 docID                    | 索引业务身份与 Reader 内部位置 | 应用按业务键更新/删除；不把内部 docID 当长期业务编号 |

这些标识的生成者、数量关系和有效范围不同，不能靠一个统一 id 把源事务、MQ 消费和索引提交变成同一次原子操作。

### 7.3 SDK 消费机制与业务一致性职责

SDK 与业务适配器承担不同的职责：PushConsumer 负责领取、任务调度、重试及消费确认；AdapterProcessor 负责解码正文并调用适配器；ArticleAdapter/ProductAdapter 与索引实现负责业务筛选、关联计算和文档提交。

多表事件是否需要共同排序、如何计算受影响 SKU、关联数据何时可见，属于应用的数据处理规则。直接改用主动拉取消息，不会自动改变这些规则或提高事务保证。当前继续复用 SDK，由目标实现处理业务一致性。

业务回调应在目标提交成功后返回。若将索引任务提交给另一个线程便立即报告成功，SDK 可能在实际索引操作完成前确认消息；后续任务失败时，MQ 已无法仅凭这次消费结果重新安排处理。需要异步业务任务时，消费完成契约必须覆盖任务的真实结果。

## 8. 案例阅读与源码导航

1. [第 02 章：文章单表同步](02-article-synchronization.md)。先用一行数据理解事件到文档，再看离线初始化、增量更新和重试。
2. [第 03 章：商城多表同步](03-mall-synchronization.md)。在相同处理阶段上增加真实的关联状态、联合键和受影响 SKU 计算。
3. [第 04 章：Lucene 索引与查询](04-lucene-index-and-query.md)。统一解释字段、按主键更新、删除、commit、Reader、金额查询、资源与源码入口。

文章的离线初始化直接读取源行并写目标，不经过 MQ；之后的增量才经过完整 Canal/MQ 链。商城案例则从空源开始，通过五表变化建立目标关联状态。两者没有被包装成一个已经实现在线全量切换的通用框架。

本学习单元使用真实 Lucene 公共 API，但不深入倒排、段文件或词典的内部实现。把数据如何流动与引擎内部如何实现分开阅读，避免在理解应用前先钻进底层细节。
