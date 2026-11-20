# 磁盘消息存储：日志、队列索引与 JSON 编码

本篇沿一条消息解释三件事：正文怎样追加到 CommitLog，逻辑队列怎样指向正文，消费进度怎样随领取、确认和失败变化。前文已经串起生产者、Broker 与消费者的调用，本篇把这些动作对应到实际文件。

本例保留 RocketMQ `MessageStore → DefaultMessageStore → CommitLog / ConsumeQueueStore / StoreCheckpoint` 的职责关系，采用 UTF-8 JSON 编码和同步提交，不兼容官方二进制磁盘格式。不提供独立的纯内存消息存储模式，也不把整份正文状态快照改名后当作 CommitLog。

## 1. 从同一条消息看为什么不能只保存正文

发送者向 Broker 发送 hello 后，Broker 不仅要记住五个正文 byte，还要回答：

- 原消息编号是什么，属于哪个 Topic/queueId，逻辑 offset 是多少？
- 正文在日志的哪个文件字节位置，一条记录有多长？
- 哪些消费者组订阅它，哪些已确认，哪些仍可重新领取？
- 是否需要等待首次时间，失败后是否安排重试，死信引用哪条原记录？

这些问题不是一份正文可以回答的。CommitLog 保存不可变消息记录，ConsumeQueue 保存可重建的位置索引，检查点保存提交边界和进度元数据。组间共享正文，但确认状态各自独立。

## 2. 只在服务端配置磁盘存储

### 2.1 配置 JSON 编码的磁盘存储

SDK 只配置远端地址、Topic、消费组和监听器。存储目录是 Broker 的配置，不通过 proto 发给客户端。下面是装配片段，变量在同一作用域声明；完整程序见 [BrokerExample](../example/src/main/java/com/xhj/mq/example/broker/BrokerExample.java)。

```java
MessageStoreConfig storeConfig = MessageStoreConfig.builder()
        .storePathRootDir(Path.of("data", "broker-a"))
        .build();
DefaultMessageStore messageStore = new DefaultMessageStore(storeConfig);
TopicConfig topicConfig = TopicConfig.builder().topicName("events").queueCount(1).build();
SubscriptionGroupConfig groupConfig = SubscriptionGroupConfig.builder()
        .groupName("search").topic("events").build();
BrokerConfig brokerConfig = BrokerConfig.builder()
        .brokerName("broker-a").messageStore(messageStore)
        .topic(topicConfig).consumerGroup(groupConfig).build();
```

每个 Broker 必须使用独立目录；同一目录的文件锁覆盖整个打开期间。测试使用 JUnit TemporaryFolder 的独立子目录，既真实读写磁盘，又不读取其他读者之前运行的数据。

### 2.2 磁盘实现为什么仍有内存工作集

DefaultMessageStore 在运行中保留 BrokerState 工作集，便于容量统计、关联进度与候选顺序；它不是另一个可切换的 MemoryMessageStore。磁盘读取仍经过 ConsumeQueue 与 CommitLog，不要求两次读取返回同一个 Java 对象。

不可变 Message 在一条运行关系中可被多个视图引用；从网络或磁盘解码则产生值相等的新对象。这与“同一地址的共享引用”“关闭后是否还存在持久记录”是三个不同问题。正常关闭释放工作集与文件锁，不删除磁盘日志；重开恢复原消息和进度。

## 3. Broker 只使用一种消息存储

```mermaid
classDiagram
    class MessageStore {
        <<interface>>
    }
    MessageStore <|.. DefaultMessageStore
    BrokerController --> MessageStore : 拥有并管理生命周期
    DefaultMessageStore *-- CommitLog : 正文追加日志
    DefaultMessageStore *-- ConsumeQueueStore : 每队列位置索引
    ConsumeQueueStore *-- ConsumeQueue : Topic与queueId隔离
    DefaultMessageStore *-- StoreCheckpoint : 提交边界与元数据
    DefaultMessageStore --> JsonMessageCodec : JSON记录编码
```

MessageStore 是源码式存取契约，不意味着必须实现多个策略。当前唯一运行实现是 DefaultMessageStore；测试可在这个实际磁盘实现上覆盖保存失败等行为，不在生产代码加入“测试内存模式”。

发送处理器执行 putMessage，领取处理器执行 getMessage；各处理器共用 BrokerController 监视器，避免消息追加、组进度修改和检查点提交之间被其他请求穿插。这是当前全局元数据提交的适配，不宣称与官方细粒度队列锁有相同并发性能。

## 4. 文件中到底保存什么

### 4.1 文件及用途

```text
data/broker-a/
├─ broker.lock
├─ checkpoint.json
├─ checkpoint.json.tmp                 写入期间可能存在，不是恢复依据
├─ commitlog/
│  └─ 00000000000000000000.jsonl
└─ consumequeue/
   └─ ZXZlbnRz/                        events 的 URL-safe Base64 编码
      └─ 0/
         └─ index.jsonl
```

| 文件              | 保存什么                               | 不保存什么                              |
|-----------------|------------------------------------|------------------------------------|
| CommitLog 日志段   | 队列身份、逻辑 offset、消息编号与完整正文           | 每个消费组的确认与领取期限                      |
| ConsumeQueue 索引 | queueOffset、CommitLog 的 pos 和 size | 正文、监听器异常对象                         |
| checkpoint.json | 已提交日志末尾、固定配置、消息身份、候选顺序、组进度、死信引用    | 第二份消息正文、当前 handle/availableAt、心跳登记 |
| broker.lock     | 目录独占权                              | MQ 消息或消费进度                         |

Topic 使用安全编码形成文件路径，不能让任意 Topic 字符串成为 `../` 等路径。业务仍使用原 Topic 名称，编码只用于磁盘目录。

### 4.2 发送 hello 后的完整 JSON 示例

以下三个文件来自同一流程。为便于对照，实际 UUID 换成等长示例 UUID，因此记录字节长度与索引数字仍匹配。CommitLog 使用紧凑 JSONL；`size` 包含末尾换行，按 UTF-8 字节计算，不按 Java 字符串长度计算。

**CommitLog 第一条记录：**

```json
{
  "messageQueue": {
    "brokerName": "broker-a",
    "topic": "events",
    "queueId": 0
  },
  "queueOffset": 0,
  "storedMessage": {
    "messageId": "00000000-0000-0000-0000-000000000001",
    "message": {
      "topic": "events",
      "body": [
        104,
        101,
        108,
        108,
        111
      ]
    }
  }
}
```

**ConsumeQueue 第一条索引：**

```json
{
  "queueOffset": 0,
  "pos": 0,
  "size": 215
}
```

这里的 queueOffset=0 是当前队列的第一条消息；pos=0 是全局日志的第一个字节。只是第一条时数值碰巧相同。后续同一队列的逻辑位置可以是 1，而物理位置是前一条 JSONL 后的字节位置；其他 Topic/队列也会向同一个 CommitLog 追加。

**发送后的完整检查点：**

```json
{
  "formatVersion": 123,
  "commitLogOffset": 215,
  "brokerName": "broker-a",
  "topics": [
    {
      "topicName": "events",
      "messageType": "NORMAL",
      "queueCount": 1,
      "nextQueueId": 0
    }
  ],
  "queues": [
    {
      "topic": "events",
      "queueId": 0,
      "messages": [
        {
          "messageId": "00000000-0000-0000-0000-000000000001"
        }
      ],
      "readyOffsets": [
        0
      ]
    }
  ],
  "group2Topics": {
    "search": [
      "events"
    ]
  },
  "group2Deliveries": {
    "search": [
      {
        "topic": "events",
        "queueId": 0,
        "offset": 0,
        "deliveryAttempt": 0,
        "acknowledged": false
      }
    ]
  },
  "deadLetters": []
}
```

messages 中只保留消息身份。正文没有丢失，而是只在 CommitLog 保存；getMessage 必须先读逻辑索引，再读取那段日志。commitLogOffset=215 是当前已提交日志的末尾，不是消息条数。

nextQueueId 是本 Topic 普通发送的轮询位置，不是待创建的队列号；本例 queueCount=1，轮询位置始终回到 0。FIFO 的队列选择依赖分组路由，不靠这个字段决定组内业务完成顺序。

### 4.3 领取与确认怎样改变这份数据

下面只展示 `group2Deliveries.search` 这个完整数组，其他根字段沿用上面的结构，不把它当成完整文件。

**发送后：**

```json
[
  {
    "topic": "events",
    "queueId": 0,
    "offset": 0,
    "deliveryAttempt": 0,
    "acknowledged": false
  }
]
```

**Broker 接受一次领取后：**

```json
[
  {
    "topic": "events",
    "queueId": 0,
    "offset": 0,
    "deliveryAttempt": 1,
    "acknowledged": false
  }
]
```

**消费者 SDK 成功确认后：**

```json
[
  {
    "topic": "events",
    "queueId": 0,
    "offset": 0,
    "deliveryAttempt": 1,
    "acknowledged": true,
    "acknowledgedDeliveryId": "00000000-0000-0000-0000-000000000002"
  }
]
```

领取使次数增加；确认设置 acknowledged 和最后一个已确认 token，用于重复确认的幂等判断。当前有效 handle、单调时钟期限 availableAt 只属于运行状态，不写入检查点。三次状态中的 CommitLog 与 ConsumeQueue 都没有追加一份正文。

另一个消费者组拥有自己的进度；search 确认不等于 audit 确认。确认也不释放原消息的保留容量，因为正文和逻辑位置仍存在。

### 4.4 一次发送怎样真正写进文件

```text
SendMessageProcessor.sendMessage
  → DefaultMessageStore.putMessage
    → CommitLog.putMessage：追加一条 JSONL，返回 DispatchRequest
    → ConsumeQueueStore.putMessagePositionInfoWrapper：追加 pos/size 索引
  → 为各订阅组补齐进度与 readyOffsets
  → MessageStore.save
    → CommitLog.flush
    → ConsumeQueueStore.flush
    → 更新 BrokerState.commitLogOffset
    → StoreCheckpoint.flush：写临时元数据、force、原子替换正式检查点
  → Activity 生成 OK 响应，交给 gRPC 返回
```

读流程则是逻辑 offset → CqUnit(pos,size) → CommitLog 记录 → 核对队列/offset/消息身份 → 返回 StoredMessage。内存索引不是磁盘正文的替代权威来源。

当前选择同步提交路径：成功响应之前，相关日志、索引和检查点已经完成相应 force/替换。它不等于每个系统都能无条件保证断电后绝不丢数据；文件系统与硬件持久化语义仍是环境边界。

### 4.5 两个 Topic、三条队列、六条消息：逐步核对完整文件

#### 先把数量关系与输入固定下来

一个 CommitLog `.jsonl` 是一个**日志段文件**，不是一条消息。一行才是一条 `CommitLogRecord`。不同 Topic、不同队列的记录可以进入同一个日志段；一条队列的记录也可以跨多个日志段。

本例在另一个独立的新目录中，用当前代码执行发送、领取、确认和重开，不改变存储算法；不是给前面的已有目录在线增加 Topic 或队列。为了观察切段，显式将 `mappedFileSizeCommitLog` 设为 **512 字节**，不是修改默认的 16 MiB。下面每个阶段都是相应操作成功提交后的稳定视图；不把提交中的临时文件误当成正式文件。

| 配置        | 本例取值                                             |
|-----------|--------------------------------------------------|
| Broker    | broker-a，独占一个新的存储根目录                             |
| Topic 与队列 | events：Q0、Q1；logs：Q0；均为 NORMAL                   |
| search 组  | 只订阅 events                                       |
| audit 组   | 订阅 events 和 logs                                 |
| 段跨度       | 512；单条记录不能跨段，空间不足时从下一个基址写起                       |
| 领取期限计时    | 为逐阶段观察使用可控单调时钟，领取至确认期间不推进；不是给正式程序冻结时间            |
| 消息内容      | 下表的 UTF-8 字符串；未设置 messageGroup/deliveryTimestamp |

M1—M6 是阅读代号。真实消息编号是 Broker 生成的 UUID；下面的 JSON 将它们换成末尾为 1—6 的**等长 36 位 UUID**，不简写字段，因此各行的实际 UTF-8 字节长度和索引中的数字保持一致。`size` 包含 JSONL 行末的一个换行字节。

| 保存次序 | 正文        | Topic/队列  | queueOffset | 全局 pos | size | 日志段基址 | 段内起点 |
|------|-----------|-----------|------------:|-------:|-----:|------:|-----:|
| M1   | hello     | events/Q0 |           0 |      0 |  215 |     0 |    0 |
| M2   | log-one   | logs/Q0   |           0 |    215 |  218 |     0 |  215 |
| M3   | world     | events/Q1 |           0 |    512 |  215 |   512 |    0 |
| M4   | event-two | events/Q0 |           1 |    727 |  230 |   512 |  215 |
| M5   | log-two   | logs/Q0   |           1 |   1024 |  218 |  1024 |    0 |
| M6   | done      | events/Q1 |           1 |   1242 |  211 |  1024 |  218 |

例如 M4 是第四次发送，但它在 events/Q0 中只是第二条，所以 queueOffset=1。M5、M6 也各自是所属队列的第二条，queueOffset 同样为 1，正文却处于完全不同的日志地址。

#### 从空库到六条发送，每一步到底新增了什么

开始时已经按配置创建三个空的队列索引文件，但尚未创建任何正文日志段。随后按表格顺序逐条发送；每次成功后观察完整的段/记录分布：

| 阶段     | CommitLog 段及其完整记录清单                | 段数 | 正文记录数 | 三个索引文件的总行数 | 正式 commitLogOffset |
|--------|------------------------------------|---:|------:|-----------:|-------------------:|
| 空库     | 无日志段                               |  0 |     0 |          0 |                  0 |
| M1 保存后 | 0:[M1]                             |  1 |     1 |          1 |                215 |
| M2 保存后 | 0:[M1,M2]                          |  1 |     2 |          2 |                433 |
| M3 保存后 | 0:[M1,M2]；512:[M3]                 |  2 |     3 |          3 |                727 |
| M4 保存后 | 0:[M1,M2]；512:[M3,M4]              |  2 |     4 |          4 |                957 |
| M5 保存后 | 0:[M1,M2]；512:[M3,M4]；1024:[M5]    |  3 |     5 |          5 |               1242 |
| M6 保存后 | 0:[M1,M2]；512:[M3,M4]；1024:[M5,M6] |  3 |     6 |          6 |               1453 |

**M2 → M3 的变化要分开算：**

1. M2 保存后，段 0 有 M1、M2，实际文件长度为 215+218=433 字节。
2. M3 编码后需要 215 字节，433+215=648，超过当前段跨度 512。
3. Broker 不移动 M1、M2，而是在基址 512 的新段内从位置 0 写 M3；因此 M3 的 pos=512，追加末尾变为 727。
4. events/Q1 的空索引追加第一行 `queueOffset=0,pos=512,size=215`；其他两个队列的索引不因 M3 改变。
5. 检查点补入 M3 编号、候选位置及订阅组进度，并在成功提交时记录新边界 727。

本例每段最后恰好两条记录，**不是每段固定只能两条**。单条记录长短不同，能放入多少条就不同；M3 刚保存时，新段也只有一条记录。

#### 六条发送完成后的完整目录

```text
storePathRootDir/
├─ broker.lock
├─ checkpoint.json
├─ commitlog/
│  ├─ 00000000000000000000.jsonl   M1、M2，433 字节
│  ├─ 00000000000000000512.jsonl   M3、M4，445 字节
│  └─ 00000000000000001024.jsonl   M5、M6，429 字节
└─ consumequeue/
   ├─ ZXZlbnRz/                   events 的目录编码
   │  ├─ 0/index.jsonl            M1、M4 的索引
   │  └─ 1/index.jsonl            M3、M6 的索引
   └─ bG9ncw/                     logs 的目录编码
      └─ 0/index.jsonl            M2、M5 的索引
```

稳定目录中共八个文件：三份正文段、三份队列索引、一份检查点、一份锁文件。提交期间会先写 `checkpoint.json.tmp`，成功原子替换后该临时路径不再存在，因此不把它算成稳定目录中的第九个文件。

三个正文文件的实际长度之和为 **1307**，提交边界却是 **1453**：第一段尾部未用的 79 字节、第二段未用的 67 字节没有填零；全局地址仍按 512 的段跨度计算。不能用“把所有文件长度相加”代替日志全局地址。

本例日志段数和队列数恰好都是三，仍然不是一一对应：

| 队列        | 段 0 | 段 512 | 段 1024 |
|-----------|-----|-------|--------|
| events/Q0 | M1  | M4    | 无      |
| events/Q1 | 无   | M3    | M6     |
| logs/Q0   | M2  | 无     | M5     |

#### 三个 CommitLog 文件的完整内容

下面每个代码块都是对应文件的**全部 JSONL 行**，没有省略磁盘字段，也没有在多条记录外添加 JSON 数组。文件名决定段基址，每条记录自身的 messageQueue 决定它属于哪个 Topic/队列。

`commitlog/00000000000000000000.jsonl`：

```jsonl
{"messageQueue":{"brokerName":"broker-a","topic":"events","queueId":0},"queueOffset":0,"storedMessage":{"messageId":"00000000-0000-0000-0000-000000000001","message":{"topic":"events","body":[104,101,108,108,111]}}}
{"messageQueue":{"brokerName":"broker-a","topic":"logs","queueId":0},"queueOffset":0,"storedMessage":{"messageId":"00000000-0000-0000-0000-000000000002","message":{"topic":"logs","body":[108,111,103,45,111,110,101]}}}
```

`commitlog/00000000000000000512.jsonl`：

```jsonl
{"messageQueue":{"brokerName":"broker-a","topic":"events","queueId":1},"queueOffset":0,"storedMessage":{"messageId":"00000000-0000-0000-0000-000000000003","message":{"topic":"events","body":[119,111,114,108,100]}}}
{"messageQueue":{"brokerName":"broker-a","topic":"events","queueId":0},"queueOffset":1,"storedMessage":{"messageId":"00000000-0000-0000-0000-000000000004","message":{"topic":"events","body":[101,118,101,110,116,45,116,119,111]}}}
```

`commitlog/00000000000000001024.jsonl`：

```jsonl
{"messageQueue":{"brokerName":"broker-a","topic":"logs","queueId":0},"queueOffset":1,"storedMessage":{"messageId":"00000000-0000-0000-0000-000000000005","message":{"topic":"logs","body":[108,111,103,45,116,119,111]}}}
{"messageQueue":{"brokerName":"broker-a","topic":"events","queueId":1},"queueOffset":1,"storedMessage":{"messageId":"00000000-0000-0000-0000-000000000006","message":{"topic":"events","body":[100,111,110,101]}}}
```

正文 hello 只是 `[104,101,108,108,111]` 这五个字节，整条 M1 却还包含编号、队列身份、字段名和结构符号，所以 size=215。**size 不是 body 的长度，也不是 Java 字符串长度。** 未设置的可选组/首次时间字段没有出现在这些记录中，不意味着删除了相应 Java 模型字段。

#### 三个 ConsumeQueue 文件的完整内容

CqUnit 保存的是以下索引行，**不嵌套在 CommitLog 正文记录里**。文件路径已经确定了 Topic/queueId，行内的 queueOffset 确定本队列的逻辑位置，pos/size 再确定正文的字节区间。

`consumequeue/bG9ncw/0/index.jsonl`：

```jsonl
{"queueOffset":0,"pos":215,"size":218}
{"queueOffset":1,"pos":1024,"size":218}
```

`consumequeue/ZXZlbnRz/0/index.jsonl`：

```jsonl
{"queueOffset":0,"pos":0,"size":215}
{"queueOffset":1,"pos":727,"size":230}
```

`consumequeue/ZXZlbnRz/1/index.jsonl`：

```jsonl
{"queueOffset":0,"pos":512,"size":215}
{"queueOffset":1,"pos":1242,"size":211}
```

只看 events/Q1，追加 M6 前后的**整个索引文件**是：

追加前（此队列只有 M3）：

```jsonl
{"queueOffset":0,"pos":512,"size":215}
```

追加后（此队列有 M3、M6）：

```jsonl
{"queueOffset":0,"pos":512,"size":215}
{"queueOffset":1,"pos":1242,"size":211}
```

M3 的旧索引没改，只增加 M6 的一行；不是为 M6 新建一个索引文件。另两个队列的索引也不变。

#### 读取 events/Q1 的第二条消息 M6

沿 [DefaultMessageStore.getMessage](../broker/src/main/java/com/xhj/mq/store/DefaultMessageStore.java) → [ConsumeQueue.get](../broker/src/main/java/com/xhj/mq/store/ConsumeQueue.java) → [CommitLog.getMessage](../broker/src/main/java/com/xhj/mq/store/CommitLog.java) 逐步看：

1. 调用方提供完整队列身份 `(broker-a, events, 1)` 和 queueOffset=1。
2. 调用方所说的“第二条”是该队列的第二条；索引文件为 `consumequeue/ZXZlbnRz/1/index.jsonl`。
3. 索引返回 `{"queueOffset":1,"pos":1242,"size":211}`。本例按行解析索引，不声称已经采用官方定长 CQ 的常数时间定位。
4. `1242 / 512` 取整为 2，乘回段跨度得到基址 1024，因此打开 `commitlog/00000000000000001024.jsonl`。
5. 文件内起点为 `1242 - 1024 = 218`，正好跳过该段中 M5 的 218 字节；从这里精确读取 M6 的 211 字节，包含末尾换行。
6. 解码得到 Message，核对它的队列和 queueOffset，再由上层核对 messageId；最后读出 body 的四个 UTF-8 字节，即 done。

**JSON 为什么没有让 pos/size 变得多余？** JSON 只解决字段怎么编码/解码，不知道“events/Q1 的第二条消息保存在哪里”。queueOffset=1 也可能是 events/Q0 的 M4，或者 logs/Q0 的 M5；直接拿它当全局第二行，会读到完全不相干的消息。

可以设计另一种存储，每次扫描所有日志段、解析每一行、筛选队列和逻辑位置；也可以从已知起点逐字节找换行，而不预存 size。这些都不是 JSON 禁止的。**当前选择保留 RocketMQ 的“正文日志 + 队列位置索引”骨架：pos 负责起点，size 负责读取长度。** 编码格式与定位方式是两层选择，不是二进制才需要定位。

#### 六条发送完成后的完整检查点

下面是同一阶段的整个 `checkpoint.json`。可以同时核对三种数量：queues 中共六个消息编号、三个索引文件共六行、两个消费组共十条进度；正文没有随消费组复制。

```json
{
  "formatVersion": 123,
  "commitLogOffset": 1453,
  "brokerName": "broker-a",
  "topics": [
    {
      "topicName": "events",
      "messageType": "NORMAL",
      "queueCount": 2,
      "nextQueueId": 0
    },
    {
      "topicName": "logs",
      "messageType": "NORMAL",
      "queueCount": 1,
      "nextQueueId": 0
    }
  ],
  "queues": [
    {
      "topic": "events",
      "queueId": 0,
      "messages": [
        {
          "messageId": "00000000-0000-0000-0000-000000000001"
        },
        {
          "messageId": "00000000-0000-0000-0000-000000000004"
        }
      ],
      "readyOffsets": [
        0,
        1
      ]
    },
    {
      "topic": "events",
      "queueId": 1,
      "messages": [
        {
          "messageId": "00000000-0000-0000-0000-000000000003"
        },
        {
          "messageId": "00000000-0000-0000-0000-000000000006"
        }
      ],
      "readyOffsets": [
        0,
        1
      ]
    },
    {
      "topic": "logs",
      "queueId": 0,
      "messages": [
        {
          "messageId": "00000000-0000-0000-0000-000000000002"
        },
        {
          "messageId": "00000000-0000-0000-0000-000000000005"
        }
      ],
      "readyOffsets": [
        0,
        1
      ]
    }
  ],
  "group2Topics": {
    "search": [
      "events"
    ],
    "audit": [
      "events",
      "logs"
    ]
  },
  "group2Deliveries": {
    "search": [
      {
        "topic": "events",
        "queueId": 0,
        "offset": 0,
        "deliveryAttempt": 0,
        "acknowledged": false
      },
      {
        "topic": "events",
        "queueId": 1,
        "offset": 0,
        "deliveryAttempt": 0,
        "acknowledged": false
      },
      {
        "topic": "events",
        "queueId": 0,
        "offset": 1,
        "deliveryAttempt": 0,
        "acknowledged": false
      },
      {
        "topic": "events",
        "queueId": 1,
        "offset": 1,
        "deliveryAttempt": 0,
        "acknowledged": false
      }
    ],
    "audit": [
      {
        "topic": "events",
        "queueId": 0,
        "offset": 0,
        "deliveryAttempt": 0,
        "acknowledged": false
      },
      {
        "topic": "logs",
        "queueId": 0,
        "offset": 0,
        "deliveryAttempt": 0,
        "acknowledged": false
      },
      {
        "topic": "events",
        "queueId": 1,
        "offset": 0,
        "deliveryAttempt": 0,
        "acknowledged": false
      },
      {
        "topic": "events",
        "queueId": 0,
        "offset": 1,
        "deliveryAttempt": 0,
        "acknowledged": false
      },
      {
        "topic": "logs",
        "queueId": 0,
        "offset": 1,
        "deliveryAttempt": 0,
        "acknowledged": false
      },
      {
        "topic": "events",
        "queueId": 1,
        "offset": 1,
        "deliveryAttempt": 0,
        "acknowledged": false
      }
    ]
  },
  "deadLetters": []
}
```

search 只订阅 events，因此有 M1/M3/M4/M6 四条进度；audit 订阅两个 Topic，因此有六条。Topic 的 nextQueueId 只是该 Topic 内的轮询位置：events 保存四次后回到 0，logs 只有一条队列所以始终为 0。

#### search 领取、确认 M1，文件具体如何变化

下面始终取 `group2Deliveries.search` 中 `(events,queueId=0,offset=0)` 的**完整进度对象**，不是把几个变化字段当成完整检查点：

领取前：

```json
{
  "topic": "events",
  "queueId": 0,
  "offset": 0,
  "deliveryAttempt": 0,
  "acknowledged": false
}
```

领取后、确认前：

```json
{
  "topic": "events",
  "queueId": 0,
  "offset": 0,
  "deliveryAttempt": 1,
  "acknowledged": false
}
```

确认后：

```json
{
  "topic": "events",
  "queueId": 0,
  "offset": 0,
  "deliveryAttempt": 1,
  "acknowledged": true,
  "acknowledgedDeliveryId": "00000000-0000-0000-0000-000000000100"
}
```

与此同时，audit 对 M1 的完整对象仍是：

```json
{
  "topic": "events",
  "queueId": 0,
  "offset": 0,
  "deliveryAttempt": 0,
  "acknowledged": false
}
```

| 观察对象               | 六条发送后                 | search 领取 M1 后        | search 确认 M1 后               |
|--------------------|-----------------------|-----------------------|------------------------------|
| 三个正文段              | 六条原记录                 | 文件字节不变                | 文件字节不变                       |
| 三个队列索引             | 六行地址映射                | 文件字节不变                | 文件字节不变                       |
| 正式 commitLogOffset | 1453                  | 1453                  | 1453                         |
| search 的 M1 进度     | deliveryAttempt=0，未确认 | deliveryAttempt=1，未确认 | deliveryAttempt=1，已确认，保存确认令牌 |
| audit 的 M1 进度      | deliveryAttempt=0，未确认 | 不变                    | 不变                           |

这时执行 Ack 仍要提交新的元数据检查点，但没有追加第二条 hello 正文。之后沿用相同 Topic/订阅与 512 字节段跨度配置关闭并重开 Broker，本例的正文段、索引行和已确认进度恢复为相同内容；关闭与 Ack 都不代表立即清除这些文件。

小结：**一次新增记录产生一条正文和一条索引；段文件聚合多条正文；队列索引按队列组织；消费进度按订阅组组织。** 这四个数量不能混为“一条消息一个文件”或“一个队列一个 CommitLog 段”。

### 4.6 死信怎样保存在 Broker 和 JSON 中

#### 原正文、消费进度与死信是什么关系

本例保留诊断记录引用原位置的简化：DeadLetterRecord 保存原 Topic/queueId/offset、组、最终次数和失败说明。消费流程通过原位置与进度关联；确认和失败重试都不为诊断复制正文，也不添加返回诊断视图的消费者接口。

RocketMQ 的物理死信通常使用 `%DLQ%<消费组>` Topic；本例未实现独立 DLQ Topic，不能把引用式诊断记录说成官方死信物理布局。这里保留的是失败兜底、最终次数、确认和失败重试的核心处理关系。

#### 保存死信：新增诊断，但原记录尚未确认

保存死信与确认原领取是两个动作。只完成 forwardMessageToDeadLetterQueue 时，原进度仍可能未确认；如果后续确认失败，SDK 只重试结果请求，不重新调用成功或最终失败过的监听器。

#### 确认原记录：结束正常处理，不删除排查依据

以下展示一次普通消息达到上限后，检查点里两个相关对象的完整视图：

**group2Deliveries.search：**

```json
[
  {
    "topic": "events",
    "queueId": 0,
    "offset": 0,
    "deliveryAttempt": 1,
    "acknowledged": true,
    "acknowledgedDeliveryId": "00000000-0000-0000-0000-000000000004",
    "deadLetterId": "00000000-0000-0000-0000-000000000005"
  }
]
```

**deadLetters：**

```json
[
  {
    "topic": "events",
    "deadLetterId": "00000000-0000-0000-0000-000000000005",
    "consumerGroup": "search",
    "queueId": 0,
    "offset": 0,
    "deliveryAttempts": 1,
    "failure": "Broker 未收到成功确认，且未取得业务失败原因"
  }
]
```

同一 deadLetterId 把进度与诊断关联起来；日志和队列索引仍只有原消息一份。重复保存死信复用记录；若保存已成功而确认未成功，后续处理补确认，不重复生成诊断或追加正文。

#### FIFO 本地尝试三次，为什么文件中的领取次数仍是 1

Broker 首次返回 deliveryAttempt=1 后，FIFO SDK 在同一个领取里重做业务。SDK 的 MessageViewImpl 从 1 增加到 2、3，期间不逐次发“登记尝试”的 RPC。所以持久进度仍可为 1，最终死信报告次数为 3，两者并不矛盾。

普通/延迟消息失败后交回 Broker，下一次领取才产生新的 token 与 Broker 次数；不能与 FIFO 同一领取内的本地尝试混淆。

#### 死信不再自动进入普通消费链

保存死信不追加一条专用重发记录。当前协议只保留最终转死信请求；读取死信诊断是 Broker 本地观测，不是消费者 SDK 的管理 RPC。应用通过正常发送接口提交新消息时，才会产生新的 CommitLog 记录，并按 Topic 的正常订阅关系消费。

### 4.7 延迟消息怎样保存、到期和被领取

#### 场景与保存：两条消息按发送先后保存

使用注入的毫秒时钟 1,000,000 作为受控起点，先发送二十秒后可领的 late，再发送十秒后可领的 early。这个数字不是要求读者在某个真实日期之前运行。

两条正文已在 CommitLog；逻辑位置仍按保存顺序为 0、1。实际 ConsumeQueue 是：

```jsonl
{"queueOffset":0,"pos":0,"size":238}
{"queueOffset":1,"pos":238,"size":242}
```

JSON 记录变长，不能用 `offset × 固定记录大小` 计算正文位置；必须使用索引里的 pos 和 size。此消费队列是“从哪里找记录”，readyOffsets 则是“当前按什么先后检查可领取的记录”，两者不是同一张表。

#### 十秒到期：Broker 只加入原 offset=1

| 时刻  | messages 的保存顺序    | readyOffsets | Broker 执行动作      |
|-----|-------------------|--------------|------------------|
| 刚保存 | late=0，early=1    | []           | 正文已保存，两条均未到首次时间  |
| 十秒  | 仍为 late=0，early=1 | [1]          | 放行原位置 1，不追加或移动正文 |
| 二十秒 | 仍为 late=0，early=1 | [1,0]        | 在候选末尾加入原位置 0     |

#### 二十秒到期：再加入 0，正文仍按 late、early 保存

到期检查使用消息的首次时间，重复扫描不会重复加入位置，也不会增加领取次数。正文日志和 ConsumeQueue 不因为放行而改变，只有候选顺序等元数据更新。Broker 定时器独立于客户端，消费者不在线也会推进到期放行。

#### 首次领取：Broker 返回 early、late，保存位置仍为 1、0

如果直到二十秒才首次领取，两条均未确认/占用且批次允许两条，Broker 先从 readyOffsets 的第 0 格取出数字 **1**，再按逻辑位置 1 找 early；随后取数字 **0**，找到 late。响应位置是 1、0，不应改写成保存顺序 0、1。

如果 early 已被同组其他消费者占用或确认，就跳过它；候选顺序不等于每次响应都包含相同记录，也不等于并行业务完成顺序。

#### 业务成功与确认：修改该组进度，不删除消息位置

early 的确认只改变本组进度；readyOffsets 仍可保留 [1,0]，ConsumeQueue 的两条索引与日志正文仍存在。其他组仍可处理 early。原始 token 与续期后的当前 token 由 SDK 另行关联，不能从本列表推导领取凭据。

### 4.8 延迟消息领取后的失败重试与死信

#### 十秒领取 early：业务失败后等待重新领取

首次延迟用 Unix 毫秒时间解释；领取期限和失败重试间隔使用 Broker 本地单调纳秒时钟。消费失败时 SDK 调用 changeInvisibleDuration 并传入重试间隔，Broker 替换 token 并重设 availableAt；间隔到达后允许重新领取同一原消息，不要求生产者再次发送。

#### 延迟消息反复处理失败：沿普通重试路径进入死信

DELAY 与 NORMAL 在首次放行后的失败处理相同。每次新的领取产生新 token 并增加 Broker 次数；次数耗尽时，领取路径的兜底保存死信并确认，失败原因未上报时只写已知事实，不伪造远端业务异常。

#### 二十秒再领取：清单仍为 [1,0]，Broker 跳过已确认的 early

如果 early 已转死信并确认，扫描到 1 时跳过，再按 0 返回 late。晚于首次时间并不自动表示需要重新等待一次首次延迟；原消息不会因消费失败改编号或移动物理正文。

## 5. 重启时恢复什么，重新建立什么

| 阶段        | 恢复与校验内容                                           |
|-----------|---------------------------------------------------|
| 目录加锁      | 同一目录不能被两个 Broker 同时使用；失败必须释放已取得资源                 |
| 检查点解析     | 格式版本、必要数组/映射、已提交日志边界；未知格式不能当空库                    |
| 日志前缀验证    | 只解析检查点覆盖的完整 JSONL；验证队列、位置、数量和消息身份                 |
| 重建索引      | 根据 DispatchRequest 重建 ConsumeQueue，缺失的派生索引不等于正文丢失 |
| Broker 恢复 | 核对名称、Topic/队列/订阅兼容性，关联原进度并重新建立运行查找表               |
| 启动存储      | 全部校验通过后才截断未提交尾部，再允许新的追加                           |

本学习实现的 `formatVersion` 固定为 `123`，不随字段增删递增。启动发现未知标识时，异常会给出检查点路径、实际值和期望值；原文件保持不变。这个标识不表示不同结构天然兼容：恢复仍会校验必要字段、队列布局和消息引用；未知标识或不合法状态不会被当成空库覆盖。

**校验不能先破坏数据。** 例如检查点错误地把日志末尾改成 0，却仍引用三条消息，必须拒绝，不能先截断日志再发现消息丢失。已提交前缀含损坏 JSON 同样拒绝；未提交尾部的半条 JSON 可在合法恢复后丢弃。

确认状态、尝试次数、候选顺序和死信诊断保留。普通失败延期不传失败文本；FIFO 最终转死信可以携带诊断。当前 handle/availableAt、心跳登记、FIFO 当前批次不直接从旧进程恢复：旧单调时钟读数不能跨进程沿用。未确认原消息可重新领取；已确认 token 用于重复 Ack 的幂等识别。重启不等于业务恰好执行一次，外部业务仍需幂等。

临时 checkpoint.json.tmp 不是已提交状态，不优先于正式文件。正式检查点缺失而 CommitLog 已存在时拒绝自动开空库；旧版完整快照目录也拒绝静默覆盖，应显式迁移。无关文件不被当作恢复输入或随意删除。

## 6. 保存失败怎样处理，简单实现的代价是什么

### 6.1 失败时不报告成功

追加、索引、force 或检查点原子替换失败后，存储记录失败并拒绝继续服务，不能继续把未提交工作集当成功数据。Broker 停止延迟放行，保留原失败以便查询和日志观察。释放资源或重开错误不能盖过主要原因。

运行期间可观察到的正式检查点删除/替换/修改也会停止服务，不能用内存状态覆盖错误。此检查是误操作检测，不是防篡改机制；本例没有实现官方全部 CRC、HA 或磁盘损坏自愈能力。

客户端收到超时与 Broker 保存失败不是同义词：服务端可能已提交而响应丢失。SDK 不自动补发 Send；Ack、死信等有幂等结果的请求可按既有策略重试。业务 Status 表达服务器已经返回的拒绝，gRPC transport 失败表达调用通道未正常完成，两者见第三篇。

#### 按中断位置判断哪些数据已经提交

磁盘上有一条完整 JSON 并不等于本次操作已提交。下面讨论进程中断后、底层文件系统仍能正常提供文件读写的恢复；每次都以**正式 checkpoint.json** 为依据，而不是选取修改时间最新的文件。

| 中断或错误发生的位置                          | 恢复依据与结果                                 |
|-------------------------------------|-----------------------------------------|
| 正文已追加，但尚未发布新检查点                     | 正式文件仍保留旧边界；新尾部不纳入已提交数据                  |
| 正文和索引已经 force，临时检查点也已 force，但尚未原子替换 | 仍读取旧正式检查点，不把 checkpoint.json.tmp 当作成功提交 |
| 正式检查点已经原子替换，随后进程结束                  | 按新检查点核对正文和进度，重建索引后继续恢复                  |
| 原子替换成功，但后续文件属性读取报错                  | 调用方可能收到失败，正式文件却已更新；错误不保证业务一定没有提交        |
| 正式检查点引用的日志缺失或已提交记录不完整               | 拒绝打开；不能先截断已提交正文再当成空库重启                  |

`DefaultMessageStore.saveState` 先修改工作对象的 commitLogOffset，再调用检查点发布。因此，**内存字段、日志当前长度、正式检查点中的边界是三个需要区分的值**。发送或确认成功必须等保存步骤完成；响应丢失或保存结果不确定时，也不能反推消息从未写入。

`load` 校验并关联正式检查点与日志，允许重建可派生的索引；Broker 校验名称、Topic、订阅和进度后，`start` 才截断未提交正文尾部。关闭通道不代替提交，文件锁文件仍存在也不代表进程仍持有锁。

本例没有单独 force 父目录元数据，也没有复制容灾。这套顺序不能扩展成“任意断电或设备故障都绝不丢数据”的承诺。对应目录、字段、刷盘及恢复步骤已在存储源码的 `TODO:` 注释中串联，可从 [DefaultMessageStore](../broker/src/main/java/com/xhj/mq/store/DefaultMessageStore.java) 的类注释沿 Javadoc 链路阅读。

### 6.2 正文追加与全量元数据提交的收益和代价

正文只追加，不因每次 Ack 重写；索引可重建，查看 JSON 时能独立识别逻辑位置和物理字节位置。检查点编码时直接排除 StoredMessage.message，不先复制/编码全部正文再删除。

但当前每次提交仍保存完整**元数据**，容量统计会遍历工作集，JSON 索引读取采用线性解析；全局 Broker 锁也限制吞吐。这些是小型教学实现的明确代价，不等于官方 mmap、定长 CQ、异步分发和并发优化的性能。

capacity 与 maxStoredBytes 限制保留记录数和原始正文总字节；已确认消息仍占用。原始正文大小不等于 JSONL 编码后的磁盘大小，日志头、数字数组和换行也占空间。本例未实现自动删除旧段、磁盘水位治理或在线改变队列数量，不能把确认理解为立即回收磁盘。

## 7. 沿测试进入源码

### 7.1 先看同一 JVM 中的存储与重开

从 [TestBrokerStorage](../example/src/test/java/com/xhj/mq/broker/TestBrokerStorage.java) 依次阅读：

| 用例                                                         | 重点                             |
|------------------------------------------------------------|--------------------------------|
| testDiskMessageFlowSeparatesRecordsAndProgress             | 同一完整流程里区分正文、元数据、领取与确认          |
| testCommitLogSegmentsAndConsumeQueueRecoverFromDisk        | 分段、索引重建、损坏检查点不破坏日志、半条尾部恢复与确认重开 |
| testRestartRestoresMessagesGroupsAndNextQueue              | 原编号、任意 byte 正文、组进度与轮询恢复        |
| testRestartPreservesFirstDeliveryTime                      | 受控时钟下首次时间跨重启保留，不依赖真实日期         |
| testDelayReleaseAndDeadLetterChangeStateWithoutCopyingBody | 候选放行、重试、死信只改变相关进度，不追加正文        |
| 保存失败/文件改写/格式与配置校验相关用例                                      | 不成功返回、不覆盖损坏数据、目录锁释放            |

主实现入口：[DefaultMessageStore](../broker/src/main/java/com/xhj/mq/store/DefaultMessageStore.java)、[CommitLog](../broker/src/main/java/com/xhj/mq/store/CommitLog.java)、[ConsumeQueueStore](../broker/src/main/java/com/xhj/mq/store/queue/ConsumeQueueStore.java)、[StoreCheckpoint](../broker/src/main/java/com/xhj/mq/store/StoreCheckpoint.java)、[JsonMessageCodec](../broker/src/main/java/com/xhj/mq/store/codec/JsonMessageCodec.java)。类和方法 Javadoc 给出核心对象之间的下一步。

### 7.2 再看未正常关闭就结束进程

同一 JVM 的关闭重开不能替代强制终止恢复实验。相关用例通过 [ProcessInstance](../example/src/test/java/com/xhj/mq/support/ProcessInstance.java) 启动独立 JVM，让子进程报告成功保存后再强制结束，再由另一个实例恢复并核对数据。

JVM 启动必须有 main 入口；这里直接使用测试类自己的 main，不为普通客户端协作再套一层 JUnit main。正常多生产者/消费者协作用独立线程和真实 TCP；只有进程退出、目录锁等确需地址空间隔离的场景才启动额外 JVM。

### 7.3 区分场景代码与进程支持代码

配置、操作顺序和断言留在完整测试中；StoreTestUtils 只分配 JUnit 临时目录，不构造 BrokerConfig Builder。ProcessInstance 管理启动/输出/等待/回收，JavaProcessUtils 组装通用 Java main 命令，FileLockUtils 有界等待目录锁释放，不把这些工具能力加到 Broker 生产 API。

回到主链：**生产者请求保存 → 正文日志追加 → 队列索引定位 → 提交元数据 → Broker 返回结果；消费者领取与确认只改变各组事实，失败、延迟和死信仍围绕同一原始位置推进。** 内存工作集、磁盘事实、网络结果和外部业务执行是不同边界，不能靠一个“保存成功”或一个 Future 混为一谈。
