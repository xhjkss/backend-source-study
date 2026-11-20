# gRPC 使用：从 Proto 定义到 MQ 远程调用

生产者想把一条正文为 `hello` 的消息发到主题 `events`。Broker 在另一个线程、甚至另一个进程中，生产者不能直接取得它的 Java 对象。我们需要约定请求内容、把请求发过去，再把处理结果送回来。

**本章沿这一次发送学习 gRPC：先看传什么，再看生成什么代码，最后看客户端和服务端各写什么。** 消费确认、重试和死信为什么存在，见[消息投递、确认与失败处理](02-message-delivery.md)；MQ 的对象关系和消费线程见[MQ 的类、线程与完整调用过程](04-mq-framework.md)。

## 1. 一次发送中，gRPC 负责哪一段

### 1.1 先看输入和结果

| 位置    | 本次发送的数据                                             | 谁负责                                       |
|-------|-----------------------------------------------------|-------------------------------------------|
| 应用提交  | 主题 `events`，正文 `hello` 的 UTF-8 字节                   | 调用 `Producer.send` 的应用代码                  |
| 客户端请求 | `SendMessageRequest.message` 中的一条协议消息               | `ProducerImpl` 组织请求，RpcClientImpl 发送      |
| 服务端处理 | Activity 校验，Processor 选择队列并保存到磁盘                    | Application → Activity → Broker Processor |
| 服务端响应 | `SendMessageResponse.receipt` 中的一条发送结果，包含消息编号、队列和位置 | 服务端构造生成类型的响应对象                            |
| 应用收到  | `SendReceipt`                                       | 客户端把协议响应转换为 SDK 使用的发送回执                   |

这里的“发送成功”指 Broker 已完成本次保存操作，**不等于消费者已经处理；本例在成功响应前 force 日志/索引并保存消费进度检查点**。

```mermaid
sequenceDiagram
    participant App as 应用线程
    participant Producer as ProducerImpl
    participant RPC as RpcClientImpl与FutureStub
    participant API as GrpcMessagingApplication
    participant Activity as SendMessageActivity
    participant Processor as SendMessageProcessor
    participant Store as DefaultMessageStore
    App->>Producer: send 带 Topic 的 Message
    Producer->>Producer: 查 Topic 路由，选目标地址，构造请求
    Producer->>RPC: sendMessage 返回协议 Future
    Note over RPC,API: Protobuf 与 gRPC 经 TCP 传输，不共享 Java 对象
    RPC->>API: 解析后的 SendMessageRequest
    API->>Activity: 经 DefaultGrpcMessagingActivity 分派
    Activity->>Processor: 转换 Message 并调用 sendMessage
    Processor->>Store: putMessage 与 save
    Store-->>Processor: 日志、索引与检查点保存完成
    Processor-->>Activity: SendReceipt
    Activity-->>API: 完成 Status OK 和 receipt 响应 Future
    API-->>RPC: onNext 与 onCompleted
    RPC-->>Producer: 协议 Future 完成
    Producer->>Producer: 等待结果，检查 Status，转换回执
    Producer-->>App: SendReceipt
```

图中跨网络的箭头表示一次 RPC，不是两个进程共享对象或直接调用彼此的方法。请求和响应各自在接收端解析为新的 Java 对象。

### 1.2 Protobuf、gRPC 和 Netty 各做什么

| 组件         | 本次发送中的职责                     | 不负责什么                         |
|------------|------------------------------|-------------------------------|
| Protobuf   | 定义请求、响应的数据结构；生成消息类及二进制读写代码   | 不选择 MQ 队列，不保存消息               |
| gRPC       | 按服务和方法发起远程调用，管理请求、响应、状态和调用结束 | 不决定消费重试、死信和业务幂等               |
| Netty 传输实现 | 在本项目中处理连接和网络读写，承载 HTTP/2 通信  | 不决定 MQ 消息是否消费成功               |
| 手写 MQ 代码   | 校验、路由、存储、领取、确认和业务结果转换        | 不手写 Protobuf 编解码和 HTTP/2 请求关联 |

**Proto 生成代码替我们处理“怎么传”，业务代码仍要决定“收到后做什么”。**

## 2. 读懂 Proto：请求和响应怎样定义

### 2.1 从发送接口读起

打开 [service.proto](../common/src/main/proto/service.proto)，先找到下面这条接口声明：

```proto
rpc SendMessage (SendMessageRequest) returns (SendMessageResponse);
```

逐段读就是：远程方法叫 `SendMessage`，接收 `SendMessageRequest`，返回 `SendMessageResponse`。它位于 `service MessagingService { ... }` 内。

再找到接口使用的两个消息定义：

```proto
message SendMessageRequest {
  Message message = 1;
}

message SendMessageResponse {
  Status status = 1;
  SendReceipt receipt = 2;
}
```

这是当前源码中的字段编号。请求的 `message = 1` 和响应的 `status = 1` 分别是各自消息类型内的**字段编号**，不是默认值、数组长度或消息 ID，也不要求不同消息类型的编号互相错开。编号参与二进制编码；仅调整源文件中的排列顺序，不等于更改编号。

这里的 `Message message` 是一条消息，`Status status` 是操作结果；只有 status.code 为 OK 时才能读取成功回执 `SendReceipt receipt`。消费者 SDK 确认消息时也一次提交一个领取凭据。**在发送、领取、确认这三个接口中，只有领取接口返回消息列表，因为 Broker 确实支持一次向消费者返回一个批次。**

**生产者填写的内容，与 Broker 返回的领取结果要分开看。** 假设 Broker 名叫 `broker-a`，生产者向 Topic `events` 发送正文 `hello`，Broker 将它保存到队列 0 的位置 0：

| 环节            | 谁向谁发送什么                                                               | 当前协议中的核心数据                                                                                                                                |
|---------------|-----------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| 生产者请求保存       | 生产者 SDK 向 Broker 发送 `SendMessageRequest`                              | `message = { topic: "events", body: hello 的字节 }`                                                                                          |
| Broker 返回保存结果 | Broker 向生产者 SDK 返回 `SendMessageResponse`                              | `receipt = { message_id: "M1", message_queue: { broker_name: "broker-a", topic: "events", queue_id: 0 }, offset: 0 }`                     |
| 消费者请求领取       | 消费者 SDK 以 `search-sync` 组的身份向 Broker 请求队列 0 的消息                       | `consumer_group: "search-sync"`、`message_queue`、`batch_size`、`max_bytes`                                                                  |
| Broker 返回领取结果 | Broker 向消费者 SDK 返回 `ReceiveMessageResponse.messages` 中的 `MessageView` | 原始 `message`，以及 `message_id: "M1"`、`broker_name: "broker-a"`、`queue_id: 0`、`queue_offset: 0`、`receipt_handle: "H1"`、`delivery_attempt: 1` |
| 消费者确认处理完成     | 消费者 SDK 向 Broker 发送 `AckMessageRequest`                               | `consumer_group: "search-sync"`、`receipt_handle: "H1"`                                                                                    |

`M1`、`H1` 是便于阅读的示例值，分别代表消息编号和本次领取的令牌。正文 `hello` 在网络中是字节，不是 Java 字符串对象。`MessageView` 中的 Topic 来自它包含的 `message.topic`，不再重复保存一个 Topic 字段。

生产者可以在 `Message` 中另外设置 FIFO 消息组，或设置首次允许消费者领取消息的时间；不能提交 Broker 生成的消息编号、保存位置和领取凭据。`MessageView` 才表达 Broker 的领取结果。相同的消息再次被消费者领取时，原始内容和保存位置不变，但凭据与次数可以变化。

**名称直接用字符串，组合身份才需要结构。** `topic` 是 Topic 名称，`consumer_group` 是消费者组名称；本例不实现命名空间隔离，不为名称再套一层 `Resource`。`MessageQueue` 则需要保留 `broker_name + topic + queue_id`，因为两个 Broker 都可以有队列 0。

### 2.2 文件声明和 Java 生成配置

| 写法                                             | 含义                    | 在本项目中怎样理解                                      |
|------------------------------------------------|-----------------------|------------------------------------------------|
| `syntax = "proto3";`                           | 使用 proto3 语法规则        | 本章关于默认值和 `optional` 的说明以此为前提                   |
| `package study.mq;`                            | 协议类型和服务的命名空间          | 服务全名包含 `study.mq.MessagingService`，不是 Java 包配置 |
| `import "...";`                                | 引用其他 Proto 文件中的定义     | 引用公共类型或 `google.protobuf.Duration` 等类型         |
| `option java_package = "com.xhj.mq.protocol";` | 设置生成 Java 代码的包名       | 与手写的 `com.xhj.mq.model` 等包区分                   |
| `option java_multiple_files = true;`           | 为顶层消息、枚举等生成独立 Java 文件 | `SendMessageRequest` 可以直接作为独立类使用               |
| `option java_outer_classname = "MQService";`   | 指定文件级外层类名             | 保存文件描述信息等；不等于服务实现类名                            |

本项目的服务、请求响应、公共消息、队列和枚举全部放在 [service.proto](../common/src/main/proto/service.proto)，文件末尾集中声明公共类型；标准 `Duration/Timestamp` 仍从 Protobuf 自带文件导入。

**单文件管理与独立 Java 类是两件事。** `java_multiple_files = true` 仍会生成独立的 `Message`、`MessageType`、请求与响应类；`MQService` 只保存文件描述等信息，不是业务服务实现，也不是所有消息的外壳。

Proto 按用途分块时，分隔线只是普通注释，不参与编码：

```proto
// ==================== 发送消息：请求与响应 ====================

// ==================== 接收消息：请求与响应 ====================

// ==================== 公共消息与队列定义 ====================
```

请求、响应成对排列；公共定义集中放置。注释重点解释凭据、时间、位置等容易误读的字段，不把每个普通字段名再翻译一遍。

### 2.3 数据类型对应哪些 Java 用法

| Proto 写法                        | Java 中怎样读取或构造                                                         | 容易混淆的地方                                      |
|---------------------------------|-----------------------------------------------------------------------|----------------------------------------------|
| `string`                        | `String`                                                              | 空字符串不自动代表业务有效                                |
| `bytes`                         | `ByteString`，可用 `copyFrom(byte[])` 构造                                 | 不是生成一个 `byte[]` getter；文本需要选择字符编码            |
| `int32` / `int64`               | `int` / `long`                                                        | 数字的业务含义由字段决定，不能把队列位置当字节偏移                    |
| `bool`                          | `boolean`                                                             | 未跟踪存在性的字段，未设置时读到 `false`                     |
| `message`                       | 生成的消息类，通过 `newBuilder()` 构造                                           | 消息对象构建后不可变，不能当普通 POJO 调用 setter              |
| `enum`                          | 生成的 Java 枚举及数值访问方法                                                    | proto3 第一个枚举值必须为 `0`，通常用于“未指定”               |
| `repeated MessageView messages` | `getMessagesList()`、`getMessagesCount()`；Builder 的 `addMessages(...)` | 默认是空集合，不是 `null`；不表示 RPC 流                   |
| `google.protobuf.Timestamp`     | 生成的 `Timestamp`，包含 `seconds`、`nanos`                                  | 表示以 Unix 纪元为基准的时间点，不是 `java.time.Instant` 本身 |
| `google.protobuf.Duration`      | 生成的 `Duration`，包含 `seconds`、`nanos`                                   | 表示一段时长，不是 `java.time.Duration` 本身            |

例如“Broker 从十秒后的时间点开始允许消费者领取消息”需要一个绝对时间；“Broker 在消费者领取后，三十秒内不再向同组消费者返回该消息”需要一段时长。这是两个不同的问题，不能只因为都带 `seconds` 就混用。

#### 本项目的字段怎样读

通用类型弄清楚后，再看它们如何用于本项目。下表每行标出所属消息，编号只在该消息内有效。

| 所属消息与字段声明                                                             | Java 入口                                           | 数据含义                                         |
|-----------------------------------------------------------------------|---------------------------------------------------|----------------------------------------------|
| `Message`：`string topic = 1`                                          | `String getTopic()`                               | 生产者指定 Topic 名称                               |
| `Message`：`bytes body = 2`                                            | `ByteString getBody()`                            | 生产者提交的正文字节，不是业务对象本身                          |
| `Message`：`optional string message_group = 3`                         | `getMessageGroup()`、`hasMessageGroup()`           | 生产者指定 FIFO 消息组；未填写与空字符串有别                    |
| `Message`：`Timestamp delivery_timestamp = 4`                          | `getDeliveryTimestamp()`、`hasDeliveryTimestamp()` | 生产者指定消费者最早可以领取消息的绝对时间，由秒和纳秒组成                |
| `MessageView`：`Message message = 1`                                   | `getMessage()`、`hasMessage()`                     | Broker 返回原始消息内容，其他字段表达本次领取结果                 |
| `MessageView`：`optional int64 queue_offset = 5`                       | `getQueueOffset()`、`hasQueueOffset()`             | 队列中的记录序号；0 是有效位置，不是文件字节偏移                    |
| `MessageView`：`string receipt_handle = 6`                             | `String getReceiptHandle()`                       | Broker 为本次领取返回的令牌，消费者 SDK 向 Broker 确认或续期时需要它 |
| `MessageView`：`int32 delivery_attempt = 7`                            | `int getDeliveryAttempt()`                        | Broker 返回领取的起始次数；FIFO SDK 随后只在本地递增           |
| `ForwardMessageToDeadLetterQueueRequest`：`int32 delivery_attempt = 3` | `int getDeliveryAttempt()`                        | FIFO SDK 最终报告的本地尝试次数，不是逐次登记                  |
| `MessageQueue`：`string broker_name = 3`                               | `String getBrokerName()`                          | Broker 的名称，不是 IP 地址或主从副本编号                   |
| `SendReceipt`：`MessageQueue message_queue = 2`                        | `getMessageQueue()`、`hasMessageQueue()`           | Broker、Topic、队列编号共同确定消息保存的队列                 |
| `SendReceipt`：`int64 offset = 3`                                      | `long getOffset()`                                | Broker 返回消息在队列中的记录序号                         |
| `GetConfigResponse`：`repeated string consumer_groups = 3`             | `getConsumerGroupsList()`                         | Broker 返回订阅所选 Topic 的组名；空列表表示当前没有组订阅         |
| `GetConfigResponse`：`MessageType message_type = 4`                    | `getMessageType()`                                | NORMAL=1、FIFO=2、DELAY=3；未指定的零值被客户端拒绝         |
| `ReceiveMessageRequest`：`int32 batch_size = 3`                        | `int getBatchSize()`                              | 消费者 SDK 请求本次最多领取几条；未设置时读到 0                  |
| `ChangeInvisibleDurationRequest`：`Duration invisible_duration = 3`    | `getInvisibleDuration()`                          | 消费者 SDK 请求的续期时长，不是某个 JVM 的 nanoTime 绝对读数     |
| `AckMessageRequest`：`string receipt_handle = 2`                       | `String getReceiptHandle()`                       | 消费者 SDK 向 Broker 确认本次处理时携带的凭据，不是消息编号         |
| `ReceiveMessageResponse`：`repeated MessageView messages = 2`          | `getMessagesList()`                               | Broker 在一个响应中返回的领取结果批次，不是多次响应流               |
| `Empty`                                                               | `Empty.getDefaultInstance()`                      | 没有字段的消息对象，不是 Java 的 void                     |

`queue_offset` 是 Broker 保存消息时的位置，不是“这条消息排在响应数组的第几项”。例如 readyOffsets 为 `[1,0]`，本次响应按 early、late 排列，两个 MessageView 的 queue_offset 仍是 1、0；服务端转换器从领取凭据取这个值，客户端保留它，再用相应 receipt_handle 确认。不需要把正文换位置，也不能在响应时重新编号。

`int32/int64` 使用变长整数编码，不表示每次固定占用 4/8 字节。单个子消息的 getter 在未设置时返回默认实例，可用 `hasXxx()` 区分是否填写。字段的声明顺序不保证它们在网络字节中的排列顺序。

例如发送“文章 42 已更新”，可直接用生成类型组织请求：

```java
com.xhj.mq.protocol.Message message =
        com.xhj.mq.protocol.Message.newBuilder()
                .setTopic("events")
                .setBody(ByteString.copyFromUtf8("文章 42 已更新"))
                .build();
SendMessageRequest request = SendMessageRequest.newBuilder().setMessage(message).build();
```

### 2.4 `optional`：为什么值为零还不够

队列中的第一条记录，其位置可以是 `0`。如果一个字段只返回数字 `0`，读者无法知道发送方是在说“位置是零”，还是根本没有提供位置。

当前 `MessageView.queue_offset` 使用 `optional int64`，生成代码提供两种判断：

| 构造操作                       | `hasQueueOffset()` | `getQueueOffset()` | 应怎样理解      |
|----------------------------|--------------------|--------------------|------------|
| 不设置该字段                     | `false`            | `0`                | 没有提供位置     |
| `setQueueOffset(0)`        | `true`             | `0`                | 明确提供位置，值为零 |
| `setQueueOffset(5)`        | `true`             | `5`                | 明确提供位置，值为五 |
| 设置后调用 `clearQueueOffset()` | `false`            | `0`                | 又恢复成没有提供位置 |

**`optional` 给标量字段增加“是否设置过”的信息。** 它不负责检查位置是否合法，也不表示其他没有写 `optional` 的字段就是必填。

下面这段使用当前生成的类，可以在调试器里直接观察差别：

```java
// 1. 没有提供位置；getter 仍然会返回默认数字 0。
MessageView messageView1 = MessageView.newBuilder().build();
assertFalse(messageView1.hasQueueOffset());
assertEquals(0L, messageView1.getQueueOffset());

// 2. 明确提供第一条记录的位置；值也是 0，但存在性不同。
MessageView messageView2 = MessageView.newBuilder().setQueueOffset(0).build();
assertTrue(messageView2.hasQueueOffset());
assertEquals(0L, messageView2.getQueueOffset());
```

这里使用 `com.xhj.mq.protocol.MessageView` 和 JUnit 的断言方法。消费者 SDK 的 `ClientProtocolConverter.toMessageView` 会先检查 `hasQueueOffset()`；如果 Broker 漏传位置，SDK 会拒绝该结果，不会把它误认成队列的第一条消息。

还要区分三种情况：

- 普通 proto3 标量字段没有 `optional` 时，不能通过生成 API 区分“未设置”和“显式设置为默认值”。
- 单个消息类型字段本来就跟踪存在性。例如 `Timestamp` 类型的字段，即使不写 `optional` 也可以提供 `has...()` 判断。
- `repeated` 用列表表达数量，空列表就是零项，不提供与标量 `optional` 相同的存在性判断。

#### message_group 的存在性和消费者组字段

[service.proto](../common/src/main/proto/service.proto) 中，`optional string message_group = 3` 属于公共消息类型 `Message`，生成 Java 的 `hasMessageGroup()`、`getMessageGroup()` 和 Builder 的 `setMessageGroup(String)`。

这里生成的是 `com.xhj.mq.protocol.Message`；应用创建的是手写的 `com.xhj.mq.model.message.Message`。两者表达同一条消息在协议层与模型层的形式，不是两条业务消息。前者用 has 方法表示存在性，后者用 null 表示未填写，转换器只映射这些字段。

| 生产者如何构造协议字段 | hasMessageGroup | getMessageGroup | 手写 Message 模型的结果 |
|---|---|---|---|
| 不设置 | false | 空字符串 | 转换为 null，普通/延迟消息使用此方式 |
| 设置 `"order-1001"` | true | `"order-1001"` | 保留为 FIFO 顺序键 |
| 显式设置空字符串 | true | 空字符串 | 转换时被 Message 构造器拒绝，不把空串当合法分组 |

`optional` 只保存“字段有没有设置”，不替 Broker 检查 FIFO 规则。FIFO Topic 缺少消息组、非 FIFO Topic 带消息组，都由 `SendMessageProcessor.appendMessage` 拒绝。

要注意 **两个协议字段不在同一个对象中**：

- 生产者发送 `SendMessageRequest.message.message_group`，Broker 在原消息中保存这个顺序键。
- 消费者请求领取时发送 `ReceiveMessageRequest.consumer_group`，声明要读取哪组进度。
- Broker 返回 `ReceiveMessageResponse.messages[i].message.message_group`，SDK 从嵌套 Message 还原原顺序键；不会拿领取请求的 consumer_group 覆盖它。

字段映射沿 [ProtocolValueConverter.toProtocolMessage / toMessage](../common/src/main/java/com/xhj/mq/protocol/converter/ProtocolValueConverter.java) 双向执行。`message_group`、Java 的 `messageGroup`、磁盘 JSON 内 `storedMessage.message.messageGroup` 表达同一个原消息字段，只是不同格式的命名约定；消费者组是另一个概念，见[消息组与消费者组](02-message-delivery.md#21-消息组与消费者组)。

### 2.5 字段编号、校验和接口形态

本项目每个 `message` 按声明顺序从 1 连续编号；每个枚举从 0 开始，零值表示未指定。不同消息类型分别编号，不沿用上游删减后留下的编号空洞。

**字段编号是通信双方识别字段的依据。** 如果把已有字段重新编号，旧客户端与新服务端可能把数据理解成别的字段，或者忽略它。修改现有编号属于破坏性协议变更，需要同步升级客户端和服务端，但不能把重新编号当作不影响协议的代码格式化；若保存过旧协议二进制数据，也要检查其读取方式。`reserved` 用来保留不能再使用的编号或名称，不是缺失字段的占位数据。

另外，`service` 定义一组远程方法，`rpc` 声明其中一个方法，`returns` 指定响应类型。`stream` 可以修饰请求或响应：

| 声明形态                                         | 请求数量    | 响应数量    |
|----------------------------------------------|---------|---------|
| `(Request) returns (Response)`               | 一个      | 成功时一个   |
| `(Request) returns (stream Response)`        | 一个      | 多个，允许零个 |
| `(stream Request) returns (Response)`        | 多个，允许零个 | 成功时一个   |
| `(stream Request) returns (stream Response)` | 多个，允许零个 | 多个，允许零个 |

本项目当前 RPC 都是一元调用，即第一种。`ReceiveMessageResponse` 内包含一个消息列表，仍然是**一个响应对象**，不是服务端流式 RPC。

## 3. 构建后生成什么，我们还需要写什么

### 3.1 两种生成工作

[模块构建配置](../common/build.gradle)使用 Protobuf Gradle 插件安排生成任务：

| 工具或依赖                  | 本项目中的用途                                |
|------------------------|----------------------------------------|
| `protoc`               | 从 Proto 生成消息类、Builder、解析和序列化代码         |
| `protoc-gen-grpc-java` | 从 `service` 定义生成 gRPC 服务基类、Stub 和方法描述  |
| `grpc-protobuf`        | 把 Protobuf 消息读写接到 gRPC 消息传输上           |
| `grpc-stub`            | 提供客户端、服务端调用的辅助 API，包括 `StreamObserver` |
| `grpc-netty`           | 提供基于 Netty 的网络传输                       |

当前构建固定使用 gRPC Java `1.85.1`、Protobuf 编译器 `3.25.9`、Protobuf Gradle 插件 `0.9.5` 和 JDK 17。

MQ 从 Maven Central 引入未 shaded 的 `grpc-netty` 等依赖；不把 `sources/grpc-java` 纳入此次构建，因此不需要构建上游 Android 或 C++ 生成器。IDEA 可以下载依赖源码供跳转，本地源码仓也可单独阅读，但修改源码仓不会自动替换 MQ 正在使用的依赖包。

在 `study-code` 目录执行 `gradle :mini-rocketmq:common:generateProto` 可单独生成代码；正常的 Java 编译、测试也会经过所需的生成任务，不用手动先执行一个生成脚本。

### 3.2 生成类与手写类怎样对应

| 源头                            | 生成或手写的 Java 类型                | 作用                                       |
|-------------------------------|-------------------------------|------------------------------------------|
| `message SendMessageRequest`  | 生成的 `SendMessageRequest`      | 表达请求，读写字段                                |
| `message SendMessageResponse` | 生成的 `SendMessageResponse`     | 表达响应，读写字段                                |
| `service MessagingService`    | 生成的 `MessagingServiceGrpc`    | 集中提供服务基类、Stub 和方法描述                      |
| 服务端实现                         | 手写 `GrpcMessagingApplication` | 继承生成服务基类，将请求交给 Activity，并写回完成结果          |
| 网络服务启动                        | 手写 `GrpcServer`               | 注册服务、监听端口、管理服务端线程和关闭                     |
| 客户端接入                         | 手写 `RpcClientImpl`            | 创建 Channel 和 FutureStub，发送协议请求并返回 Future |

`MessagingServiceGrpc` 不是 Broker，也不是消息存储。其内部的 `MessagingServiceImplBase` 给服务端继承；`MessagingServiceFutureStub` 是本项目客户端使用的调用入口；另有阻塞与 Observer 异步 Stub 可供选择。

生成目录在 `common/build/generated/sources/proto/main/` 下，`java/` 保存消息代码，`grpc/` 保存 gRPC 服务代码。生成结果可以查看和调试，但不应手改，也不纳入 Git。协议调整后重新生成，才是维护这些类型的方法。

## 4. 服务端：拿到请求后怎样返回结果

### 4.1 注册服务与进入业务方法

[GrpcServer](../broker/src/main/java/com/xhj/mq/proxy/grpc/GrpcServer.java)先创建 `GrpcMessagingApplication messagingService = GrpcMessagingApplication.create(broker)`，再在 `NettyServerBuilder` 的方法链中注册它：

```java
.addService(messagingService)
```

构建 `Server` 后调用 `start()` 才开始监听。本项目监听本机地址，测试使用端口 `0` 让操作系统分配空闲端口；客户端随后读取实际端口建立连接。

[GrpcMessagingApplication](../broker/src/main/java/com/xhj/mq/proxy/grpc/v2/GrpcMessagingApplication.java)覆盖生成基类的方法：

```java
public void sendMessage(
        SendMessageRequest request,
        StreamObserver<SendMessageResponse> observer)
```

进入这个方法时，`request` 已经是解析后的对象。Application 将请求交给 `GrpcMessagingActivity`；`DefaultGrpcMessagingActivity` 分派到 `SendMessageActivity`。Activity 检查 `message`、转换共享消息模型，调用 `brokerController.getSendMessageProcessor().sendMessage(message)`，最后将保存回执与 `Status(OK)` 组成响应。**Application 管理 RPC 响应出口，Activity 适配请求，Processor 修改 Broker 状态**，不是在三层重复实现发送。

### 4.2 为什么方法返回 `void`，却又能给客户端一个响应

`observer` 是框架为**本次 RPC**提供的响应出口。它不是消息队列，也不是消费者监听器。

| 调用                          | 含义                | 对当前一元 RPC 的要求                      |
|-----------------------------|-------------------|------------------------------------|
| `observer.onNext(response)` | 把一个响应对象交给 gRPC 发送 | 正常成功时调用一次                          |
| `observer.onCompleted()`    | 告诉 gRPC：本次响应正常结束  | 成功响应之后调用                           |
| `observer.onError(error)`   | 告诉 gRPC：本次调用失败    | 错误结束后不再调用 `onNext` 或 `onCompleted` |

因此，正常返回的关键操作是：

```java
observer.onNext(response);
observer.onCompleted();
```

`onNext` 不表示客户端一定已经收到，`onCompleted` 也不是 MQ 的消费确认。消费成功后发送 `AckMessage` 是另一条业务 RPC。

虽然名字带 `Stream`，`StreamObserver` 同样用于一元调用。服务端方法签名使用响应出口，让实现既可以立即返回结果，也可以在异步处理完成后返回。**使用这个接口本身，不代表业务代码已经变成异步执行。** 同一个 observer 不应由多个线程无同步地并发调用，也不能给另一条请求复用。

### 4.3 `writeResponse` 统一写回结果，不重复执行业务

[GrpcMessagingApplication](../broker/src/main/java/com/xhj/mq/proxy/grpc/v2/GrpcMessagingApplication.java) 的各个接口采用相同结构：调用对应 Activity → 在返回的 `CompletableFuture` 完成时调用 `writeResponse`。未来结果完成不代表另起线程：当前本地 Activity 在请求线程中同步调用 Processor，然后完成 Future；没有为这一步再创建任务线程池。

`writeResponse` 只负责响应出口：

1. Activity 成功：将它已经构造的响应交给 `ResponseWriter.write`。
2. Activity 拒绝请求或处理失败：`ResponseBuilder.buildStatus(throwable)` 生成业务 `Status`；当前接口的响应构造函数把它放进**同一种响应类型**。
3. `ResponseWriter` 调用 `onNext`、`onCompleted`；客户端取消等传输结束由它处理。

这里传入的 `Function<Status, T>` 只是“怎样给当前响应类型填入错误状态”的构造动作，不包装 Broker 调用，也不安排重试。例如发送接口构造 `SendMessageResponse`，确认接口构造 `AckMessageResponse`。Java 的 Function 是对象，`apply(status)` 才执行其中的构造代码；它不天然表示异步回调。

**业务拒绝也可以正常完成一次 RPC。** 例如旧凭据的 Ack 返回 `AckMessageResponse.status.code = INVALID_RECEIPT_HANDLE`；网络传输成功不等于业务确认成功。连接断开、截止时间到期属于另一层的 gRPC 调用失败，见 [6.3](#63-三种结束不要混在一起)。

## 5. 客户端：同步与异步怎样调用

### 5.1 Channel、FutureStub 与应用同步 API

先分清 Topic 与通信地址：`ClientManager` 按地址管理 `RpcClientImpl`，`TopicRouteManager` 按 Topic 管理路由。同一个地址的 events、logs 请求复用同一 Channel；不同 Topic 不需要分别创建连接。消息 Topic、队列和消费者组属于请求数据，不是 TCP 四元组。完整对应关系见 [Topic、地址与连接](04-mq-framework.md#topic远端地址与-tcp-连接分别对应什么)。

`ManagedChannel` 管理到远端的通信资源，Stub 是绑定 Channel 的类型安全调用入口。派生 Stub 不会再创建一个 Channel；Channel 的底层连接可能重连，因此 Channel 不等于永远固定的一个 Socket。

当前 [RpcClientImpl](../client/src/main/java/com/xhj/mq/client/java/rpc/RpcClientImpl.java) 创建的是 **FutureStub**：

```java
MessagingServiceGrpc.MessagingServiceFutureStub stub =
        MessagingServiceGrpc.newFutureStub(channel);
```

它只处理协议请求，方法结构相同：检查 request → 从基础 Stub 派生本次 deadline → 调用同名 RPC → 返回 `ListenableFuture<Response>`。以已经准备好的发送请求为例：

```java
ListenableFuture<SendMessageResponse> responseFuture =
        stub.withDeadlineAfter(3, TimeUnit.SECONDS).sendMessage(request);
```

返回 Future 时不要求服务端已经完成。网络收到响应后，gRPC 将它放入这个 Future；失败则让 Future 以异常结束。`RpcClientImpl` 不解释 Topic、消费状态，也不自行重发。

应用调用 `Producer.send` 仍然是同步使用方式，因为 [ProducerImpl.send0](../client/src/main/java/com/xhj/mq/client/java/impl/producer/ProducerImpl.java) 在上一层等待结果：

```java
ListenableFuture<SendMessageResponse> responseFuture = rpcClient.sendMessage(request);
SendMessageResponse response = ClientImpl.handleClientFuture(responseFuture);
ClientImpl.checkResponseStatus(response.getStatus());
```

等待的是本次请求的 Future，不是所有请求共用的一把结果锁。成功状态之后才读取 receipt；`ClientException` 是 checked 异常，调用方必须处理或声明抛出。SDK 需要异步组织确认等工作时，可以把调用放到其专用任务执行器，不需要把整个 RPC 通道改成 BlockingStub。

作为 API 对照，生成器还提供 `newBlockingStub(channel)`：调用 `sendMessage` 直接等待并返回响应；也提供 `newStub(channel)` 的 Observer 形式，见下一节。三者共用 gRPC 的请求关联与网络机制，区别是结果如何交给 Java 调用方。

### 5.2 异步 Stub 改变的是结果交付方式

下面是同一接口的 Observer 异步形式，用于和本项目使用的 FutureStub 对照。`channel`、`request` 仍由调用方提供；片段放在带 `@Slf4j` 的类中：

```java
MessagingServiceGrpc.MessagingServiceStub stub = MessagingServiceGrpc.newStub(channel);

stub.withDeadlineAfter(3, TimeUnit.SECONDS)
        .sendMessage(
                request,
                new StreamObserver<SendMessageResponse>() {
                    @Override
                    public void onNext(SendMessageResponse response) {
                        // 1. 收到本次发送的响应；先检查业务状态，再读取回执。
                        if (response.getStatus().getCode() != Code.OK) {
                            log.warn("发送被拒绝 code={}", response.getStatus().getCode());
                            return;
                        }
                        if (!response.hasReceipt()) {
                            log.warn("发送响应缺少保存回执");
                            return;
                        }
                        log.info("异步发送已保存 messageId={}", response.getReceipt().getMessageId());
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        // 2. 失败结束；这里的日志仅用于观察回调，不代表已经处理业务补偿。
                        log.warn("异步发送 RPC 失败 status={}", Status.fromThrowable(throwable).getCode());
                    }

                    @Override
                    public void onCompleted() {
                        // 3. 正常结束；onError 与 onCompleted 不会作为同一次调用的两个结束结果。
                        log.info("发送 RPC 正常结束");
                    }
                });
```

这个示例需要 `io.grpc.stub.StreamObserver`、`io.grpc.Status`、`com.xhj.mq.protocol.Code` 和 `java.util.concurrent.TimeUnit`。它使用当前服务端“一条请求消息对应一条发送回执”的约定；当前 ProducerImpl.send0 在成功 Status 后通过 `response.hasReceipt()` 检查回执字段是否存在，再转换其中的消息身份和保存位置。调用后必须保持 Channel 可用，不能刚提交异步请求就立即关闭它。

异步 Stub 不等待完整结果，而是由回调接收结果；阻塞 Stub 等待到结果可返回。**两种方式使用同一份 Proto 和同一个服务端接口，不需要分别定义同步请求和异步请求。**

### 5.3 从生成的 Stub 进入等待与回调源码

先从已经出现的 `SendMessage` 看：请求是 `SendMessageRequest`，结果是 `SendMessageResponse`。本例 proto 的所有方法都是 **unary RPC**，即一次调用发送一条请求消息并返回一条响应消息；不是只能用一个 TCP 包，也不是一条连接只能执行一次调用。

生成的 `MessagingServiceGrpc` 提供以下三种入口；当前 RpcClientImpl 使用表中的 FutureStub，另外两种用于对照：

| 入口                                                | 调用线程做什么                            | 结果交给谁                                                           |
|---------------------------------------------------|------------------------------------|-----------------------------------------------------------------|
| `newBlockingStub(channel).sendMessage(request)`   | 等结果，成功返回回执，失败抛异常                   | 当前调用者                                                           |
| `newStub(channel).sendMessage(request, observer)` | 发起后不等待远端完成                         | `StreamObserver.onNext` 收响应、`onCompleted` 收正常结束，或 `onError` 收失败 |
| `newFutureStub(channel).sendMessage(request)`     | 立即得到 `ListenableFuture`（稍后取得结果的对象） | Future 完成后读取结果或由监听器处理；立即调用 `get()` 又会等待                         |

服务端也使用 `StreamObserver` 返回结果，但**方法参数里有 observer 不代表业务代码自动转入异步线程执行**。本例 `GrpcMessagingApplication.sendMessage` 在服务端执行线程中调用 Broker，取得结果后再调用 observer；它与远端客户端选择阻塞 Stub 还是异步 Stub 是两件事。

底层可以沿以下本地源码阅读：

```text
生成的 FutureStub.sendMessage（本项目）
  → ClientCalls.futureUnaryCall(channel.newCall(...), request)
    → 返回 ListenableFuture，由客户端网络响应完成它
    → ClientImpl.handleClientFuture 等待，随后检查业务 Status

生成的 BlockingStub.sendMessage（API 对照）
  → ClientCalls.blockingUnaryCall
    → channel.newCall：为这一次调用建立 ClientCall
    → futureUnaryCall：启动调用并取得接收结果的 Future
    → 等待 Future 完成，再返回响应或抛出异常

生成的异步 Stub.sendMessage
  → ClientCalls.asyncUnaryCall
    → 启动 ClientCall，将结果交给调用者提供的 StreamObserver
```

[ClientCalls](../../../sources/grpc-java/stub/src/main/java/io/grpc/stub/ClientCalls.java) 中的阻塞实现使用 `ThreadlessExecutor` 等待并处理本次调用的回调。因而不能把“阻塞调用”画成整个客户端网络层都停止工作。多个线程可通过同一个 Channel 发起并发调用；服务端也可以并发处理不同调用，受线程池和 Broker 内部锁约束。

### 5.4 不在 proto 加 requestId，响应为什么也不会串

假设两个线程共用一个客户端连接，一个发送正文“文章 42 已修改”，另一个发送“文章 73 已修改”。第二次调用先完成时，不能把它的结果交给第一个等待者。

gRPC 使用 HTTP/2。在**一次实际 RPC 尝试**中，请求和响应使用同一条 HTTP/2 流；每条流有 stream ID。网络帧带着该编号，框架据此找到对应的客户端流对象，再把结果交回该次 `ClientCall` 关联的 Future 或回调。

```mermaid
flowchart LR
    subgraph Requests[客户端：发起两次调用]
        Article42Call[文章42的 ClientCall]
        Article73Call[文章73的 ClientCall]
    end
    subgraph Connection[一条 HTTP/2 连接]
        Article42Stream[文章42调用使用的流]
        Article73Stream[文章73调用使用的流]
    end
    subgraph Results[客户端：分别接收结果]
        Article42Result[文章42的 Future 或回调]
        Article73Result[文章73的 Future 或回调]
    end
    Article42Call -->|gRPC 将文章42的请求写入该流| Article42Stream
    Article73Call -->|gRPC 将文章73的请求写入该流| Article73Stream
    Article42Stream -->|gRPC 将该流的响应交给文章42调用的 Future 或回调| Article42Result
    Article73Stream -->|gRPC 将该流的响应交给文章73调用的 Future 或回调| Article73Result
```

图中的流各有自己的编号，不按响应到达先后给调用者分配结果。同步调用等待对应结果，异步调用触发对应回调；**两者都需要关联，区别在怎么等待，而不在有没有关联机制。**

| 对象或编号                   | 负责的事情                    | 不能混作什么                    |
|-------------------------|--------------------------|---------------------------|
| `ManagedChannel`        | 管理到目标服务的连接与调用；可复用连接      | 不保证在整个生命周期里永远只有一条 TCP 连接  |
| `ClientCall`            | 保存一次逻辑调用的方法、监听器、取消与完成状态  | 不是 Broker 的消息记录           |
| HTTP/2 stream ID        | 在一条连接内标识流，帮助将网络帧交给对应调用   | 不是全局业务消息编号，也不是幂等键         |
| `SendReceipt.messageId` | Broker 追加后生成并放入响应正文的消息编号 | 不能用来关联最初的发送请求，因为发请求时它还没生成 |

沿 [NettyClientHandler](../../../sources/grpc-java/netty/src/main/java/io/grpc/netty/NettyClientHandler.java) 的 `createStream`、`onHeadersRead`、`onDataRead` 阅读：发送时分配 stream ID；接收时按 ID 找到 `Http2Stream` 和它关联的 `NettyClientStream.TransportState`，再传递响应头和数据。底层不是按照请求业务正文猜测该唤醒谁。

按实际封装分层看，关联编号的位置如下。这里只表达包含关系，HTTP/2 的 DATA 帧可以拆分或合并 gRPC 消息，不是一条 proto 消息必定对应一个网络帧：

```text
HTTP/2 数据帧
  ├─ 帧头：包含 stream ID，框架先知道这一帧属于哪条流
  └─ DATA 负载：按流拼接，恢复 gRPC 消息边界
       gRPC 消息：[压缩标记 1 字节][消息长度 4 字节][指定长度的消息字节]
       当前未压缩的消息字节：Protobuf 编码的 SendMessageRequest，其中 message 包含 topic、body 等字段
```

响应方向使用同一流编号，负载换成序列化后的 `SendMessageResponse`；客户端再把其中的 `com.xhj.mq.protocol.SendReceipt` 转为 `com.xhj.mq.model.message.SendReceipt`。`UnaryStreamToFuture.onMessage` 先保存收到的响应，`onClose` 再根据最终 gRPC 状态完成 Future：成功交回回执，失败交回异常。因此“收到一段响应字节”和“整个 RPC 已成功完成”也不是同一时刻。

HTTP/2 流编号在**同一连接内**不能重复使用；不同连接可以出现相同编号。它的分配与流对象管理由框架完成，应用不必给每次 unary 请求另加一个全局 `messageId`，也不必为此给所有客户端加分布式锁。

**gRPC 消息本身没有跨重试使用的通用消息 ID。** 上面的五字节前缀只表示压缩标记和消息长度，`stream ID` 在外层 HTTP/2 帧头。如果启用框架重试，一个逻辑调用可能有多个网络尝试；每次成功建流的尝试各用自己的流，最终结果仍交给原调用者。具体对照见 [TCP 重传、gRPC 重试与应用再次调用](#tcp-重传grpc-重试与应用再次调用)。

如果以后采用**双向流式 RPC**，同一条 HTTP/2 流里可以来回发送很多消息。gRPC 保持各方向发送顺序，但不知道应用要把哪些请求与哪些结果一一配对；如果业务允许多个任务同时处理并乱序返回，就可能需要在 proto 中添加自己的请求编号。这与当前一次请求、一次响应的 unary RPC 不同。

### 5.5 stream ID 由谁生成，多线程为什么不会分到相同编号

**客户端发起的 gRPC 调用，由客户端 HTTP/2 连接分配 stream ID。** 它不是构造 proto 请求时生成，也不是创建 Stub 时生成，而是在传输层处理这次实际调用的建流命令时分配。请求与响应沿同一条流传输，服务端不为响应重新分配另一个 ID。

从当前 gRPC Java 的 Netty 实现向下看：

```mermaid
sequenceDiagram
    participant First as 业务线程一
    participant Second as 业务线程二
    participant Queue as WriteQueue
    participant ConnectionEventLoop as 该连接的 EventLoop
    participant Handler as NettyClientHandler
    First->>Queue: 业务线程一向 WriteQueue 提交建流命令
    Second->>Queue: 业务线程二向 WriteQueue 提交建流命令
    Queue->>ConnectionEventLoop: WriteQueue 向 EventLoop 提交 flush 任务
    ConnectionEventLoop->>Handler: EventLoop 按顺序将建流命令交给 Handler 执行
    Handler->>Handler: Handler 调用 createStream 和 incrementAndGetNextStreamId
    Handler->>Handler: Handler 将流编号与本次客户端流状态关联
```

1. [WriteQueue.enqueue / scheduleFlush / flush](../../../sources/grpc-java/netty/src/main/java/io/grpc/netty/WriteQueue.java)：多个调用线程可以入队，实际写操作交给该连接的 EventLoop。队列和调度标记本身使用并发安全机制。
2. [NettyClientHandler.createStream](../../../sources/grpc-java/netty/src/main/java/io/grpc/netty/NettyClientHandler.java)：在 EventLoop 上处理命令，调用 `connection().local().incrementAndGetNextStreamId()` 分配编号。
3. 同一连接的这些分配操作依次执行，所以不需要再让各个业务线程争用一个“全局 stream ID 锁”。这不等于 gRPC 完全不用锁或原子变量，而是**分配这个连接的编号时，使用单线程串行执行来避免并发修改**。

**先区分连接，再区分连接里的流。** 对这里使用 TCP 的 gRPC / HTTP/2 通信，可以分两层理解：

- **TCP 连接层**：在通常的 TCP 通信场景中，用客户端 IP、客户端端口、服务端 IP、服务端端口这四个值，区分同时存在的连接。这就是这里所说的“四元组”。TCP 负责传输字节，不生成或解释 HTTP/2 stream ID。
- **HTTP/2 流层**：一条连接可以承载多次并发 RPC 尝试。HTTP/2 帧头中的 stream ID 用来区分这条连接内的流。请求和响应使用同一条流，因此共享同一个 stream ID。

例如，下面三条连接同时访问同一台服务器，**都可以各自存在 stream ID 为 3 的流**：

| 客户端 IP       | 客户端端口   | 服务端 IP          | 服务端端口 | 该连接中的 stream ID |
|--------------|---------|-----------------|-------|-----------------|
| `192.0.2.10` | `51001` | `198.51.100.20` | `443` | `3`             |
| `192.0.2.11` | `51001` | `198.51.100.20` | `443` | `3`             |
| `192.0.2.10` | `51002` | `198.51.100.20` | `443` | `3`             |

前两行是不同客户端 IP；第一行和第三行则是同一个客户端 IP 使用不同端口建立连接。三条连接各自管理流编号，不需要互相协调。这里的 `3` 只是展示可以重复的编号，不表示每条连接的第一次 RPC 都从 3 开始。

响应返回时，客户端可以按下面的顺序找到等待结果的调用：

```text
响应字节到达某条 TCP 连接
  → 该连接的 HTTP/2 处理器读取帧头中的 stream ID
  → connection().stream(streamId) 找到这条连接中的 Http2Stream
  → 取出该流关联的 NettyClientStream.TransportState
  → 将响应交给本次 ClientCall 的 Future 或回调
```

因此，理解关联关系时可以记成 **“连接 + stream ID → 这次 RPC 尝试”**。源码已经持有连接对象，不需要业务代码再手写一张以 TCP 四元组为键的查找表。一个 `ManagedChannel` 也不一定只对应一条 TCP 连接，编号的范围应看实际 HTTP/2 连接，不能直接扩大到整个 Channel。

HTTP/2 客户端发起的流使用递增的奇数 ID；编号在**同一连接生命周期内**不复用，即使旧流已经关闭，也不能再次使用它的编号。编号用尽后需要使用新连接，不能绕回旧编号。旧连接关闭后，后续新连接即使再次使用相同 TCP 四元组，也有自己独立的流编号；旧调用的关联关系不会自动搬到新连接。

所以，“只在连接内保证编号不冲突”这一理解是对的；“互斥”如果指必须加一把锁，就不准确。当前实现由连接的 EventLoop 串行分配，已经避免了并发分配冲突，无须让所有客户端共同分配全局编号。**stream ID 解决响应交给谁的问题，不解决业务消息是否重复执行的问题。**

[mini-etcd-project](https://github.com/xhjkss/mini-etcd-project) 是自写的 RPC 对照项目。下方链接指向该项目 `master` 分支中的对应源码。其 [`NettyRpcClient`](https://github.com/xhjkss/mini-etcd-project/blob/master/etcd-rpc/src/main/java/com/xhj/etcd/rpc/netty/NettyRpcClient.java) 使用 `clientId = UUID.randomUUID()`，再通过 `AtomicLong messageSequence.incrementAndGet()` 拼出请求编号。可以作如下类比：

| 比较内容         | mini-etcd 当前实现                                                                                                                                      | gRPC Java / Netty 当前实现                          |
|--------------|-----------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------|
| 谁分配请求关联编号    | 客户端 [`nextRpcMessageId`](https://github.com/xhjkss/mini-etcd-project/blob/master/etcd-rpc/src/main/java/com/xhj/etcd/rpc/netty/NettyRpcClient.java) | 客户端 HTTP/2 连接                                   |
| 并发分配怎样避免序号重复 | `AtomicLong` 原子递增，不是手写互斥锁                                                                                                                           | 同一连接的 EventLoop 串行处理建流命令                        |
| 编号在哪一层传输     | 自定义 `RpcMessage.rpcMessageId`                                                                                                                       | HTTP/2 帧头的 stream ID                            |
| 响应如何交给等待者    | 按请求编号找 handler / Future                                                                                                                             | 按连接内 stream ID 找流状态，再通知 ClientCall 的 Future 或回调 |

两者解决了类似的“响应交给谁”问题，但唯一范围和并发实现不相同。仅检查这些方法，不等于已经验证 mini-etcd 的全部超时、重试与连接恢复逻辑。

### 5.6 自写 RPC 的 requestId 加 Future 映射是否合理

沿 mini-etcd 的源码阅读：[`RpcMessage.rpcMessageId`](https://github.com/xhjkss/mini-etcd-project/blob/master/etcd-rpc/src/main/java/com/xhj/etcd/rpc/RpcMessage.java) 标识调用，[`ClientRpcMessageDispatcher.dispatch`](https://github.com/xhjkss/mini-etcd-project/blob/master/etcd-rpc/src/main/java/com/xhj/etcd/rpc/core/ClientRpcMessageDispatcher.java) 用它查找 [`RpcMessageHandlerRegistration`](https://github.com/xhjkss/mini-etcd-project/blob/master/etcd-rpc/src/main/java/com/xhj/etcd/rpc/RpcMessageHandlerRegistration.java)，再调用登记的 handler；[`UnaryRpcMessageHandler`](https://github.com/xhjkss/mini-etcd-project/blob/master/etcd-rpc/src/main/java/com/xhj/etcd/rpc/core/UnaryRpcMessageHandler.java) 把结果写入 `responseFuture`，`await` 等待该 Future。它实际是“编号 → handler → Future”，不是直接查一张 Future 表。

| 处理环节        | mini-etcd 的自写 RPC                            | 当前 gRPC / Netty 路径                                           |
|-------------|----------------------------------------------|--------------------------------------------------------------|
| 网络数据携带的关联标识 | `RpcMessage.rpcMessageId`                    | HTTP/2 帧头的 stream ID                                         |
| 接收时找到对应调用   | `handlerRegistry.get(rpcMessageId)`          | `connection().stream(streamId)` 找到 `Http2Stream`，再取关联的客户端流状态 |
| 完成一元调用的结果   | `UnaryRpcMessageHandler` 完成 `responseFuture` | `UnaryStreamToFuture` 收取响应，并在 `onClose` 检查状态后完成 `GrpcFuture` |
| 同步等待        | `await` 调用 Future 的 `get`                    | `ClientCalls.blockingUnaryCall` 等待本次结果并返回                    |

这是职责对应，不是说两套框架有完全相同的内部结构。mini-etcd 的这些类来自独立项目，MQ 不依赖它们；读者可以通过上面的 GitHub 链接跟进请求编号生成、响应分发和 Future 完成的过程。

请求登记也可以直接保存 Future。例如每条连接分别维护 `requestId2Future`：

```text
发送前：生成本连接内未使用的 requestId，先登记对应 Future
发送时：把 requestId 和请求正文一起编码写入连接
服务端：处理请求，把相同 requestId 写入响应
接收时：按连接及 requestId 找到 Future，移除登记并完成结果
超时或断开：结束相关等待，清理登记；迟到响应不能误交给新的请求
```

这里需要检查的是：

1. **唯一范围**：若所有连接共享一张请求表，不能让不同连接都从零生成编号却只用编号作键；可把连接身份也作为键，或使用共享编号生成器。
2. **并发安全**：并发生成编号可用原子计数器，请求表可用并发 Map；登记、写出失败清理、超时与响应完成之间仍需正确协调，不能只替换容器就认为没有竞态。
3. **先登记再发送**：否则响应可能先到，而请求表里还找不到等待者。
4. **编号复用**：旧响应迟到时不能命中新请求；连接重建要隔离旧请求，计数回绕也必须处理。常用做法是在同一连接生命周期内不复用编号。
5. **完成一次**：超时与正常响应同时到达时，只能有一个结果完成 Future；另一个结果应忽略或记录，不能交给其他调用。

这里的自写 RPC `requestId` 用来把响应交给等待者，作用类似于连接内的 `stream ID`。如果应用重新调用一次，完全可能生成另一个这样的编号，服务端也可能再执行一次。**关联编号要区分不同网络请求；业务幂等键则要把同一次业务的多次尝试认作同一件事。** 判断具体实现时，分别验证上面的响应关联规则与业务去重规则。

## 6. 对象转换、超时和确认：哪些事 gRPC 不替我们做

### 6.1 为什么生成了编解码，还需要对象转换

| 操作      | 输入与输出                                                  | 负责者        |
|---------|--------------------------------------------------------|------------|
| 对象映射    | SDK 的 `model.message.Message` → 协议的 `protocol.Message` | 手写客户端或转换方法 |
| 编码      | 协议消息对象 → Protobuf 字节                                   | 生成代码与框架    |
| 解码      | Protobuf 字节 → 协议消息对象                                   | 生成代码与框架    |
| 服务端对象映射 | 协议消息 → Broker 使用的对象                                    | 手写服务端或转换方法 |

例如 SDK 的 `byte[]` 需要交给协议字段的 `ByteString`，`java.time.Duration` 与协议 `Duration` 也不是同一个 Java 类型。这类映射有明确用途；如果一个处理方法直接使用协议对象就够了，则不必为了分层再创建一套相同字段的 DTO。

本项目只在真正跨模型时转换，不为每个请求再造一层同字段 DTO：

| 位置                                                                                                            | 转换职责                                                    | 不接触什么              |
|---------------------------------------------------------------------------------------------------------------|---------------------------------------------------------|--------------------|
| [ProtocolValueConverter](../common/src/main/java/com/xhj/mq/protocol/converter/ProtocolValueConverter.java)   | 两端共用的 Message、MessageQueue、Duration/Timestamp 值转换       | Broker 配置、线程池和投递状态 |
| [ClientProtocolConverter](../client/src/main/java/com/xhj/mq/protocol/converter/ClientProtocolConverter.java) | 客户端转换器收到响应后构造 `SendReceipt` 和 `MessageView`；将本地异常转为诊断文字 | Broker 内部存储和锁      |
| [BrokerProtocolConverter](../broker/src/main/java/com/xhj/mq/protocol/converter/BrokerProtocolConverter.java) | 服务端转换器将发送回执、消费者领取结果和死信记录组织成协议响应                         | 客户端调度              |

沿 `hello` 的发送完整走一次：

```text
本地 model.message.Message（topic=events，body 为 hello 的字节）
  → ProtocolValueConverter.toProtocolMessage：构造 protocol.Message
  → SendMessageRequest.message：交给生成的 Stub
  → gRPC Protobuf marshaller：生成网络字节
  → 服务端 marshaller：解析成新的 SendMessageRequest
  → GrpcMessagingApplication → DefaultGrpcMessagingActivity → SendMessageActivity
  → Activity 转换正文，调用 SendMessageProcessor.sendMessage
  → Broker 返回 SendReceipt，BrokerProtocolConverter.toProtocolSendReceipt 构造协议发送回执
  → observer.onNext(response) + onCompleted()：发送响应并结束 RPC
  → ProducerImpl 等待协议 Future、检查 response.status
  → ClientProtocolConverter.toSendReceipt 返回 SDK 回执
```

普通业务失败和长任务续期共用 `ChangeInvisibleDurationRequest`：消费者 SDK 携带消费组、领取凭据和不可见时长。失败时传重试间隔，续期时传新的处理时长；Broker 校验当前领取并返回替代凭据，不需要独立的失败上报或剩余时间查询 RPC。FIFO 的再次执行业务发生在 SDK 本地，不构造网络请求；最终耗尽后，才发送 `ForwardMessageToDeadLetterQueueRequest`。其中 `int32 delivery_attempt = 3` 是最终本地次数，生成 Java 的 `int getDeliveryAttempt()` 和 Builder 的 `setDeliveryAttempt(int)`；失败文字为 `string failure = 4`。这些字段直接属于最终请求，没有额外逐次登记接口，也不嵌套一份内部投递状态。 上游还携带 `max_delivery_attempts`；本例由 Broker 配置决定上限，不让请求改写上限，因此不保留这个字段。

例如 Broker 只返回一次消息，SDK 本地依次处理到第 3 次，最终请求报告 3，但服务端的领取进度仍是 1。SDK 结果处理构造请求，`RpcClientImpl.forwardMessageToDeadLetterQueue` 只调用 FutureStub；Application 经 ForwardMessageToDLQActivity 读取最终次数交给 Processor；最终次数写入死信诊断，不覆盖 Broker 的领取次数。这与前文 `MessageView.delivery_attempt` 作为领取响应中的起始值是两个使用时刻。

`BrokerConfig` 只留在服务端，汇集多个 `TopicConfig`、各组的 `SubscriptionGroupConfig`、磁盘存储和总容量。客户端先用 `GetConfigRequest.topic` 指定自己要访问的主题；`GetConfigResponse` 返回该主题的类型、队列数、订阅该主题的组名，以及消费者需要的通用参数，不传全部主题列表、Store、锁或线程池。未知主题由 Broker 拒绝，不会自动创建。`RpcClientImpl` 只执行查询，不把响应保存成连接的固定属性。`TopicRouteManager` 校验并汇集各地址的响应，按 Topic 缓存不可变的 `TopicRouteData`；消费者从订阅 Topic 的路由取得消息类型、队列与期限。这个对象是路由快照，不是带 Store、锁和线程池的客户端版 BrokerConfig。未承载目标 Topic 的节点在 GetConfig 的业务 Status 中返回 TOPIC_NOT_FOUND，路由层只跳过这一明确结果；网络失败照常报告。

消费者 SDK 在 `HeartbeatRequest` 中发送 `consumer_group`、`client_id` 和 `topic`：组名说明使用谁的消费进度，实例编号说明是谁发来的心跳，Topic 说明这个实例处理哪一类消息。Broker 先验证该组确实订阅了这个 Topic，再登记实例或续租。心跳不能创建订阅。客户端查询到组名只是提前校验；即使绕过客户端检查，服务端仍会拒绝未订阅组的领取请求。

失败诊断也有边界：客户端本地可以保留真正的 `Throwable` 及原因链；最终转死信请求和 Broker 的 `DeadLetterRecord.failure` 只保存文字，响应仅返回操作状态。收到远端文字不应伪造成“本地抛出的 IllegalStateException”，否则会误导排错。

### 6.2 超时不代表服务端没有执行

假设生产者发送一条 `hello`：Broker 已经保存 `M1`，但客户端没有在三秒内拿到回执。接下来是 TCP 自己补数据、gRPC 再尝试，还是应用重新调用 `send`？这三种动作由不同的人发起，也可能产生不同的保存结果。

#### `rpcTimeout` 限制的是哪一次等待

本例在创建 `RpcClientImpl` 时传入 `Duration.ofSeconds(3)`；这是**本项目给每次 RPC 设置的等待上限**，不是 gRPC 构造客户端或建立 TCP 连接必须传入的参数。Future 有了这个上限，应用层等待它时就不会因为对端一直不返回而无限占住调用线程。

[`RpcClientImpl.sendMessage` 等协议方法](../client/src/main/java/com/xhj/mq/client/java/rpc/RpcClientImpl.java)每次发起 RPC 前执行 `stub.withDeadlineAfter(timeoutNanos, TimeUnit.NANOSECONDS)`。这行从基础 Stub 派生一个带截止时间的新 Stub，仍然复用原 Channel，还没有发送请求。随后真正调用生成方法；如果本次 RPC 需要等待连接可用，这段时间也占用本次预算，和服务端处理、响应返回用的是同一份时间。连接明确不可用时，也可能在截止前先报错。

- **一个 SDK 方法可能发出多次独立 RPC。** 例如第一次 `Producer.send` 若需要查路由，`GetConfig` 和 `SendMessage` 各设自己的截止时间；不能把三秒理解成整个 `Producer.send` 的总耗时上限。
- **一个 RPC 的框架重试共享原截止时间。** 若另一个工程开启了 gRPC 重试、第一次尝试在第 1 秒失败，后续尝试及等待退避仍要在原来的第 3 秒前结束，不会重新获得三秒。截止时间耗尽后本次调用结束，客户端可能收到 `DEADLINE_EXCEEDED`，本例将它转换为 `ProxyTimeoutException`。

#### TCP 重传、gRPC 重试与应用再次调用

下面假设网络尝试都使用同一条 HTTP/2 连接，`3` 和 `5` 是示意的流编号，不是 MQ 的消息编号：

| 谁决定再发                         | 应用调用了几次          | 网络层怎么体现                                         | Broker 可能执行几次                          |
|-------------------------------|------------------|-------------------------------------------------|----------------------------------------|
| **TCP 重传**：协议栈补发丢失的字节         | 1 次，仍是原来的 RPC 尝试 | 重传原来的 TCP 字节序列范围；接收端 TCP 去重后才把字节交给 HTTP/2       | 不会因为这次 TCP 重传多收到一个 RPC                 |
| **gRPC 自动重试**：框架按条件重放原请求      | 1 次逻辑调用、可有多次尝试   | 第一次用流 `3`，重试用流 `5`；重放的是请求内容，不是旧流的 TCP 字节        | 取决于第一次是否已进入 Broker 业务代码；若两次都进入，就可能执行两次 |
| **应用再次调用**：应用或 SDK 主动再发一个 RPC | 2 次独立调用          | 第一次用流 `3`，第二次用流 `5`；同样的正文也会重新写入连接，占用新的 TCP 字节位置 | 两次请求都到达业务代码时，可能执行两次                    |

区分的是**两份上层请求**，不是“恰好两个 TCP 包”：一份请求可以分成多段发送，不同请求的字节也可以出现在同一个 TCP 段里。如果一次尝试在建流前就失败，它没有线上 `stream ID`；如果重试换了连接，即使编号碰巧相同，也是不同的流。旧响应即使迟到，也只属于旧流，不会被交给新调用。

有些失败发生在请求尚未交到服务端应用代码时，允许框架做透明重试；配置了重试策略时，框架也可能按允许的状态码、次数和剩余期限重新尝试。**当前 MQ 客户端调用了 `disableRetry()`**，不走 gRPC 的重试机制；`withDeadlineAfter` 只设截止时间，不会让框架在超时后自动再发一次。

#### 回到 `hello`：怎样判断要不要重发

- **发送超时。** [`testUncertainSendResultsDoNotAutomaticallyResend`](../example/src/test/java/com/xhj/mq/client/java/rpc/TestGrpcMessaging.java) 在 Broker 保存后暂缓响应：客户端得到超时，Broker 仍保有 `M1`。本例的 SDK 不自动补发。应用如果再次调用 `send`，Broker 可能再保存 `M2`；取消第一次调用不会回滚已完成的保存。
- **Ack 结果请求超时。** 若日志出现 `SDK_RESULT_RPC_RETRY`，是 **MQ SDK** 安排了一次新的结果请求，不是 gRPC 把第一次调用复活。对于 Ack，它只重发确认，不重跑业务监听器；Broker 收到同一已确认凭据的重复 Ack 时可以返回成功。

如果业务需要让两次发送尝试只保存一条，应用应在**第一次发送前**生成业务幂等键，例如 `idempotencyKey = "R1"`，同一次业务重发时继续使用它；Broker 据此检查并记录是否已处理。两次独立业务即使正文相同，也应使用不同的键。如果某个协议把这个键放进请求正文，gRPC 重放请求时会带上原值，**不是由 gRPC 给正文生成或保留了一个通用消息 ID**。当前 MQ 的发送请求没有这个幂等键；`SendReceipt.messageId` 则在 Broker 追加后才生成，客户端超时时可能连它都没有拿到。

记住三条不同的职责：**deadline 管客户端等多久，`连接 + stream ID` 管响应归哪次网络尝试，业务幂等键管服务端要不要重复执行。** MQ 投递、确认和业务幂等的其他边界见[消息投递、确认与失败处理](02-message-delivery.md)。

### 6.3 三种“结束”不要混在一起

| 层次      | 成功是什么                                                | 失败怎样到达调用方                                            |
|---------|------------------------------------------------------|------------------------------------------------------|
| gRPC 调用 | 请求获得正常响应并完成                                          | 断连、取消或 deadline 到期，使 RPC Future 抛出传输异常               |
| MQ 操作   | 响应 `status.code = OK`，且成功字段齐全                        | 业务拒绝写入响应 Status；SDK 检查后抛出 checked ClientException 子类 |
| 消费业务    | MessageListener 返回 SUCCESS，随后 SDK 请求 Ack，Broker 保存确认 | 监听器返回 FAILURE 或抛出异常；SDK 依消息类型安排业务重试或报告失败             |

例如生产者收到 Send 成功，只说明 Broker 已保存消息；不代表消费者已处理。消费者收到 Ack 成功，才知道 Broker 已保存本组确认。

#### 服务端错误、响应状态和 SDK 异常怎样对应

[ProxyException / ProxyExceptionCode](../broker/src/main/java/com/xhj/mq/proxy/common/ProxyException.java) 表达服务端可以识别的拒绝；[GrpcProxyException](../broker/src/main/java/com/xhj/mq/proxy/grpc/v2/common/GrpcProxyException.java) 提供 Proxy gRPC 适配层错误。它们都不作为 Java 对象穿过网络。`ResponseBuilder` 把错误转为协议的 `Code/Status`，`GrpcMessagingApplication.writeResponse` 写回当前接口的响应类型。

SDK 在 [ClientImpl.checkResponseStatus](../client/src/main/java/com/xhj/mq/client/java/impl/ClientImpl.java) 中解释响应：

| 响应 Code                              | SDK 结果                                                   |
|--------------------------------------|----------------------------------------------------------|
| OK                                   | 继续读取成功字段                                                 |
| BAD_REQUEST / INVALID_RECEIPT_HANDLE | BadRequestException；凭据失效用 responseCode 区分，不把所有参数错误当成凭据失效 |
| TOPIC_NOT_FOUND                      | NotFoundException                                        |
| PROXY_TIMEOUT                        | ProxyTimeoutException                                    |
| INTERNAL_SERVER_ERROR / 未识别状态        | InternalErrorException                                   |

这些异常继承 [ClientException](../client/src/main/java/com/xhj/mq/client/apis/ClientException.java)，它继承 `Exception`，不是两端共享的 RuntimeException。responseCode 表示应用响应 Code；远端只传错误信息，不伪造本地 cause。

**没有响应体的传输失败走另一条路。** `ClientImpl.handleClientFuture` 等待 Future，解开其失败原因，在这个公共等待边界内转成 SDK 异常，并保留真实的 gRPC/local cause。这里没有业务响应状态，responseCode 为 -1；不可达/超时仍用 ProxyTimeoutException，其他原生传输失败用 ClientException 保留 cause，不将原生 NOT_FOUND 当成“Topic 不存在”。中断恢复线程中断标记。截止时间不等于业务重试指令，是否重试及重试哪个动作由调用方决定。

这套分层参考 RocketMQ 的 Proxy 异常、协议 Status 和 SDK checked ClientException；本例 Code 数字是自有连续编号，不能拿来连接官方 Broker。

## 7. 在 IDEA 中生成、跳转和调试

### 7.1 从现成测试观察一次调用

关联 `study-code/settings.gradle`，使用 JDK 17，并通过 Gradle 构建、运行测试。先读并运行 [TestGrpcMessaging](../example/src/test/java/com/xhj/mq/client/java/rpc/TestGrpcMessaging.java) 中的 `testTwoProducersAndTwoConsumersUseIndependentThreads`。

建议依次下断点：

1. `ProducerImpl.send0`：看到消息如何进入生成请求；`RpcClientImpl.sendMessage` 发起 FutureStub 调用。
2. `GrpcMessagingApplication.sendMessage`：看到服务端收到的请求与响应出口。
3. `SendMessageProcessor.sendMessage`：观察消息路由、保存和回执。
4. `ProducerImpl.send0` 等待 Future 并检查 Status 的位置：核对消息编号和队列位置如何回到调用方。

客户端与服务端使用不同线程，不能期待 IDE 的单次“步入”自动穿过网络。给两端分别下断点，并观察线程名；暂停所有线程过久可能触发 deadline。普通通信案例在同一 JVM 中使用独立线程，通过 CountDownLatch 稳定观察领取与确认边界；需要验证异常退出及文件锁释放时，运行 [TestBrokerStorage](../example/src/test/java/com/xhj/mq/broker/TestBrokerStorage.java) 中的独立进程恢复案例。

### 7.2 分清三种跳转问题

先检查 JDK 标准类型：如果连 `IOException`、`Path` 或 `Throwable` 的继承关系也无法解析，应先核对模块 SDK，并在保存配置后使用 IDE 的重新索引功能。业务依赖或 Proto 字段不会改变 JDK 类型关系，不应靠改业务代码、复制生成文件来消除这种提示。

| 现象                      | 首先检查什么                                                                               |
|-------------------------|--------------------------------------------------------------------------------------|
| Proto 中引用的消息类型跳不过去      | Protocol Buffers 插件、Proto 文件识别和 import 解析；导入根指向 `common/src/main/proto`，不是生成 Java 目录 |
| Java 中的生成类型爆红           | 是否生成成功、Gradle 是否重新加载、生成源码目录是否被导入                                                     |
| Proto 字段不能直接跳到生成 getter | 这与 Proto 类型引用跳转不同；先进入对应生成类查找 getter，不能把跨语言导航能力当作协议是否有效的判断                            |

本项目存在两类同名枚举：

- `com.xhj.mq.model.message.MessageType`：手写枚举，在 `common/src/main/java` 中，供本地业务与调度使用。
- `com.xhj.mq.protocol.MessageType`：由 `service.proto` 生成，在 `build/generated/sources/proto/main/java` 中，供网络请求、响应使用。

`java_multiple_files = true` 让顶层消息和枚举生成独立 Java 文件；协议枚举是 `MessageType.java`，不是 `MQService.MessageType`。`MQService` 保存该 Proto 文件的描述信息，服务基类和 Stub 则在 `MessagingServiceGrpc` 中。

生成代码更新后仍爆红时，按以下顺序排查：

1. 在 `study-code` 目录运行 `gradle :mini-rocketmq:common:generateProto :mini-rocketmq:example:classes`，先确认生成和编译成功。
2. 在 IDEA 中重新加载 **study-code** Gradle 项目，等待同步与索引完成；确认 `build/generated/sources/proto/main/java` 和 `main/grpc` 都已作为生成源码目录导入。
3. 检查爆红引用的完整包名。Proto 类型引用跳转与 Java 类解析是两件事；本例共用类型已合并到 `service.proto`，标准时间类型仍通过 `google/protobuf/*.proto` 导入，需要 Proto 插件正确识别这些导入。

构建成功只确认编译关系，不代表 IDEA 当前索引和跨语言导航一定正常。生成文件继续放在被忽略的 `build/` 中，不手改、不复制到手写源码目录，也不通过提交 `.iml` 修补本机索引。

### 7.3 连接和线程怎样收尾

本项目的资源通常按以下顺序关闭：消费服务 → 客户端连接 → gRPC 服务端 → Broker。原因是先停止继续发起请求的组件，再关闭它所依赖的通信资源。

`RpcClientImpl` 和 `GrpcServer` 还拥有自行创建的线程资源，关闭时需要一起回收。关闭客户端不会自动关闭远端 Broker。当前示例使用回环地址上的明文通信；跨机器部署需要另行配置监听地址、TLS 与身份验证。`usePlaintext()` 适用于这里的隔离实验。

服务端和客户端对单个完整请求或响应各设置 64MiB 接收上限。这个限制计算整个协议消息，包含正文、领取凭据、队列身份等字段，不是“每条正文可以占满 64MiB”。`BrokerConfig.maxMessageBytes` 限制单条正文，`ReceiveMessageRequest.max_bytes` 限制本批正文字节，两者都不包含全部协议开销；实验配置应给协议字段留出空间。

### 7.4 本地源码链接与示例目录

“已经下载源码”“IDEA 已导入源码模块”“当前模块能解析该类型”是三个不同条件。JavaDoc 的 `{@link 包名.类名#方法}` 使用当前模块的类型解析范围，不会因为目录里存在同名文件就自动建立模块关系。

本例按模块配置不传递的 compileOnly：client 引用官方 SDK/API/协议声明，broker 引用官方 Broker/Proxy/公共类/存储及官方协议声明，example 的测试同时对照两端。common 不反向引用这些实现。官方 Activity 方法签名使用 `apache.rocketmq.v2` 类型，因此 broker 的 compileOnly 也声明官方 `rocketmq-proto`，使方法级 `{@link}` 可以解析；本例线上仍只使用 common 中生成的 `com.xhj.mq.protocol`，没有第二份运行协议。它们只用于编译期的源码对照与 JavaDoc 解析，不进入 runtimeClasspath，不会让演示程序改为运行官方 RocketMQ。

需要点击到仓内可编辑源码时，优先检查 IDEA 是否已经把引用类型关联到本地文件。若点击后进入依赖 Jar，可在 Project Structure → Libraries 中为对应参考库关联本仓的 Sources：

- SDK 实现：`sources/rocketmq-clients/java/client/src/main/java`。
- SDK API：`sources/rocketmq-clients/java/client-apis/src/main/java`。
- Proxy：`sources/rocketmq/proxy/src/main/java`。
- 公共基类：`sources/rocketmq/common/src/main/java`。
- Broker：`sources/rocketmq/broker/src/main/java`。
- 存储：`sources/rocketmq/store/src/main/java`。

这种源码关联只改变导航目标，不要求把整个上游项目加入 MQ 的运行或构建。若项目已经通过本地源码模块建立依赖，也可使用 Provided 范围；同名协议模块按所属目录区分，不凭导入后附加的编号判断。JavaDoc 引用的是类/方法符号，不是磁盘路径，不能仅修改链接文字就保证 IDE 选择了正确来源。

这里不要把 RocketMQ 的整个源码目录标成 MQ 自己的 Source Root，也不要为跳转复制上游类到手写源码目录。模块导航配置与运行依赖是两件事，参考类型并不表示本例采用官方协议或官方 Broker。

示例入口分为两处：

| 目录                                         | 内容                     | 运行方式                                    |
|--------------------------------------------|------------------------|-----------------------------------------|
| `example/src/main/java/com/xhj/mq/example` | Broker、生产者、消费者角色及业务监听器 | 运行对应 `main`；三个入口各自直接使用 Broker 或 SDK API |
| `src/test/java/com/xhj/mq/example`         | TestSdkUsage 完整组装与断言   | JUnit 运行或 Debug                         |

磁盘上已存在的新文件在 IDEA 中没有显示时，先同步磁盘，再重新加载 study-code 的 Gradle 项目，等待索引完成；确认查看的是整个 Project，而不是只包含某一源码集的范围。标准 Java 插件已经提供 main/test 源码根，无需为 example 包单独创建模块或手工标记另一个根目录。编译结果、文件显示和导航目标分别检查，避免把索引或视图问题误当成 Java 代码错误。

## 8. 把使用过程连起来复习

拿到 `SendMessageRequest` 时，你已经处在**协议解码之后、业务处理之前**。服务端要做的是校验并执行发送，而不是再解析一遍网络字节。

拿到 `SendMessageResponse` 时，你知道的是**这次 RPC 返回的业务结果**。消息是否已消费，要继续看消费与确认流程；请求是否会因重发产生重复，要看业务幂等设计。

写 Proto 时，先问“通信双方需要交换哪些数据”，再决定类型和存在性。需要区别未提供与零值时使用 `optional`；需要一组元素时使用 `repeated`；需要多次响应交付时才考虑 `stream`。不要把这些语法当成自动实现业务约束的开关。

最终可以把职责记成四步：**Proto 约定数据，生成代码负责消息读写与调用入口，gRPC/Netty 负责通信，手写 MQ 负责业务行为。** 对象转换只连接真正不同的模型，不能代替业务处理，也不应该复制出没有用途的对象层。

## 参考资料与源码入口

- [Protobuf 字段存在性](https://protobuf.dev/programming-guides/field_presence/)：`optional` 与存在性判断。
- [gRPC Java 基础教程](https://grpc.io/docs/languages/java/basics/)：服务定义、服务实现与客户端 Stub。
- [StreamObserver 源码](../../../sources/grpc-java/stub/src/main/java/io/grpc/stub/StreamObserver.java)：响应次数、结束方式与线程使用约束。
- [ClientCalls 源码](../../../sources/grpc-java/stub/src/main/java/io/grpc/stub/ClientCalls.java)：阻塞及异步调用辅助实现。
- [ServerCalls 源码](../../../sources/grpc-java/stub/src/main/java/io/grpc/stub/ServerCalls.java)：生成服务方法与底层调用的连接。

- [Protobuf 3 语言指南](https://protobuf.dev/programming-guides/proto3/)：字段编号、类型映射、optional 与 repeated。
- [Protobuf 3 语法](https://protobuf.dev/reference/protobuf/proto3-spec/)：service 与 message 的声明位置。
- [gRPC over HTTP/2](https://grpc.github.io/grpc/core/md_doc__p_r_o_t_o_c_o_l-_h_t_t_p2.html)：流编号、请求路径和消息前缀。

- [gRPC 核心概念](https://grpc.io/docs/what-is-grpc/core-concepts/)：同步、异步、四类 RPC 及超时和取消。
- [gRPC Java 生成代码](https://grpc.io/docs/languages/java/generated-code/)：异步、阻塞和 Future Stub。
- [HTTP/2 RFC 9113，第 5 节](https://www.rfc-editor.org/rfc/rfc9113.html#section-5)：流与连接内的流编号。
- [TCP RFC 9293，第 3.4 节](https://www.rfc-editor.org/rfc/rfc9293.html#section-3.4)：TCP 字节序列号与重传。
- [gRPC Deadline 指南](https://grpc.io/docs/guides/deadlines/)与 [gRPC 重试指南](https://grpc.io/docs/guides/retry/)：等待上限、透明重试及重试策略。
- [gRPC A6 重试设计](https://github.com/grpc/proposal/blob/master/A6-client-retries.md)与 [RetriableStream 源码](../../../sources/grpc-java/core/src/main/java/io/grpc/internal/RetriableStream.java)：一次逻辑调用怎样新建重试尝试，以及各次尝试怎样共用截止时间。
- 本地 gRPC 源码：[ClientCalls](../../../sources/grpc-java/stub/src/main/java/io/grpc/stub/ClientCalls.java)、[ClientCallImpl](../../../sources/grpc-java/core/src/main/java/io/grpc/internal/ClientCallImpl.java)、[NettyClientHandler](../../../sources/grpc-java/netty/src/main/java/io/grpc/netty/NettyClientHandler.java)。源码目录供对照；当前 MQ 运行仍使用 Maven Central 的同版本依赖。
