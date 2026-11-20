# mini-rocketmq

对照 RocketMQ 服务端和 Java SDK 的核心职责，实现一个可运行、可调试的学习 MQ：生产者经 gRPC/TCP 发送消息，Broker 保存日志与消费进度，消费者 SDK 自动领取并调用业务监听器。

源码对照采用 RocketMQ `rocketmq-all-5.5.1` 和 Java SDK `java-5.2.2`。学习实现使用自己的精简协议与 JSON 磁盘编码；机制和类职责可以对照阅读，不能直接连接官方 Broker 或读取它的磁盘文件。

## 1. 按顺序阅读

前五篇组成主线，第六篇是进程实验的选读专题。

| 顺序 | 文档 | 本篇需要弄懂的问题 |
|---|---|---|
| 01 | [MQ 基础](study-docs/01-mq-fundamentals.md) | 为什么有生产者、Broker、消费者；Topic、Queue、消费者组与消息组分别是什么 |
| 02 | [消息投递、确认与失败处理](study-docs/02-message-delivery.md) | Message 从哪里来；发送回执与领取凭据为何分开；谁重试什么，何时转死信 |
| 03 | [gRPC 使用](study-docs/03-grpc-usage.md) | Proto 生成什么；请求响应怎样关联；同步/异步、超时和重试如何区分 |
| 04 | [类、线程与完整调用过程](study-docs/04-mq-framework.md) | 从应用入口沿 RPC、Processor、SDK 和动态模型走一遍，并与 RocketMQ 源码对照 |
| 05 | [磁盘存储与恢复](study-docs/05-disk-storage.md) | CommitLog、ConsumeQueue、检查点各存什么；提交与崩溃恢复怎样配合 |
| 选读 06 | [ProcessInstance 进程工具](study-docs/06-process-instance.md) | 为什么强制结束 JVM 要单独启动进程；输出管道、等待和资源回收怎样组织 |

## 2. 先运行三个角色

在 IDEA 中关联上级 `study-code/settings.gradle`，使用 JDK 17，并让 Gradle 执行构建和测试。构建基准为 Gradle 8.10；脚本不依赖开发者的安装目录。

分别运行以下三个 `main`，每个入口直接使用 SDK 或 Broker API，没有额外的 Example 对象转发层：

1. [BrokerExample](example/src/main/java/com/xhj/mq/example/broker/BrokerExample.java)：配置 Topic、订阅和磁盘目录，启动网络服务。
2. [PushConsumerExample](example/src/main/java/com/xhj/mq/example/consumer/PushConsumerExample.java)：创建并启动消费者，业务由 [TextMessageListener](example/src/main/java/com/xhj/mq/example/consumer/TextMessageListener.java) 处理。
3. [ProducerNormalMessageExample](example/src/main/java/com/xhj/mq/example/producer/ProducerNormalMessageExample.java)：每次运行发送一条 `hello`。

三个入口共用 `127.0.0.1:50051`、普通 Topic `notifications` 和消费者组 `notification-printer`，不读取命令行参数。先保持 Broker 运行，再启动消费者；可以反复启动生产者，按 `messageId` 对照两边日志。控制台格式由 [logback.xml](example/src/main/resources/logback.xml) 配置，日志含义见[按日志跟踪一条消息](study-docs/04-mq-framework.md#按日志跟踪一条消息)。结束实验时先停止消费者，再停止 Broker。

Broker 使用**当前工作目录**下的 `data/example-broker`，重启后会恢复旧消息和进度；使用前确认工作目录一致、50051 未被另一实例占用。检查点格式标识固定为 `123`。如果已有目录结构不被当前实现接受，应保留并显式处理旧数据，或备份后使用新目录；不要只改 JSON 数字来冒充迁移，也不会自动清空旧数据。

## 3. 再从测试进入实现

测试统一位于 `example/src/test`。点击 JUnit 方法旁的运行/调试按钮，先看准备步骤和断言，再沿方法 Javadoc 的 `link` 向下走。

| 入口 | 先观察什么 |
|---|---|
| [TestSdkUsage](example/src/test/java/com/xhj/mq/example/TestSdkUsage.java) | 程序员如何直接组织 Broker、生产者、消费者和业务回调 |
| [TestMessageConsumption](example/src/test/java/com/xhj/mq/client/java/impl/consumer/TestMessageConsumption.java) | 成功处理、确认和缓存释放的时点，以及普通消费的并发 |
| [TestGrpcMessaging](example/src/test/java/com/xhj/mq/client/java/rpc/TestGrpcMessaging.java) | 独立生产/消费线程经真实 TCP 通信；消息组字段的完整跨端链 |
| [TestFifoMessageConsumption](example/src/test/java/com/xhj/mq/client/java/impl/consumer/TestFifoMessageConsumption.java) | 消息组内完成链、本地重试、最终死信和跨批限制 |
| [TestBrokerStorage](example/src/test/java/com/xhj/mq/broker/TestBrokerStorage.java) | 正常重开、磁盘失败和强制结束 JVM 后的恢复 |

延迟、多 Topic、多消费者组、多 Broker、协议和关闭案例按知识顺序列在[配置与测试入口](study-docs/04-mq-framework.md#6-配置与测试入口)。进程级实验只用于异常退出与恢复；普通多角色通信使用同一 JVM 内的独立线程与真实网络连接。

## 4. 模块与关键对象

```text
client → common ← broker
example → client + broker
```

- `common`：共享值对象和唯一一份 [service.proto](common/src/main/proto/service.proto)。Java/gRPC 生成文件位于 `common/build/generated/sources/proto/main/`，由构建生成，不纳入 Git。
- `client`：SDK API、路由、RPC 客户端和消费调度；不依赖 Broker、磁盘存储或服务端异常。
- `broker`：gRPC Activity、请求 Processor、消费状态与磁盘存储；不依赖 SDK。
- `example`：三个应用入口和跨端 JUnit 案例。

读调用链时，先区分这些对象：

| 对象 | 核心职责 |
|---|---|
| [ClientManagerImpl](client/src/main/java/com/xhj/mq/client/java/impl/ClientManagerImpl.java) | 按地址管理 RPC 客户端，借助 TopicRouteManager 查路由 |
| [ProducerImpl](client/src/main/java/com/xhj/mq/client/java/impl/producer/ProducerImpl.java) | 选择目标 Broker，发送并解释保存回执 |
| [GrpcMessagingApplication](broker/src/main/java/com/xhj/mq/proxy/grpc/v2/GrpcMessagingApplication.java) | 实现生成的服务接口，调用 Activity 并写回响应 |
| [BrokerController](broker/src/main/java/com/xhj/mq/broker/BrokerController.java) | 组装 Processor、协调共享状态与存储生命周期 |
| [PushConsumerImpl](client/src/main/java/com/xhj/mq/client/java/impl/consumer/PushConsumerImpl.java) | 管理接收线程、业务工作池、定时器和关闭流程 |
| [ProcessQueueImpl](client/src/main/java/com/xhj/mq/client/java/impl/consumer/ProcessQueueImpl.java) | 保存已领取的本地缓存，并处理业务结果、请求重试和释放 |
| [ConsumeService / ConsumeTask](client/src/main/java/com/xhj/mq/client/java/impl/consumer/ConsumeService.java) | 消费服务组织提交，Callable 只执行一次业务并返回结果 |
| [DefaultMessageStore](broker/src/main/java/com/xhj/mq/store/DefaultMessageStore.java) | 用日志、队列索引和检查点保存原消息及各组消费事实 |

每个 Broker 可承载多个 Topic；Topic 与消费者组显式多对多订阅，消息类型和队列数属于 Topic。不同组共享正文、独立维护进度；同组实例竞争领取。多个 Broker 使用不同目录，各自保存自己的记录，固定地址路由不提供副本接管。能力及条件集中见[当前实现能保证到哪里](study-docs/01-mq-fundamentals.md#5-当前实现能保证到哪里)。
