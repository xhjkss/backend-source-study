# mini-canal

对照 Canal `canal-1.1.8` 的核心采集、缓冲、元数据与批次骨架，使用 H2 模拟数据库日志输入，用既有 mini-rocketmq 完成发送和消费。省略 MySQL 复制字节协议、主备、动态配置、管理端口和远程 Canal SDK。

H2 没有提供可直接接入 Canal 的 MySQL binlog/复制订阅接口，`MODE=MySQL` 也不会产生 binlog。本例因此使用 **H2 Trigger＋同事务变更日志表**：让真实 SQL 触发变化记录，再让采集线程独立读取已提交记录。`canal_change_log` 是本例建立的表，不是 H2 自带日志，也不是 MySQL binlog 格式。

这套设施是 **当前 H2 实验的数据源前提**，不是 Canal 内核：未建表或未注册对应 Trigger，就没有这套输入。真实 MySQL 路径由数据库自身提供 binlog，不需要这个 Trigger 和表。解析器命名为 `H2LogParser`，明确其输入是 JSON 行记录；保留上游骨架接口 `BinlogParser`，不把“使用同一 Canal Entry 协议”说成“输入格式相同”。原因、事务边界与格式对照见[第 02 章](study-docs/02-row-change-and-transaction.md)。

## 1. 先区分输入前提与三个处理方向

```text
采集方向（Parser线程）：
业务SQL → H2调用Trigger → 同事务写入canal_change_log → COMMIT
  → H2Connection.dump → H2LogParser.parse → Entry
  → EntryEventSink → EventStore.put

批次方向（MQ发布线程）：
CanalMQStarter → Embedded Server → CanalInstance
  → Meta查订阅/游标 → EventStore.tryGet → Meta登记批次
  → MQ发送 → 成功回调 → Meta移除批次/更新游标 → Store.ack

接收方向（MQ SDK工作线程）：
MQ消息 → AdapterProcessor → OuterAdapter → 目标数据 → SDK确认消费
```

H2 Trigger **只在数据库侧记录日志**；不直接调用 Parser、Store 或 MQ。`CanalController` 启动 Server 与实例；实例启动顺序为 Meta → Store → Sink → Parser。

## 2. 按问题阅读五章

| 章节                                                            | 解决的问题                                                   |
|---------------------------------------------------------------|---------------------------------------------------------|
| [01 Canal 基础与角色](study-docs/01-canal-fundamentals.md)         | 为什么需要 CDC？真实 Canal 与当前模拟各自是什么？哪些是服务、库、数据库配置和业务代码？       |
| [02 从 SQL 到协议事件](study-docs/02-row-change-and-transaction.md) | Trigger、连接、解析器如何分工？日志号与 Entry/Event 的数量关系是什么？提交/回滚影响什么？ |
| [03 缓冲、Meta 与批次](study-docs/03-batch-and-acknowledgment.md)   | 三个序号、位置范围、订阅游标与批次号怎样关联？每项状态由哪条根入口修改？                    |
| [04 MQ 与目标处理](study-docs/04-mq-and-adapter.md)                | 发布线程如何与采集线程协作？两种确认、两侧重试与幂等分别指什么？                        |
| [05 模块、类图与调试](study-docs/05-code-reading.md)                  | 如何对照原源码？模块依赖、实例组装、生命周期和调试入口在哪里？                         |

前三章与源测试不需要运行 MQ。先用[第 01 章的类分类与实例关系](study-docs/01-canal-fundamentals.md#31-骨架不等于所有类都是抽象类)区分接口、公共抽象与具体实现，再用[第 05 章的测试组装说明](study-docs/05-code-reading.md#32-lambda-是业务入口不是给内核补一套测试实现)区分组件组装、业务任务与最终结果。核心类及状态说明同时保留在 Javadoc，可沿 `link` 跳转。

## 3. 模块按源码职责组织

| 模块                                              | 职责                                                     |
|-------------------------------------------------|--------------------------------------------------------|
| `common`                                        | 生命周期；Dml/JSON；协议到Dml转换；复用固定版本协议值对象                     |
| `parse`                                         | ErosaConnection、BinlogParser、AbstractEventParser 的采集骨架 |
| `sink`                                          | EntryEventSink 将 Entry 包装为存储 Event                     |
| `store`                                         | Event/Events；有界 MemoryEventStoreWithBuffer             |
| `meta`                                          | MemoryMetaManager：订阅、确认游标、在途批次                         |
| `instance/core`                                 | CanalInstance 关联核心组件并按序启停                              |
| `server`                                        | 嵌入式订阅/批次服务与 MQStarter                                  |
| `deployer`                                      | CanalController：服务/实例生命周期，不引入配置中心                      |
| `connector/core`、`connector/rocketmq-connector` | MQ发送契约与现有SDK适配                                         |
| `client-adapter`                                | 接收消费回调与目标适配契约                                          |
| `example`                                       | H2 Trigger/连接/解析实现；JUnit组装真实核心与MQ                      |

这12个Java模块中，11个路径对应上游实际Maven模块；当前client-adapter合并了上游部分子模块职责。父项目的聚合节点不是空Java模块。具体POM依据与归并范围见[模块来源说明](study-docs/05-code-reading.md#11-这些是源码模块还是仅仅同名的java包)。

没有独立远程 Canal client 模块：当前源侧使用嵌入式 Java API，跨端传输使用 mini-rocketmq/client。协议库只复用 `CanalEntry`、`Message`、`ClientIdentity`、位置类型，不调用官方 Parser/Server 的处理实现。

## 4. 两个连续实验入口

- [TestH2EventParser](example/src/test/java/com/xhj/canal/example/TestH2EventParser.java)：真实增改删和回滚 → 嵌入式接收端输出；核对操作类型、复合主键、NULL 与新旧值，不检查内部序号或批次容器。
- [TestCanalSynchronization](example/src/test/java/com/xhj/canal/example/TestCanalSynchronization.java)：真实 SQL → Canal → mini-rocketmq/TCP → 目标结果；正常变化正确应用，发送结果不确定、目标首次失败后也最终得到正确目标。

两个类各用自己的 JUnit `@Before/@After`。测试线程一次提交业务任务，再等待接收事件或最终目标；业务、Parser、接收/发布和 SDK 自行推进，不用闩锁逐层放行，也不在 Sink、回执或确认序号旁插观察队列。各角色关系见[线程编排说明](study-docs/05-code-reading.md#33-测试线程只编排角色自己执行)。

Awaitility 只在期限内检查业务结果是否符合预期，不控制执行顺序。测试不包含文章/索引业务。

## 5. 运行

IDEA 关联上一级 `settings.gradle`，使用 JDK 17、Gradle 8.10。刷新后直接运行/调试 JUnit 类或方法。

从 `study-code` 运行：

```powershell
gradle :mini-canal:example:test
```

只执行三个 Canal 功能测试，不运行 MQ 自身的套件。集成测试使用自动分配的回环端口与 JUnit 临时目录；H2 为独立内存库，关闭存活连接后销毁。无需外部数据库或 Docker。

日志配置为 `example/src/test/resources/logback.xml`，报告为 `example/build/reports/tests/test/index.html`。
