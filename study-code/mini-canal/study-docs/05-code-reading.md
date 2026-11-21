# 05 模块、类图与调试：对照核心骨架阅读

当前保留的是固定版Canal的核心职责与调用方向；源码位于`sources/canal`，基线`canal-1.1.8`。H2只替换输入连接与解析，不替代Sink/Store/Meta/Instance。这里给出每个实际类的位置、依赖和运行入口。

## 1. 模块是职责，不是部署进程

```text
common ← store ← sink ← parse
common ← meta
instance/core → parse + sink + meta
server → instance/core + connector/core
deployer → server
connector/rocketmq-connector → connector/core + mini-rocketmq/client
client-adapter → common + mini-rocketmq/client
example/main → parse + common + H2
example/test → deployer + connector具体实现 + client-adapter + MQ broker
```

所有通用核心模块都不依赖H2或MQ SDK。Server只接发送契约；具体连接器和接收模块才用SDK。Broker只在example/test组装。

同名`instance/core`与`connector/core`使用各自group，保留上游目录/模块名，同时避免 Gradle 把两个 core 解析成同一坐标。

协议库是固定版`canal.protocol`的非传递依赖；显式提供protobuf、commons-lang及协议值对象toString所需的轻量common jar，不带入上游Netty/Spring/ZooKeeper。官方parse/server等非传递compileOnly只供Javadoc对照，不运行原框架行为。

### 1.1 这些是源码模块，还是仅仅同名的Java包

以本地固定版本的POM为准，不以文件夹名称猜测。上游[根POM](../../../sources/canal/pom.xml)直接声明18个顶层模块；[instance/pom.xml](../../../sources/canal/instance/pom.xml)、[connector/pom.xml](../../../sources/canal/connector/pom.xml)、[client-adapter/pom.xml](../../../sources/canal/client-adapter/pom.xml)还声明子模块。

| 当前Gradle Java模块                                      | 上游Maven构建模块                         | 对应方式                       |
|------------------------------------------------------|-------------------------------------|----------------------------|
| common、meta、parse、sink、store、server、deployer、example | 根POM中的同名模块                          | 保留选定的职责与构建边界，未复制全部内容       |
| instance/core                                        | instance聚合项目下的core                  | 对应实际子模块，不是普通Java包          |
| connector/core、connector/rocketmq-connector          | connector聚合项目下的两个同名子模块              | 只保留当前发送契约与MQ适配             |
| client-adapter                                       | 上游client-adapter下的common与launcher部分 | 当前合并为一个Java模块，不是一一复制上游聚合项目 |

因此当前有12个Java模块，其中11个路径可直接对应上游实际构建模块。`mini-canal`及Gradle隐含的`instance`、`connector`父项目是组织/聚合节点，不是没有实现内容的Java模块；不要把它们与删除旧源码后留下的空Java包混同。

这也不表示模块里的每个类都完全来自上游同名模块：Dml、MessageUtil原本位于client-adapter/common，当前与DmlCodec归入共享common，供模拟输入、发送边界与接收方使用，不让采集核心反向依赖带MQ SDK的接收模块。H2输入类则属于example适配。

保留多个构建模块，是为了对照已选择的源码边界和检查依赖方向，不是因为每个职责都必须单独建工程。类和包可以在较少的构建模块中组织；那是另一种构建取舍，不能再称构建模块完全对齐。当前省略driver/dbsync、过滤扩展、远程client、监控/管理以及其他连接器和适配器，不复制整个仓库的模块数量。

## 2. 类关系从Controller展开

```mermaid
classDiagram
    CanalController --> CanalServerWithEmbedded: 启动实例
    CanalServerWithEmbedded --> CanalInstanceGenerator
    CanalInstanceGenerator --> AbstractCanalInstance
    AbstractCanalInstance ..|> CanalInstance
    CanalInstance --> CanalEventParser
    CanalInstance --> CanalEventSink
    CanalInstance --> CanalEventStore
    CanalInstance --> CanalMetaManager
    H2EventParser --|> AbstractEventParser
    AbstractEventParser ..|> CanalEventParser
    AbstractEventParser --> ErosaConnection
    AbstractEventParser --> BinlogParser
    AbstractEventParser --> CanalEventSink
    H2Connection ..|> ErosaConnection
    H2LogParser ..|> BinlogParser
    EntryEventSink ..|> CanalEventSink
    EntryEventSink --> CanalEventStore
    MemoryEventStoreWithBuffer ..|> CanalEventStore
    MemoryMetaManager ..|> CanalMetaManager
    CanalMQStarter --> CanalServerWithEmbedded: 订阅与批次
    CanalMQStarter --> CanalMQProducer
```

Controller负责生命周期，Instance负责组件归属，Server负责对外批次，Meta负责进度，Store负责缓冲。它们不是同一职责的多重套壳。

AbstractCanalInstance与原类一样可直接实例化；使用构造器注入替代配置容器，没有为模拟Spring增加空子类。EntryEventSink的原扩展基类只管理未用filter/handler，当前直接保留实际Sink实现。

## 3. 每个运行位置使用什么

| 位置      | 当前类                                                     | 调用方                         |
|---------|---------------------------------------------------------|-----------------------------|
| 数据库回调   | H2RowChangeTrigger                                      | 测试注册，H2执行SQL时调用             |
| 具体输入适配  | H2LogEvent / H2Connection / H2LogParser / H2EventParser | Parser骨架在独立线程中使用            |
| 核心采集与进度 | parse/sink/store/meta/instance/server                   | Controller启动，发布端或源测试使用批次API |
| 启动管理    | CanalController                                         | JUnit组装方                    |
| 发送扩展    | CanalMQProducer / Callback / CanalRocketMQProducer      | MQStarter发布线程               |
| 接收框架    | AdapterProcessor / OuterAdapter契约                       | 已有MQ SDK调用                  |
| 目标业务    | 测试中的OuterAdapter实现与行Map                                 | 处理器调用sync                   |

源业务只写SQL；采集组装方配置实例和输入；接收业务提供目标逻辑。example/main放H2插件不代表所有example类都是业务应用。

当前有控制器，但没有远程Canal读取服务、网络SDK或独立main入口。它是通过JUnit组装运行的嵌入式核心；不要因为类名Server就寻找并不存在的Canal监听端口。

### 3.1 example 不只是“业务类”，它放了输入适配与实验组装

```text
example/src/main
├── simulator/h2：H2 Trigger，数据库侧产生变化记录的前提
└── parse/inbound/h2：连接、记录载体、解释器和具体 EventParser

example/src/test
├── TestH2EventParser：输入真实 SQL，核对嵌入式接收端事件
└── TestCanalSynchronization：组装真实 MQ 和接收方，核对最终目标与失败恢复
```

通用内核不依赖 H2。H2 专用类放在 example，是为了隔离这套实验输入，不表示“只有 example 有实现，其他模块都要业务继承重写”。接口、抽象流程和具体内核的区分，以及 Server/Instance 数量关系见[第 01 章](01-canal-fundamentals.md#31-骨架不等于所有类都是抽象类)。

### 3.2 Lambda 是业务入口，不是给内核补一套测试实现

采集侧直接创建已有 `EntryEventSink`，交给 Parser 与 Instance；Store、Meta 和 Server 也直接使用真实实现，不需要在测试中匿名实现一套 Sink 来观察阶段。

| 现场代码                                | 实际职责                                        | 执行时机                       |
|-------------------------------------|---------------------------------------------|----------------------------|
| 数据库事务任务                             | 使用自己的 Connection 执行 SQL 并决定 commit/rollback | databaseExecutor 的业务线程执行任务 |
| 源侧接收循环                              | 从 Server 领取，转换为接收程序输出并确认                    | canal-source-client 自行循环   |
| OuterAdapter Lambda                 | 按主键更新/删除目标 Map，正常用例保留实际接收事件                 | SDK 消费工作线程调用               |
| 失败用例中的 Producer/OuterAdapter Lambda | 明确使一次发送结果不确定或一次目标处理失败                       | 真实调用到达时触发，没有阶段屏障           |
| destination → canalInstance         | 为当前唯一配置的实例名提供已组装实例                          | Server 启动该实例时调用            |

Lambda 捕获当前作用域的局部变量，测试实例字段则通过当前测试对象访问。具名类也可以通过构造器接收依赖；这里保留简单的一次性业务实现，是为了让业务规则和预期结果位于同一用例。复杂或需要复用的目标逻辑可以写成具名 OuterAdapter，不新增只转发一次的测试工厂。

**创建 Lambda 不会自动启动线程。** 数据库任务由执行器调度，接收端由自己的执行器运行，目标适配器由 SDK 调用。不要把“捕获对象引用”当成“已经开始执行”。

### 3.3 测试线程只编排，角色自己执行

**TestH2EventParser** 直接对应具体输入 `H2EventParser`，不使用容易与集合混淆的 Collection 表达采集；**TestCanalSynchronization** 表达经 Canal、MQ 到目标的同步场景。

“编排线程”是运行 JUnit 测试方法的线程，相当于实验入口 main。它启动组件、提交一次完整业务任务、等待最终结果，不在每条 SQL 后检查内部阶段，更不逐批调用领取、确认和放行。

| 角色    | 源侧功能测试                        | 完整链路功能测试                     |
|-------|-------------------------------|------------------------------|
| 源业务   | 独立 h2-business 线程，自持事务连接      | 同左                           |
| 采集    | H2EventParser 启动自己的 Parser 线程 | 同左                           |
| 源事件接收 | 独立接收端自行循环 getWithoutAck/ack   | MQStarter 自行领取、发送和确认         |
| MQ 处理 | 不启动 MQ                        | Broker gRPC 请求线程与 SDK 接收线程   |
| 目标处理  | 接收程序输出 Dml 列表                 | SDK 工作线程调用 OuterAdapter 更新目标 |
| 测试断言  | 实际接收事件的类型、主键、NULL 和新旧值        | 正常目标结果、故障发生后的最终正确结果          |

数据始终走 H2 → Parser → Sink → Store → 接收端或 MQ 发布器。没有额外队列从 Sink 旁边截取事件交给测试，目标收到的事件才是结果。业务线程自持连接；环境连接仅建表、注册 Trigger 和维持内存库。

正常输入一次包含新增、修改、回滚和删除。最终验收同时检查目标确实收到了三种已提交事件，以及删除后的目标为空，避免“目标本来就是空的”也被当作成功。失败用例核对最终行和值以及故障已触发，不断言内部批次、确认序号、线程名或精确重发次数。

异步结果通过 Awaitility 等待：

```java
await().atMost(WAIT).untilAsserted(() -> assertEquals(expectedId2RowMap, id2RowMap));
```

它在期限内重复检查结果，不控制业务线程或中间层。源侧接收循环在没有消息时的短暂轮询退让，是客户端运行机制，不是测试固定睡一段时间后认定成功。

只有明确研究某个竞态、背压或并发契约时，才需要针对该问题设置屏障；普通功能样例不把每个内部状态变成测试关卡。锁、通知、序号和批次的知识由第 03 章与 Javadoc 解释，不能与应用接入代码混在一起。

## 4. 固定源码对照表

| 本地实现                                                                                                                                                                                                           | 上游入口                                                                                                                                                                                                                                                                  | 保留职责                                          |
|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------|
| [AbstractCanalLifeCycle](../common/src/main/java/com/xhj/canal/common/AbstractCanalLifeCycle.java)                                                                                                             | [原类](../../../sources/canal/common/src/main/java/com/alibaba/otter/canal/common/AbstractCanalLifeCycle.java)                                                                                                                                                          | 启停状态                                          |
| [AbstractEventParser](../parse/src/main/java/com/xhj/canal/parse/inbound/AbstractEventParser.java)                                                                                                             | [原类](../../../sources/canal/parse/src/main/java/com/alibaba/otter/canal/parse/inbound/AbstractEventParser.java)                                                                                                                                                       | 构造源连接/解析器、独立dump线程、提交Sink                     |
| [ErosaConnection](../parse/src/main/java/com/xhj/canal/parse/inbound/ErosaConnection.java)、[BinlogParser](../parse/src/main/java/com/xhj/canal/parse/inbound/BinlogParser.java)                                | [原连接接口](../../../sources/canal/parse/src/main/java/com/alibaba/otter/canal/parse/inbound/ErosaConnection.java)、[原解析接口](../../../sources/canal/parse/src/main/java/com/alibaba/otter/canal/parse/inbound/BinlogParser.java)                                            | 连接与解释分离，删seek/GTID等未用重载                       |
| [H2LogParser](../example/src/main/java/com/xhj/canal/parse/inbound/h2/H2LogParser.java)                                                                                                                        | [原解析接口](../../../sources/canal/parse/src/main/java/com/alibaba/otter/canal/parse/inbound/BinlogParser.java)、[原事件转换器](../../../sources/canal/parse/src/main/java/com/alibaba/otter/canal/parse/inbound/mysql/dbsync/LogEventConvert.java)                              | 对齐源记录转 Entry 职责；输入改为 JSON，不实现 MySQL binlog 协议 |
| [EntryEventSink](../sink/src/main/java/com/xhj/canal/sink/entry/EntryEventSink.java)                                                                                                                           | [原类](../../../sources/canal/sink/src/main/java/com/alibaba/otter/canal/sink/entry/EntryEventSink.java)                                                                                                                                                                | Entry→Event→Store                             |
| [CanalEventStore](../store/src/main/java/com/xhj/canal/store/CanalEventStore.java)、[MemoryEventStoreWithBuffer](../store/src/main/java/com/xhj/canal/store/memory/MemoryEventStoreWithBuffer.java)             | [原接口](../../../sources/canal/store/src/main/java/com/alibaba/otter/canal/store/CanalEventStore.java)、[原实现](../../../sources/canal/store/src/main/java/com/alibaba/otter/canal/store/memory/MemoryEventStoreWithBuffer.java)                                           | 有界缓冲、三序号、范围、确认/回退                             |
| [Event](../store/src/main/java/com/xhj/canal/store/model/Event.java)、[Events](../store/src/main/java/com/xhj/canal/store/model/Events.java)                                                                    | [原Event](../../../sources/canal/store/src/main/java/com/alibaba/otter/canal/store/model/Event.java)、[原Events](../../../sources/canal/store/src/main/java/com/alibaba/otter/canal/store/model/Events.java)                                                             | 存储事件与一次读取结果，删raw副本/统计                         |
| [CanalMetaManager](../meta/src/main/java/com/xhj/canal/meta/CanalMetaManager.java)、[MemoryMetaManager](../meta/src/main/java/com/xhj/canal/meta/MemoryMetaManager.java)                                        | [原接口](../../../sources/canal/meta/src/main/java/com/alibaba/otter/canal/meta/CanalMetaManager.java)、[原实现](../../../sources/canal/meta/src/main/java/com/alibaba/otter/canal/meta/MemoryMetaManager.java)                                                              | 订阅、游标、批次范围与顺序确认                               |
| [CanalInstance](../instance/core/src/main/java/com/xhj/canal/instance/core/CanalInstance.java)、[AbstractCanalInstance](../instance/core/src/main/java/com/xhj/canal/instance/core/AbstractCanalInstance.java)  | [原接口](../../../sources/canal/instance/core/src/main/java/com/alibaba/otter/canal/instance/core/CanalInstance.java)、[原实现](../../../sources/canal/instance/core/src/main/java/com/alibaba/otter/canal/instance/core/AbstractCanalInstance.java)                         | 四组件归属与依赖次序                                    |
| [CanalServerWithEmbedded](../server/src/main/java/com/xhj/canal/server/embedded/CanalServerWithEmbedded.java)                                                                                                  | [原类](../../../sources/canal/server/src/main/java/com/alibaba/otter/canal/server/embedded/CanalServerWithEmbedded.java)                                                                                                                                                | 通过Instance找到Meta/Store，不在Server维护另一份批次        |
| [CanalController](../deployer/src/main/java/com/xhj/canal/deployer/CanalController.java)                                                                                                                       | [原类](../../../sources/canal/deployer/src/main/java/com/alibaba/otter/canal/deployer/CanalController.java)                                                                                                                                                             | Server与实例启停，省略扫描/主备                           |
| [CanalMQStarter](../server/src/main/java/com/xhj/canal/server/CanalMQStarter.java)                                                                                                                             | [原类](../../../sources/canal/server/src/main/java/com/alibaba/otter/canal/server/CanalMQStarter.java)                                                                                                                                                                  | 独立领取、发送与源反馈                                   |
| [CanalMQProducer](../connector/core/src/main/java/com/xhj/canal/connector/core/spi/CanalMQProducer.java)、[Callback](../connector/core/src/main/java/com/xhj/canal/connector/core/util/Callback.java)           | [原发送接口](../../../sources/canal/connector/core/src/main/java/com/alibaba/otter/canal/connector/core/spi/CanalMQProducer.java)、[原回调](../../../sources/canal/connector/core/src/main/java/com/alibaba/otter/canal/connector/core/util/Callback.java)                     | 发送契约和commit/rollback反馈                        |
| [CanalRocketMQProducer](../connector/rocketmq-connector/src/main/java/com/xhj/canal/connector/rocketmq/producer/CanalRocketMQProducer.java)                                                                    | [原类](../../../sources/canal/connector/rocketmq-connector/src/main/java/com/alibaba/otter/canal/connector/rocketmq/producer/CanalRocketMQProducer.java)                                                                                                                | 具体发送；替换成现有mini SDK                            |
| [MessageUtil](../common/src/main/java/com/xhj/canal/client/adapter/support/MessageUtil.java)、[Dml](../common/src/main/java/com/xhj/canal/client/adapter/support/Dml.java)                                      | [原转换](../../../sources/canal/client-adapter/common/src/main/java/com/alibaba/otter/canal/client/adapter/support/MessageUtil.java)、[原Dml](../../../sources/canal/client-adapter/common/src/main/java/com/alibaba/otter/canal/client/adapter/support/Dml.java)          | Entry转目标模型，当前按行拆分并保留完整旧行                      |
| [AdapterProcessor](../client-adapter/src/main/java/com/xhj/canal/adapter/launcher/loader/AdapterProcessor.java)、[OuterAdapter](../client-adapter/src/main/java/com/xhj/canal/client/adapter/OuterAdapter.java) | [原处理器](../../../sources/canal/client-adapter/launcher/src/main/java/com/alibaba/otter/canal/adapter/launcher/loader/AdapterProcessor.java)、[原接口](../../../sources/canal/client-adapter/common/src/main/java/com/alibaba/otter/canal/client/adapter/OuterAdapter.java) | 目标调用，读取/确认/重试交给已有MQ SDK                       |

协议值对象直接复用：[Message](../../../sources/canal/protocol/src/main/java/com/alibaba/otter/canal/protocol/Message.java)、[ClientIdentity](../../../sources/canal/protocol/src/main/java/com/alibaba/otter/canal/protocol/ClientIdentity.java)、[PositionRange](../../../sources/canal/protocol/src/main/java/com/alibaba/otter/canal/protocol/position/PositionRange.java)、[EntryProtocol](../../../sources/canal/protocol/src/main/java/com/alibaba/otter/canal/protocol/EntryProtocol.proto)。

H2输入类是明确的适配实现，不把它们宣传为原MysqlEventParser。精简了事务缓冲/GTID、raw与字节容量、过滤插件、主备、动态管理与远程接入。保留的关系可逐层对照，未保留能力也不通过空类冒充。

### 4.1 类链接、方法链接和输入适配的区别

JavaDoc的`{@link}`引用Java符号，不是仅凭仓库目录就能解析的路径。当前核心模块通过固定1.1.8的编译期引用类型，链接上游类及具体方法；H2输入适配补充的parse/common引用同样是非传递compileOnly，不进入运行时。

读方法注释时区分：

- **上游方法**：类与真实签名都能对应，例如Meta.addBatch、Server.getWithoutAck与Store.tryGet。
- **职责或构造适配**：链接到真正的来源入口，同时写明契约差异。比如本例MQStarter.start()参考上游start(String)，本例stop()对应上游外层destroy()；不能给原类编造一个stop()链接。
- **模拟输入**：H2Connection 对照 MysqlConnection/ErosaConnection 的连接与 dump 职责；H2LogParser 对照 BinlogParser/LogEventConvert 的“源记录转 Entry”职责，解释 JSON 而非 MySQL 二进制事件。BinlogParser 是保留的上游骨架接口名，不是 H2 输入格式说明。数据库侧的 Trigger＋变更表是本实验额外准备的源设施，真实 Canal 不要求创建它们。
- **本例新增工具/载体**：DmlCodec、H2LogEvent和数据库Trigger不强找Canal同名类。Trigger链接H2自己的接口。

Dml、MessageUtil、OuterAdapter、AdapterProcessor 的注释使用完整 Java 类型链接，例如`{@link com.alibaba.otter.canal.client.adapter.support.Dml}`。Gradle以`compileOnly files(...)`引用本地固定版`client-adapter/common/src/main/java`与`client-adapter/launcher/src/main/java`，为这些注释提供真实声明；需要的CommonMessage等引用由非传递的connector.core编译期依赖提供。

这些原源码目录没有加入本例的`sourceSets.main.java`，不作为本例业务源码编译，不进入运行时，也没有复制或伪造原类。这些目录提供编译期符号，当前运行实验不需要构建整套上游框架。

源码导航需先初始化仓库中的 Canal 源码，再刷新 Gradle 以加载编译期引用。在仓库根目录执行：

```shell
git submodule update --init sources/canal
```

这只准备源码对照，不编译上游 Canal 工程。这里不把`{@code sources/canal/...}`文件路径冒充可点击的Java类型链接；文档表格中的文件链接仍可用于直接阅读完整原文件。

`{@link}`能被Javadoc解析，说明引用的类型/成员存在；IDE里查看原实现还取决于对应源码是否关联。源码仓库已经拉取，不等于IDE已经把其所有Maven模块导入或加入当前模块的解析范围。

## 5. 测试与断点顺序

### 5.1 先读 TestH2EventParser：SQL 到接收事件

1. setUp 准备表/Trigger，直接组装真实 Parser、Sink、Store、Meta、Instance、Server。
2. 嵌入式接收端在自己的线程持续领取并确认；测试不安排每一次接收动作。
3. 业务线程执行增改删与回滚，测试等待实际接收事件符合预期。
4. 需要理解内核时再沿 H2Connection.dump、H2LogParser.parse、EntryEventSink.sink 和 Server 的批次方法下断点，不把这些断点变成测试必须等待的同步条件。

### 5.2 再读 TestCanalSynchronization：源变化到最终目标

正常用例启动真实发布器、消费者，提交完整业务任务，等待目标处理结果。失败用例在发送与目标业务入口各制造一次失败，等待最终目标与输入一致。

完整链位于两个类的 Javadoc；状态变化与根入口集中在[第 03 章](03-batch-and-acknowledgment.md)。两个类共有三个功能用例，方法名与验收动作对应：

| 方法                                                                        | 输入与预期结果                      |
|---------------------------------------------------------------------------|------------------------------|
| TestH2EventParser.testCaptureCommittedChanges                             | SQL 提交/回滚后，接收端只得到已提交事件及正确行值  |
| TestCanalSynchronization.testSynchronizeCommittedChanges                  | 已提交增改删经 MQ 到达目标，回滚修改不成为目标事件  |
| TestCanalSynchronization.testSynchronizeChangesAfterSendAndTargetFailures | 发送结果不确定与目标首次处理失败后，最终目标行和值仍正确 |

这些是业务功能验收，不把所有内核分支拆成应用样例。

## 6. 生命周期、可移植性与运行

| 资源                   | 所有者与结束方式                                     |
|----------------------|----------------------------------------------|
| H2环境连接               | 测试最后关闭；所有存活连接结束后内存库销毁                        |
| H2业务事务连接             | 业务工作任务创建并关闭，不交给编排线程执行事务                      |
| 业务/源客户端执行器           | JUnit拥有，结束时shutdownNow并有界等待；接收循环自行处理中断退出     |
| H2采集连接/已解析集合         | H2Connection，Parser线程disconnect关闭；集合仅本次运行    |
| Parser线程/行解释器        | AbstractEventParser，stop中断/join，finally停止解释器 |
| Store、Sink、Meta      | Instance按序启动、反序停止                            |
| 实例注册                 | Server/Controller；Controller关闭时收回实例          |
| MQ发布线程               | MQStarter；不代替组装方关闭Controller/SDK             |
| MQ消费者/连接/Broker/gRPC | 集成测试组装方依所有权关闭，目录由JUnit临时管理                   |

IDEA关联`study-code/settings.gradle`，JDK17、Gradle8.10，刷新后可直接点击JUnit调试。命令与报告见[README](../README.md)。只执行三个Canal功能测试，不跑MQ自身套件；自动分配回环端口，不绑定机器路径和固定日期。

当前使用内存Store/Meta，不宣称持久订阅恢复或多个源订阅的独立广播。H2日志输入的已解析集合也不提供跨进程恢复；MQ磁盘状态仍由既有Broker实现负责。
