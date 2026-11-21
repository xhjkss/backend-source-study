# 01 Canal 基础与角色：先知道谁负责什么

业务应用把一行数据改了，另一份缓存或目标数据却不会自动变化。**Canal 的工作是发现数据库变化，解析成事件，供接收程序使用。** 更新目标数据的仍是接收程序。

本章不要求先学 MQ；先建立数据库、采集框架和使用者之间的关系。

## 1. 为什么需要 CDC

CDC（Change Data Capture）指捕获数据库变化。它解决“哪些数据发生了变化”，不是代替数据库保存业务状态。

| 角色    | 操作                                      |
|-------|-----------------------------------------|
| 源业务应用 | 向数据库执行 INSERT / UPDATE / DELETE 并决定事务提交 |
| 数据库   | 保存当前数据，产生相应日志                           |
| Canal | 读取/解析日志，缓冲事件，管理接收方的读取批次                 |
| 接收程序  | 根据事件更新自己的数据                             |

业务代码直接同时更新数据库和所有目标，会遇到第二步失败以及新增接收方需要修改写入逻辑的问题。定时 SELECT 业务表能看到当前值，却不天然知道哪些行刚改变，尤其无法从当前表找到已删除行。读取变化日志则保留了变化证据。

CDC 主要捕获数据库变化，MQ 主要负责生产者与消费者之间的消息交接。Canal 自身也有事件缓冲、领取和确认，并不是只有 MQ 才有这些能力。二者组合时，Canal 的批次确认表示“事件已交给 MQ”，MQ 的消费确认表示“接收程序已完成消息处理”，详见本章第 7 节。

## 2. 真实 Canal 怎样取得变化

MySQL binlog 是变化日志；常见行变更采集使用 ROW 格式。Canal 通过 MySQL 复制交互协议请求日志，解析原始字节，得到事务与行变化事件。它不是监听 Java DAO 方法，也不要求业务应用每次调用 Canal。

源码入口：[官方 README](../../../sources/canal/README.md)。理解时区分：

- 业务表保存当前行，日志描述发生过的变化。
- 业务主键定位一行，日志位置定位一次变化所在的输入位置。
- 采集读到哪里与接收方确认到哪里是两个进度，接收方可以落后。

## 3. 核心组件各自解决什么问题

```mermaid
flowchart LR
    DB[数据库日志] -->|dump 原始记录| Parser[Parser 解析]
    Parser -->|协议 Entry| Sink[Sink 入存储桥]
    Sink -->|Event| Store[EventStore 有界缓冲]
    Server[Server 批次入口] -->|领取和确认| Store
    Server -->|订阅 游标 批次| Meta[MetaManager]
    Instance[CanalInstance] -.-> Parser
    Instance -.-> Sink
    Instance -.-> Store
    Instance -.-> Meta
```

| 组件         | 必要职责                           | 当前核心类                       |
|------------|--------------------------------|-----------------------------|
| Parser     | 建源连接、解释记录、提交解析结果               | AbstractEventParser + 具体源实现 |
| Sink       | 将解析结果组织成存储事件再写入                | EntryEventSink              |
| Store      | 缓冲采集与读取速度差异，区分写入/领取/确认         | MemoryEventStoreWithBuffer  |
| Meta       | 保存源订阅、已确认游标和未确认批次范围            | MemoryMetaManager           |
| Instance   | 将上述组件绑定到一个 destination 并管理生命周期 | AbstractCanalInstance       |
| Server     | 校验订阅，经 Instance 调用 Meta/Store  | CanalServerWithEmbedded     |
| Controller | 管理 Server 和实例启停                | CanalController             |

`destination` 命名一组采集实例组件，不是 MQ Topic，也不必是一张表。`ClientIdentity` 标识该实例的源读取订阅，不是 MQ 消费者组。

### 3.1 骨架不等于“所有类都是抽象类”

这里的“骨架”指稳定的职责、对象关系和处理阶段，不是只有接口或空方法。当前类可以分成四类：

| 类型        | 当前例子                                                                                | 使用方怎样使用                                 |
|-----------|-------------------------------------------------------------------------------------|-----------------------------------------|
| 接口契约      | ErosaConnection、BinlogParser、OuterAdapter                                           | 选择已有实现，或在输入/目标确实不同时提供实现                 |
| 公共流程抽象    | AbstractEventParser                                                                 | 复用线程、连接生命周期和提交 Sink 的流程，具体源提供连接与解释器     |
| 已经完成的内核实现 | EntryEventSink、MemoryEventStoreWithBuffer、MemoryMetaManager、CanalServerWithEmbedded | 直接创建、配置、组装，不必每个业务重写                     |
| 具体发送实现    | CanalRocketMQProducer                                                               | 注入已有 mini-rocketmq Producer 与 Topic 后使用 |

例如 [MemoryEventStoreWithBuffer](../store/src/main/java/com/xhj/canal/store/memory/MemoryEventStoreWithBuffer.java) 已经实现容量等待、写入、领取、确认和回退；[MemoryMetaManager](../meta/src/main/java/com/xhj/canal/meta/MemoryMetaManager.java) 已经实现订阅和批次进度管理。它们不是留给业务补齐的空架子。

[AbstractCanalInstance](../instance/core/src/main/java/com/xhj/canal/instance/core/AbstractCanalInstance.java) 虽然名称带 Abstract，实际声明为普通 `class`，可以直接创建；这一命名沿用上游。不要仅凭类名判断是否需要写子类。

### 3.2 哪些变化只需要配置，哪些才需要适配实现

| 变化                   | 应调整的位置                                    | 不必做什么                                 |
|----------------------|-------------------------------------------|---------------------------------------|
| 增加一张使用同样日志格式的 H2 业务表 | 建表、注册对应 Trigger，接收方配置或实现目标处理规则            | 不必为每张表新建 Parser、Store、Meta 或 Server 类 |
| 源记录的读取方式不同           | 选择或实现 ErosaConnection，由具体 EventParser 提供它 | 不把连接逻辑放进 Store/Meta                   |
| 源记录格式不同              | 选择或实现 BinlogParser，将新输入解释成统一 Entry        | 不因输入格式变化重写批次管理                        |
| 接收目标不同               | 选择或实现 OuterAdapter.sync                   | 不把目标写入规则放进采集 Parser                   |

“换业务表”不等于“换日志协议”。当前 `sample_record` 和 `sample_detail` 可以共用 H2RowChangeTrigger、H2Connection、H2LogParser 和 H2EventParser；Trigger 根据元数据识别列与主键，日志内容携带库表信息。支持范围内新增业务表不需要一套新的 Java 类。

### 3.3 一个 Server 管理实例，不是每种业务一个 Server

```text
CanalServerWithEmbedded
└── destination2CanalInstanceMap
    ├── source-a → CanalInstance A → 自己的 Parser / Sink / Store / Meta
    └── source-b → CanalInstance B → 自己的 Parser / Sink / Store / Meta
```

这是当前 Server 的管理关系示意，不是说测试已经启动了两个实例。Server 通过 [CanalInstanceGenerator.generate(destination)](../instance/core/src/main/java/com/xhj/canal/instance/core/CanalInstanceGenerator.java) 获取该名字对应的实例，注册后启动它；后续按名字找到实例，执行订阅和批次操作。

**Instance 是一条采集管线的组件集合，不是一张业务表；Server 是统一管理和访问这些实例的入口。** 不同管线可以各有一套状态，但增加业务表不必增加实例，更不必增加 Server。是否拆成不同实例或不同运行进程，要看采集配置和隔离需要。

当前两个测试类每次只配置一个 destination，生成器 Lambda 返回现场已组装的那一个实例。它是单实例实验的组装方式，不是通用的多实例工厂；若配置多个 destination，生成器应分别提供对应实例，不能把同一个有状态对象当成多份独立管线。

## 4. 当前 H2 替代的是哪一段

```text
H2侧：SQL → Trigger写同事务JSON日志 → COMMIT
输入适配：H2Connection.dump → H2LogParser.parse
通用核心：AbstractEventParser → EntryEventSink → MemoryEventStore → Meta/Server
```

H2 没有提供可直接接入 Canal 的 MySQL binlog/复制订阅接口；`MODE=MySQL` 只是兼容部分 SQL 行为，不会开启 binlog。H2 的存储/恢复机制与 SQL trace 也不是本例能够直接订阅的行变化流。因此先用 Trigger 捕获真实 SQL 的行变化，再在**同一 H2 事务**中写入 `canal_change_log`，由采集线程读取已提交记录。

必须分清两段：

- **数据库侧前提**：建变更表、注册 Trigger；H2 在行操作时回调 Trigger，业务提交或回滚决定这些记录是否成立。这一段不调用 Canal 内核。
- **采集框架及输入适配**：`H2Connection` 读取已提交记录，`H2LogParser` 解释 JSON，再进入 Parser → Sink → Store → Meta/Server。这里才开始采集处理。

这套前提仅用于本实验；没有它，当前输入适配没有记录可采集，缺少日志表还会导致读取失败。真实 MySQL 自己提供 binlog，不需要该 Trigger 或变更表。

**表中 JSON 不是 MySQL binlog；解析输出采用同一协议类型，不代表输入协议相同。** 因此自定义实现叫 `H2LogParser`，上游骨架接口仍叫 `BinlogParser` 并保留源码引用。H2 输入生成 `CanalEntry.Entry/RowChange/RowData/Column` 后，**Parser、Sink、Store、Meta、Instance 的职责仍分别存在。** 协议值对象与编解码复用固定版本库，核心执行逻辑在 mini-canal 中实现。JSON 格式、事务原子性范围和字段映射详见[第 02 章](02-row-change-and-transaction.md)。

## 5. 数据库配置、框架配置与业务代码的边界

| 内容                                     | 属于哪一侧                                                                                              |
|----------------------------------------|----------------------------------------------------------------------------------------------------|
| MySQL启用日志、ROW格式与复制访问权限                 | 真实数据库配置                                                                                            |
| Canal连接地址/账号、destination、表过滤与发送配置      | 采集服务配置；可对照[上游实例配置](../../../sources/canal/deployer/src/main/resources/example/instance.properties) |
| H2创建业务表、模拟日志表、注册Trigger                | 本实验数据库侧输入前提，不是Canal自带采集功能                                                                          |
| H2RowChangeTrigger.init/fire           | H2调用的数据库侧模拟回调，不是业务监听器                                                                              |
| H2Connection/H2LogParser/H2EventParser | 具体源适配，位于example；通用parse模块不依赖H2                                                                     |
| 执行业务SQL与commit/rollback                | 源业务应用                                                                                              |
| 提供OuterAdapter.sync实现                  | 接收方业务逻辑                                                                                            |
| 组装Controller、MQ SDK及消费者并启停             | 应用/实验组装方                                                                                           |

Source/Target 两种业务角色不要混用：源业务方不必编写接收目标的逻辑，接收方也不操作源事务或 Parser 状态。

## 6. 哪些要部署，哪些只是库

典型 MQ 路径的角色可以分为：

```text
源业务应用 → MySQL服务
               ↓复制协议
           Canal采集服务 → MQ Broker服务
                              ↓MQ SDK
                         接收应用 → 目标系统
```

模块不是部署进程。`server` 是代码模块，`CanalServerWithEmbedded` 是 Java 服务对象，创建它不会开启网络端口。SDK/连接器/协议类加载在调用方进程中，不单独部署。

当前测试将 H2、Controller、实例、Broker、消费者都放在一个 JVM：

- 独立 H2 业务线程执行源事务；Parser 线程读取数据库日志；源测试由独立客户端线程领取/确认，集成测试由 MQ 发布线程完成；目标由 MQ SDK 工作线程处理。
- H2与采集端通过本JVM JDBC/Java交互；只有MQ SDK与Broker经过真实回环 TCP/gRPC。
- 源测试不启动MQ；集成测试自动启动必要Broker。JUnit代替独立启动入口，不要求额外部署程序。

## 7. 直接读取 Canal 与通过 MQ 有什么区别

**直连路径**：接收程序通过 Canal 客户端领取批次、处理目标，再确认源批次。原框架的[CanalConnector](../../../sources/canal/client/src/main/java/com/alibaba/otter/canal/client/CanalConnector.java)是客户端库。

**MQ路径**：Canal发送端取得Broker保存回执后确认源批次；接收SDK处理目标成功后另外确认MQ消息。两种确认独立。

当前只实现嵌入式源 API 和 MQ 路径，没有远程 Canal SDK/TCP读取端口。`connector/core` 是采集端发送 SPI，不是业务远程 SDK；`client-adapter` 是接收框架，底层消费使用已有 mini-rocketmq/client。

## 8. 全量与增量不能混为一谈

全量复制某个起点已有的数据，增量处理随后变化。启动变化采集不会自动获得此前存在、之后从未修改的行。

实验从空表、已注册Trigger开始，学习增量采集与处理；没有全量快照衔接、MySQL复制/GTID、主备、跨进程恢复。当前一条输入就是已提交的行变化，没有伪造事务BEGIN/END，目标也不承诺把源整个事务原子执行。

下一章：[02 SQL、事务与协议事件](02-row-change-and-transaction.md)。
