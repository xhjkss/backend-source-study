# 02 从 SQL 到协议事件：数据库与 Parser 分别做什么

[上一章](01-canal-fundamentals.md)先区分了角色。本章先不启动 MQ，跟随 [TestH2EventParser](../example/src/test/java/com/xhj/canal/example/TestH2EventParser.java) 观察实际 SQL 变化。

## 1. 先准备采集源：为什么需要 Trigger 和变更表

Canal 是采集工具，不负责替源数据库产生原生日志。真实 MySQL 提供 binlog 和复制交互，Canal 连接它并解析日志。本例要求纯 Java 运行，选择 H2 执行 SQL 和事务，但 H2 没有可直接接入 Canal 的 MySQL binlog/复制订阅接口；`MODE=MySQL` 不会让 H2 产生 binlog。数据库内部存储/恢复数据与调试 trace 也不能直接当作这样的订阅源。

因此，本例采用 **Trigger＋同事务变更表**作为输入模拟。Trigger 捕获真实行操作并保留变化前后的值，日志表让采集线程稍后独立读取这些变化，而不是手工向 Parser 塞测试事件。这不是 H2 唯一可能的变更检测方案，但在当前需要保留增改删、新旧行及提交/回滚语义的实验中，直接使用数据库事务管理记录更容易讲清。

相关依据：[H2 功能与兼容模式](https://h2database.com/html/features.html)、[MVStore 存储与事务机制](https://h2database.com/html/mvstore.html)、[H2 Trigger 接口](https://h2database.com/javadoc/org/h2/api/Trigger.html)；真实 Canal 的输入方式见[上游 README](../../../sources/canal/README.md)。不要把恢复数据、SQL 跟踪文件、行变化记录和 MySQL binlog 当成同一种格式。

### 1.1 哪些是采集前提，哪些是 Canal

```text
数据库侧输入前提（本实验新增，不属于Canal内核）：
  准备业务表、canal_change_log、对应业务表的Trigger
  → 业务SQL → H2调用Trigger → 同事务保存变化记录 → commit或rollback

采集侧（独立线程）：
  H2Connection查询已提交变化记录 → H2LogParser转换为Entry
  → Sink → Store → Server/Meta管理接收批次
```

`H2RowChangeTrigger` 不是业务程序每次手动调用的接口，也不是原 Canal 的核心类。环境准备阶段注册它，之后由 H2 自动回调。没有注册某张业务表的 Trigger，该表的变化不会进入本例日志；没有日志表，Trigger 写入和采集查询都会失败。**这一前提只约束当前 H2 方案，不能推广成“使用 Canal 必须创建日志表”。**

### 1.2 本实验的两类表

业务表保存当前行，`canal_change_log` 保存变化历史。示意结构：

```sql
CREATE TABLE sample_record
(
    id BIGINT PRIMARY KEY,
    content VARCHAR(200),
    enabled BOOLEAN NOT NULL
);
CREATE TABLE canal_change_log
(
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    body CLOB NOT NULL
);
```

测试准备时注册 AFTER INSERT/UPDATE/DELETE、FOR EACH ROW 的 [H2RowChangeTrigger](../example/src/main/java/com/xhj/canal/simulator/h2/H2RowChangeTrigger.java)。H2先调用init读取schema、表名、列和主键顺序，之后在行操作时调用fire。

| 回调参数   | INSERT | UPDATE | DELETE |
|--------|--------|--------|--------|
| oldRow | null   | 修改前行   | 删除前行   |
| newRow | 新增行    | 修改后行   | null   |

两个行数组按物理列顺序排列，Trigger根据元数据转换为列名映射。它不硬编码id/content，不直接调用采集框架或MQ。

## 2. 同一个事务保证什么：AFTER ROW 不是提交后回调

```text
业务线程 executeUpdate
  → H2修改业务行
  → H2RowChangeTrigger.fire
    → 构造Dml，编码JSON
    → 使用H2传入的同一业务Connection插入日志
业务线程随后commit或rollback
```

Trigger 使用 H2 传入的同一个 `Connection` 写日志，不自行提交、不另开自动提交连接、不直接发 MQ。业务修改与日志插入属于同一个数据库事务，提交时一起成立，回滚时一起撤销。如果改成另一连接独立提交日志，或直接把事件放进 Java 队列/发送到 MQ，H2 业务事务回滚不能自动撤销那些外部操作。

例如业务行最初是 `id=10, content=first`，业务程序在事务中改为 `second`：

```text
业务事务内：
  sample_record：content变为second，尚未提交
  canal_change_log：追加UPDATE，old=first、data=second，尚未提交

commit成功：业务修改和变化记录一起提交
rollback：业务行恢复first，本事务追加的变化记录同时撤销
```

Trigger 写日志失败时必须把异常交还 H2，不能吞掉异常后让业务语句假装成功。当前 `fire` 直接向外传播 SQL 异常；本次触发语句不能成功完成，业务程序仍应按自己的事务边界执行回滚，不能假定此前执行过的所有语句都已经自动回滚。

| 阶段         | 业务连接           | Parser独立READ_COMMITTED连接 |
|------------|----------------|--------------------------|
| SQL执行但未提交  | 看见本事务的新行与日志    | 看不见尚未提交日志                |
| 业务COMMIT   | 业务与日志一起提交      | 后续查询看见日志                 |
| 业务ROLLBACK | 业务变化与本事务日志一起撤销 | 后续查询没有这次日志               |

这保证的是**当前数据库事务内，被本例 Trigger 覆盖的行变化与对应记录的原子性**，不是“业务表和历史表内容始终一样”，也不是“整个同步链路在同一个事务中”。

```text
H2事务：业务表修改＋变更记录写入
  → 提交后被mini-canal读取
  → 发送到MQ
  → 接收方更新目标
```

MQ 发送和目标更新都在这个 H2 事务之外，仍可能失败或重复，需要各自的确认与再次处理机制，见[第 04 章](04-mq-and-adapter.md)。当前测试用内存 H2，Store、Meta 也在内存中，不宣称进程崩溃后可以恢复整条链路。

建表、注册 Trigger 是环境准备，不属于本例采集事件。采集端读取已提交的行记录，但当前没有在日志中保存完整源事务边界，不能据此保证目标按源事务整体原子更新。

## 3. 这张表不是 binlog：记录格式与解析接口的区别

| 对照点   | 真实 MySQL → Canal            | 当前 H2 → mini-canal                   |
|-------|-----------------------------|--------------------------------------|
| 谁产生输入 | MySQL 自身记录 binlog           | H2 回调本例 Trigger，在同事务写变更表             |
| 如何读取  | 通过 MySQL 复制交互取得日志           | 独立 JDBC 连接查询已提交记录                    |
| 输入格式  | MySQL binlog 二进制事件          | `id BIGINT`＋`body CLOB`，正文是 Dml JSON |
| 原始位置  | binlog 文件、偏移等               | 本例表名与记录 ID，不是文件字节偏移                  |
| 解释器   | 上游 `LogEventConvert` 等源解析实现 | 本例 `H2LogParser`                     |
| 解释结果  | Canal Entry 协议事件            | 使用同一套 Canal Entry 协议类型               |

**复用的是解析器职责、接口和解析后的协议，不是 binlog 的二进制格式、复制协议或完整事务语义。**

命名也据此分开：本例新增的 JSON 解释器叫 `H2LogParser`；它实现的 `BinlogParser<H2LogEvent>` 保留上游接口名，便于对照骨架。不能因为实现了这个接口，就说 H2 产生了 binlog。该类 Javadoc 链接到真实上游接口及 `LogEventConvert`，同时写明输入格式差异。

### 3.1 一条记录、一个行事件，究竟怎样对应

假设一次 INSERT 产生：

```json
{
  "id": 101,
  "body": {
    "database": "public",
    "table": "sample_record",
    "type": "INSERT",
    "pkNames": [
      "id"
    ],
    "data": [
      {
        "id": 10,
        "content": "first",
        "enabled": true
      }
    ],
    "old": []
  }
}
```

实际body是CLOB里的JSON字符串，这里展开方便阅读。外层101是日志号，内层10是业务主键。源日志不带MQ消费或源批次确认标记：**数据库变化事实与接收进度分开存放。**

```text
一条源日志(id=101, body=JSON)
  → 一个H2LogEvent(id, body)
  → 一个CanalEntry.Entry(header.logfileOffset=101)
     storeValue是RowChange字节，含一个RowData
  → 一个Store Event(entry)
```

`Header.logfileName` 在这里借用为 `canal_change_log`，`Header.logfileOffset` 借用为记录 ID。它们沿用协议字段名以复用位置模型，不表示真的存在一个 binlog 文件或字节地址；ID 也不表示事务提交顺序。

这是当前H2逐行输入的 **1:1:1:1** 关系，不是所有真实MySQL binlog事件都如此。一个真实RowChange可以包含多个RowData；事务开始/结束等也有不同EntryType。

同一业务主键10可以先INSERT、再UPDATE、再DELETE，对应三条不同编号的日志。UPDATE多行时Trigger逐行调用，一条SQL可以产生多条日志。一个事务也可产生多条；事务回滚后这些日志不成为已提交输入。

### 3.2 已经用了H2，为什么还用Gson

这两个工具处理不同问题：**H2保存表中的值，Gson把Java对象转换为JSON字符串或从JSON还原对象。** 当前日志表的body是CLOB，不是能自动保存任意Dml对象的ORM字段。

例如一次UPDATE事件同时包含库表、操作类型、主键列名、新行和旧行。当前把它们放入一个JSON正文：

```text
Dml对象
  → DmlCodec.encode（Gson生成JSON字符串）
  → PreparedStatement.setString
  → H2日志表的body CLOB

H2Connection读取body字符串
  → H2LogParser调用DmlCodec.decode
  → 还原行变化，再生成CanalEntry.Entry
```

业务表保存当前行；日志正文保存某一次变化。不能用“再查一次业务表”替代这条日志：一行可能已再次修改，DELETE之后甚至已查不到它。

同一JSON格式还用于MQ应用正文：发送端编码Dml为UTF-8字节，接收端解码为Dml。**H2不会替MQ编码对象；gRPC生成代码也只处理MQ请求/响应外层，不理解这段应用正文。**

Gson不是H2的强制依赖，也不是Canal核心骨架要求；它是本例选择JSON载荷后使用的实现。可以选择另一种日志/消息格式，但那需要同时调整两端编解码，不能因为用了数据库就只删编码器。内核Store保存的Entry/RowChange仍使用协议类型，不通过Gson重新编码。

## 4. 新旧行和字段到底表示什么

[Dml](../common/src/main/java/com/xhj/canal/client/adapter/support/Dml.java)是本例模拟日志与MQ扁平载荷使用的模型，不是原始SQL字符串。

| 字段             | 类型与含义                               |
|----------------|-------------------------------------|
| database/table | String，本例database为H2 schema；用于识别来源  |
| type           | INSERT/UPDATE/DELETE，目标据此决定覆盖或删除    |
| pkNames        | List\<String\>，主键列名，不是主键值；按复合主键顺序排列 |
| data           | List\<Map\<String,Object\>\>，本例恰好一行 |
| old            | UPDATE的完整旧行；其余为空                    |

INSERT的data是新增行。把content改为second时，UPDATE记录为：

```json
{
  "database": "public",
  "table": "sample_record",
  "type": "UPDATE",
  "pkNames": [
    "id"
  ],
  "data": [
    {
      "id": 10,
      "content": "second",
      "enabled": true
    }
  ],
  "old": [
    {
      "id": 10,
      "content": "first",
      "enabled": true
    }
  ]
}
```

随后DELETE记录为：

```json
{
  "database": "public",
  "table": "sample_record",
  "type": "DELETE",
  "pkNames": [
    "id"
  ],
  "data": [
    {
      "id": 10,
      "content": "second",
      "enabled": true
    }
  ],
  "old": []
}
```

业务表已经查不到被删除行，但事件仍保留主键。接收方才能删除目标行。当前完整旧行是H2模拟输入的约定，不能推断上游所有扁平消息都保存完整旧行。

源侧测试使用复合主键`(owner_id, record_key)`与可空note：`pkNames=["owner_id","record_key"]`，data保留`note:null`。[DmlCodec](../common/src/main/java/com/xhj/canal/client/adapter/support/DmlCodec.java)保留NULL并按整数还原整数，避免主键10变成10.0；Dml用允许null的不可修改快照，而非Map.copyOf。

## 5. 采集端真正经过哪些类

```text
Controller.start
  → Server.start(destination)
  → Instance.start
  → AbstractEventParser.start（创建Parser线程）
    → buildParser：H2LogParser
    → buildErosaConnection：H2Connection
    → connect → dump(SinkFunction)
      → BinlogParser.parse(H2LogEvent)
      → EntryEventSink.sink(Entry列表)
      → MemoryEventStoreWithBuffer.put(Event列表)
```

- [H2Connection](../example/src/main/java/com/xhj/canal/parse/inbound/h2/H2Connection.java)只负责独立连接、读取已提交源日志和dump。
- [H2LogParser](../example/src/main/java/com/xhj/canal/parse/inbound/h2/H2LogParser.java)解释JSON，构造协议Entry/RowChange/Column，不连接数据库。
- [AbstractEventParser](../parse/src/main/java/com/xhj/canal/parse/inbound/AbstractEventParser.java)负责线程、连接/解释器生命周期、调用Sink和源读取失败重连。
- [EntryEventSink](../sink/src/main/java/com/xhj/canal/sink/entry/EntryEventSink.java)负责Entry到存储Event，Store负责容量和读取，不把两层揉成同一个模拟数据库类。

原协议见[EntryProtocol.proto](../../../sources/canal/protocol/src/main/java/com/alibaba/otter/canal/protocol/EntryProtocol.proto)。`Entry.entryType`区分事件大类；ROWDATA的storeValue解析为RowChange，内部eventType再区分INSERT等操作，RowData保存beforeColumns/afterColumns。Column包含列名、主键/NULL标志、类型和值。本例的 JSON 没有保存完整 DDL 类型，H2LogParser 根据值推断协议标签：整数统一为 BIGINT、浮点为 DOUBLE、布尔为 BOOLEAN，文本与 null 使用 VARCHAR；NULL 仍由独立的 isNull 标记表示。当前保留的是支持范围内的行值语义，不恢复源列的长度、精度或全部 SQL 类型。

当前使用官方协议值对象与编解码，不重复生成另一套DTO。MQ边界的[MessageUtil.parse4Dml](../common/src/main/java/com/xhj/canal/client/adapter/support/MessageUtil.java)再将这些协议列转换为目标Dml。

## 6. 输入进度为什么不能用 lastId

两个事务可能先生成日志1、再生成日志2，但先提交2、后提交1。H2Connection每轮查询当前已提交集合，用`parsedLogIdSet`跳过**确实已成功交给Sink**的编号，不查询`id > lastId`。

```text
日志2先提交 → dump→parse→sink→put成功 → 集合加入2
日志1后提交 → 下一轮仍能选中1 → put成功 → 集合加入1
```

集合表示进入采集缓冲，不是MQ保存或目标消费确认。Store.rollback不清它；未确认事件直接从Store重新领取，不要求数据库重采集。

`ORDER BY id`只排列当前可见日志，不是全局事务提交序。当前集合只在本次Parser运行中存在，没有源日志清理、跨进程位置恢复或多采集者协调。

## 7. 事务、批次与支持范围

事务决定提交哪些变化；批次决定每轮最多读多少Event。两个来源事务可进入同一批，一个事务多行也可拆成几批。

本例每条输入都是已提交行，Store范围ack取本批末尾；没有伪造MySQL事务结束事件、GTID安全恢复点或目标事务原子性。真实Canal用事务边界选择安全确认位置，读原源码时要注意这个输入适配差异。

当前支持固定主键、整数/浮点/文本/布尔/NULL；Trigger注册时拒绝尚未覆盖的DECIMAL、日期时间和二进制列。不采集DDL/TRUNCATE，不支持修改主键值。

下一章：[03 Store、Meta与批次](03-batch-and-acknowledgment.md)。
