# 03 缓冲、Meta 与批次：状态究竟由谁改变

数据库日志进入Store，不代表已经发送或消费成功。当前按原骨架把状态拆在 **Store的三个队列序号**与 **Meta的订阅/游标/在途范围**中，不再由Server私有字段替代这些层。

## 1. 重要对象的数量与持有关系

```mermaid
classDiagram
    CanalServerWithEmbedded --> CanalInstance
    CanalInstance --> MemoryMetaManager
    CanalInstance --> MemoryEventStoreWithBuffer
    MemoryEventStoreWithBuffer o-- Event
    Event --> Entry
    Events o-- Event: 本批列表
    Events --> PositionRange
    MemoryMetaManager --> MemoryClientIdentityBatch: 每个订阅
    MemoryClientIdentityBatch --> PositionRange: 批次号对应范围
    Message o-- Entry: 返回给调用方
```

- Event固定持有Entry；本例一个日志对应一个Entry/Event。
- Events返回本批Event列表和PositionRange，不是长期累积队列。
- Server把范围放入Meta，向调用方返回Message(id=batchId, entries=Entry列表)。
- 一个非空Message可以含一到batchSize个事件；一个订阅可有多个未确认批次。
- PositionRange有start、end、ack和endSeq。前三者是源位置信息，endSeq是精确内存队列位置。

## 2. 三个序号分别表示什么

[MemoryEventStoreWithBuffer](../store/src/main/java/com/xhj/canal/store/memory/MemoryEventStoreWithBuffer.java)初始值都是-1：

| 状态          | 谁推进                         | 含义                |
|-------------|-----------------------------|-------------------|
| putSequence | Parser→Sink→put             | 最后写入的队列序号         |
| getSequence | Server.getWithoutAck→tryGet | 最后领取的队列序号         |
| ackSequence | Server.ack→Store.ack        | 最后确认的队列序号；之前容量可复用 |

正常满足`ackSequence <= getSequence <= putSequence`。容量占用是`putSequence - ackSequence`，不是`putSequence - getSequence`：**仅领取不释放容量，否则处理失败时原事件可能已被覆盖。**

Store用一把lock保护槽位与三个序号。Parser写满后在notFull等待；ack释放容量后唤醒Parser，stop也会唤醒。Server的实例锁用于Meta与Store批次阶段协调，不在持有它时等待MQ网络响应。

## 3. 一个完整状态例子

假设容量4，两个已提交源日志101和105按此顺序进入Store。空洞不重要，日志号不要求连续。

```text
队列序号        0          1
源日志号      101        105
内容         Entry甲     Entry乙
put=1, get=-1, ack=-1
```

源订阅第一次`getWithoutAck(identity,1)`：

```text
Store：put=1, get=0, ack=-1
Meta：batch 1 → range(start=源101, end=源101, ack=源101, endSeq=0)
返回：Message(id=1, entries=[Entry甲])
Meta.cursor：仍为null
```

继续领取一条：

```text
Store：put=1, get=1, ack=-1
Meta：batch 1 → endSeq=0；batch 2 → endSeq=1
返回：Message(id=2, entries=[Entry乙])
```

此时先ack批次2会被Meta拒绝，不能跳过1。按序ack批次1之后，Meta移除1、更新cursor到源101，Store.ackSequence=0；批次2仍在途。再ack2，cursor到源105，Store.ackSequence=1。

日志表中的101/105两行不因上述操作更新或删除。真正变动的是内核元数据和缓冲确认边界。

## 4. rollback回退什么

若上述两批都没确认就失败：

```text
Server.rollback(identity)
  → Meta.clearAllBatchs(identity)：移除batch 1/2，保留已确认cursor与最大批次号
  → Store.rollback：getSequence=ackSequence=-1
  → putSequence仍是1
```

重新领取两条会得到新的批次号3，内容仍是Entry甲/乙。没有重新写源日志，Parser的已解析编号集合也不清除。若其中一条已经发入MQ，重发可造成重复。

这与`业务Connection.rollback()`完全不同：后者撤销尚未提交的业务修改与同事务日志，前者只回退已经存在于缓冲中的领取状态。

## 5. Meta包含哪些动态状态

[MemoryMetaManager](../meta/src/main/java/com/xhj/canal/meta/MemoryMetaManager.java)中：

| 字段                       | 数量关系与含义                                      | 变动入口                                        |
|--------------------------|----------------------------------------------|---------------------------------------------|
| clientIdentity2BatchMap  | ClientIdentity → 一份MemoryClientIdentityBatch | subscribe创建，stop清除                          |
| 每订阅maxBatchId            | 一个订阅一个递增编号                                   | 非空领取→addBatch递增，rollback不清零                 |
| 每订阅batchId2RangeMap      | 一批次号对应一个PositionRange                        | addBatch加入、removeBatch按序移除、clearAllBatchs清空 |
| clientIdentity2CursorMap | ClientIdentity → 已确认源位置                      | ack→updateCursor；领取/rollback不修改             |

MemoryClientIdentityBatch的内部类归属与上游一致，用于明确每订阅状态，不是为拼参数新增的上下文。PositionRange复用协议可变值类型，调用方应只读，不擅自修改框架登记的范围。

当前每个实例只接受一个源订阅，避免把一份Store读取指针误认为多个独立订阅的广播进度；该订阅支持多个在途批次。MQ消费者组是另一套状态。

## 6. 每条状态修改链的根入口

### 6.1 配置与数据库回调

```text
JUnit setUp → 建表/CREATE TRIGGER → H2调用Trigger.init
  → 设置schemaName/tableName/columnNameList/pkNameList
业务SQL → H2调用Trigger.fire → 追加日志id/body
业务commit或rollback → 决定日志提交/撤销
```

init成功后固定元数据，fire只读取；日志body不因随后同一业务行再变而更新，下一次变化产生另一条日志。

### 6.2 控制器启动与采集

```text
JUnit → CanalController.start → Server.start(destination)
  → Instance.start：Meta→Store→Sink→Parser
  → AbstractEventParser.start创建parseThread
  → H2Connection.dump → H2LogParser.parse → EntryEventSink.sink → Store.put
    → 先填槽位，再推进putSequence
  → dump回调成功 → parsedLogIdSet加入本条日志id
```

源读取/解析异常由Parser保存到exception，关闭连接后重连；成功入Sink后清当前异常。它与发布器保留首次failure的诊断契约不同。

### 6.3 订阅与领取

```text
集成：MQStarter.start → Server.subscribe → Meta.subscribe
源测试：setUp → Server.subscribe → Meta.subscribe

集成：MQStarter.start → publisherThread.run → Server.getWithoutAck(identity,batchSize)
源测试：测试方法 → 同一个Server.getWithoutAck
  → 从Instance取Meta/Store
  → Meta最近批次end或已确认cursor（首次从Store取首位置）
  → Store.tryGet：推进getSequence，创建Events/PositionRange
  → 非空时Meta.addBatch：分配batchId并保存范围
  → 返回Message
```

空读取返回id=-1，不生成批次、不推进游标。Store.tryGet本身是领取操作，观察时不可绕过Server直接调用，否则会改变getSequence却未登记Meta批次。

### 6.4 正常源确认

```text
MQStarter.start → 发布线程run → CanalRocketMQProducer.send
  → 所有Producer.send取得保存回执 → Callback.commit
  → Server.ack(identity,batchId)
    → Meta.removeBatch（校验必须是最早批次）
    → Meta.updateCursor(range.ack)
    → Store.ack(range.end,range.endSeq)：推进ackSequence，唤醒Parser
```

源协议测试直接调用同一Server.ack验证契约。此处按原Server主阶段组织，状态均为内存，不宣称Meta和Store之间存在持久化事务。

### 6.5 失败回退

1. 发送/源确认异常：发布线程→连接器catch→Callback.rollback→Server.rollback。
2. Starter捕获读取/发送/确认运行时异常：start→run→catch→Server.rollback；第一条路径已经回退时，再清范围/复位读取仍不改变源数据。
3. 源测试主动操作：测试方法→Server.rollback。

三条都走Meta.clearAllBatchs与Store.rollback。Starter记录首次failure，等待后继续读取缓冲；不是让生产者重新执行数据库SQL。

### 6.6 目标消费与关闭

```text
PushConsumer.start → SDK领取/提交任务 → AdapterProcessor.consume
  → 解码Dml → writeOut → OuterAdapter.sync → 修改目标Map/数据库
  → SUCCESS → SDK请求Broker确认
```

目标Map属于接收方，不是Meta字段；该链不修改源日志、Store或Meta。

```text
结束发布：Starter.close→stop→running=false→中断/join发布线程
结束采集：Controller.close→Server.stop→Instance.stop
  → Parser.stop（中断/join采集线程）→Sink.stop→Store.stop→Meta.stop
```

Starter的publisherThread在start设置，退出不清引用；running在stop/run.finally置false；首次诊断在run异常分支更新，不因恢复而清除。Meta.stop清内存；当前不提供跨进程恢复或独立后台清理线程。

## 7. 不能混同的编号

| 编号                                  | 定位对象                 |
|-------------------------------------|----------------------|
| 业务主键                                | 一行当前业务数据             |
| H2日志id / Entry.header.logfileOffset | 一次源变化记录              |
| Store队列sequence                     | 解析后事件进入缓冲的顺序         |
| Message.id                          | 一次源领取批次              |
| MQ messageId / MQ队列offset           | MQ保存的一条消息/它在MQ队列中的位置 |

例如源日志2先提交、1后提交，队列序号可以是0对应源2，1对应源1；Meta确认cursor的源编号可以从2变成1，Store.ackSequence仍从0前进到1。不能按源编号数值推断进度倒退或跳过小编号。

## 8. 原理分析与功能验收分开

前文用序号、位置范围和批次举例，是为了理解内核怎样工作；这些中间状态不是普通接入程序需要逐个控制的对象。

[TestH2EventParser](../example/src/test/java/com/xhj/canal/example/TestH2EventParser.java) 让业务线程连续执行已提交的新增、修改、删除，并回滚一次修改；嵌入式接收端自行领取、确认，测试只等待实际收到的三种事件及其主键/新旧值符合预期。

[TestCanalSynchronization](../example/src/test/java/com/xhj/canal/example/TestCanalSynchronization.java) 让发布器和消费者自行推进，核对目标结果及失败后的恢复。测试不会等 Store 到某个序号、凑成指定批次或逐批放行，也不以一次运行恰好重发几条作为功能契约。

容量等待、多个在途批次与晚提交小编号的推演仍用于源码理解；当前功能样例不声称逐一验证所有内部时序。测试用 Awaitility 有界检查业务结果，不用固定睡眠猜测完成。

下一章：[04 MQ与目标处理](04-mq-and-adapter.md)。
