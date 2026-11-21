# 04 MQ 与目标处理：采集、发布和两种确认

前三章已经覆盖源采集和批次。现在用 [TestCanalSynchronization](../example/src/test/java/com/xhj/canal/example/TestCanalSynchronization.java) 串起真实核心和已有mini-rocketmq。

## 1. 先把角色分开

| 角色    | 代码                                  | 做什么                         |
|-------|-------------------------------------|-----------------------------|
| 源业务方  | 测试中的JDBC代码                          | 执行SQL、提交/回滚                 |
| 采集控制  | CanalController / Instance          | 按依赖启动Meta、Store、Sink、Parser |
| 采集线程  | AbstractEventParser                 | dump→parse→sink→Store.put   |
| 发布线程  | CanalMQStarter                      | 订阅、领取Store批次、调用发送器          |
| 发送连接器 | CanalRocketMQProducer               | Entry转换为Dml后使用已有MQ Producer |
| 消息服务  | mini-rocketmq Broker                | 保存消息、管理领取与消费状态              |
| 接收框架  | PushConsumer SDK / AdapterProcessor | 领取、调度业务、解释正文、确认和重试          |
| 接收业务  | OuterAdapter实现                      | 覆盖或删除通用目标行                  |

当前这些角色在一个JUnit JVM中，只有MQ客户端与Broker经过真实TCP/gRPC。源数据库和Parser使用不同JDBC连接，采集与发布也不是同一线程。

## 2. 启动顺序决定谁先准备好

```text
组装Store、Sink、Parser、Meta → 绑定为Instance
创建Server（注入InstanceGenerator）→ 创建Controller → Controller.start
  → Parser线程开始采集，事件可以先积累在Store

创建MQ Producer和发送连接器
创建接收业务OuterAdapter → AdapterProcessor → PushConsumer
PushConsumer.start
CanalMQStarter.start
  → Server.subscribe(ClientIdentity)
  → 创建canal-mq-publisher线程
```

Controller不创建具体H2或MQ对象；example负责选择实现。关闭时先结束发布/消费，再关闭Controller和数据库/SDK/网络资源，避免源确认回调访问已关闭Store。

## 3. 发布线程怎样读取与发送

[CanalMQStarter](../server/src/main/java/com/xhj/canal/server/CanalMQStarter.java)在run中循环：

```text
getWithoutAck(identity,batchSize)
  → 空批次：等待轮询间隔
  → 非空：CanalMQProducer.send(message,callback)
    → 整批全部获得MQ保存回执：callback.commit
    → 发送或源确认异常：callback.rollback，异常继续回到循环
```

领取方法在Instance锁内协调Meta与Store；返回后才网络发送，不持有该锁等待Broker。轮询间隔用于运行调度；功能测试用 Awaitility 在期限内核对接收端或目标结果，不通过内部队列、序号或闩锁控制运行。

## 4. Protocol Message与MQ Message不是同一个对象

当前源Message使用官方协议类型，含批次号和Entry列表。连接器通过[MessageUtil.parse4Dml](../common/src/main/java/com/xhj/canal/client/adapter/support/MessageUtil.java)解析ROWDATA，取得目标Dml，逐行发送：

```text
源Message(id=7, entries=[Entry甲,Entry乙])
  → Entry甲 → Dml甲 → JSON → UTF-8正文 → MQ Message甲 → 保存回执
  → Entry乙 → Dml乙 → JSON → UTF-8正文 → MQ Message乙 → 保存回执
  → callback.commit → Server.ack(identity,7)
```

源Message批次号不当业务主键，也不当MQ编号。正常一次发送中，一条行变化对应一条MQ消息；失败重发后同一源事件可以对应多条MQ消息。接收端解码得到自己的Dml，不共享采集端Java引用。

Gson与H2的职责及源日志使用点见[第2章](02-row-change-and-transaction.md#32-已经用了h2为什么还用gson)。

[DmlCodec](../common/src/main/java/com/xhj/canal/client/adapter/support/DmlCodec.java)处理应用正文JSON；gRPC生成代码处理MQ请求/响应。gRPC不会替应用理解正文中的库表与列值。

## 5. 消息组与消费者组管不同的事

连接器使用FIFO Topic，按schema、表名、按顺序排列的主键列名和值构造messageGroup。同一行业务变化使用同一组，不按某种业务类型另加锁。

例如`public.sample_record.id=10`：

```text
6:public13:sample_record2:id2:10
```

长度前缀避免名称或主键内容含分隔符导致拼接碰撞。复合主键按pkNames顺序加入。

- messageGroup区分需要按顺序处理的消息集合。
- consumerGroup标识共享一份MQ消费进度的消费者集合。
- Canal的destination/ClientIdentity分别是采集实例与源订阅，不能与前两者等同。

FIFO沿实际发送、Broker保存和SDK处理链保持组内约束，不能补造全局源提交顺序或跨行事务原子性。SDK消费、重试与死信细节见[MQ实现](../../mini-rocketmq/study-docs/04-mq-framework.md)。

## 6. 回调commit到底确认什么

发送器同步取得所有保存回执后，调用Starter提供的Callback.commit：

```text
Callback.commit
  → Server.ack(identity,batchId)
  → Meta按序移除批次、更新确认cursor
  → Store.ack(end,endSeq)，释放容量
```

这不是业务Connection.commit，也不是接收目标的成功通知。当前回调在发布线程同步执行，回调契约并不自动意味着另一个异步线程。

回退则是`Callback.rollback → Server.rollback → 清Meta在途范围 + Store.get退到ack`。即使某些MQ消息已经保存，也不能撤回；下轮重发可能重复。

## 7. SDK怎样调用业务

[AdapterProcessor](../client-adapter/src/main/java/com/xhj/canal/adapter/launcher/loader/AdapterProcessor.java)实现MessageListener，交给PushConsumer。实际链为：

```text
SDK接收线程领取消息并登记本地缓存/凭据
  → 提交消费任务
  → SDK工作线程调用AdapterProcessor.consume
    → 解码Dml → writeOut
    → 逐个OuterAdapter.sync
    → 全部成功后返回SUCCESS
  → SDK向Broker确认消费成功
```

业务方传入处理逻辑，不传Future，也不用手工管理源批次或MQ领取凭据。适配器失败就抛出异常，由SDK处理；不能吞异常后报告成功。

同一处理器多个适配器按列表串行执行，不同消息组仍可并发。如果前一个适配器成功、后一个失败，SDK再次执行消息会重复调用前一个；目标操作必须考虑重复与共享资源并发。

## 8. 两种确认没有固定的完成先后

```mermaid
sequenceDiagram
    participant SQL as 业务线程
    participant DB as H2
    participant Parse as Parser线程
    participant Canal as Canal缓冲与批次服务
    participant Pub as MQ发布线程
    participant Broker as MQ Broker
    participant Receive as SDK接收线程
    participant Worker as SDK消费处理
    participant Target as 目标适配器
    SQL ->> DB: 执行SQL并提交业务事务
    Parse ->> DB: 查询已提交变化记录
    DB -->> Parse: 返回行变化记录
    Parse ->> Canal: 经Sink保存解析后的事件
    Pub ->> Canal: 领取一批事件
    Pub ->> Broker: SDK发送包含Dml的MQ消息
    Broker ->> Broker: 保存消息
    par 发布端取得结果并确认源批次
        Broker -->> Pub: 返回保存回执
        Pub ->> Canal: 确认本批事件已经交给MQ
    and 消费端独立领取和处理
        Receive ->> Broker: SDK请求领取消息
        Broker -->> Receive: 返回可消费的消息
        Receive ->> Worker: 提交消费任务
        Worker ->> Target: sync更新目标
        Target -->> Worker: 返回业务处理成功
        Worker ->> Broker: SDK确认本消费组已处理消息
    end
```

源确认允许Canal释放缓冲，消费确认更新该MQ组的进度。消费者可能很快完成，也可能还没启动；不能从日志打印顺序推断两者存在统一事务。

数据库日志不被改成delivered；Store已经确认不等于目标已更新，目标已更新也不等于MQ确认一定已成功。

## 9. 失败后重试的是哪一步

| 失败                | 处理者           | 重新执行什么                            |
|-------------------|---------------|-----------------------------------|
| 源连接/解析/提交Sink失败   | Parser        | 重连/重读未成功提交的源记录，可能允许重复             |
| MQ部分保存、响应不确定或发送异常 | Starter及发送回调  | 回退Store领取、重读未确认缓冲并发送；不重执行业务SQL    |
| 目标处理失败            | 原MQ SDK       | 再次执行这条MQ消息的业务回调，最终失败按既有FIFO死信策略处理 |
| MQ消费确认失败          | 原SDK/Broker机制 | 按确认/重新领取规则处理，目标也可能再次执行            |

Parser.exception描述当前源异常，成功入Sink后清除；Starter.failure保留首次发布侧诊断，恢复后也保留。两者不混为一个“所有失败”字段。

失败测试先启动真实发布器与消费者，再提交两行源数据。一次 Producer 调用在 Broker 已保存后抛出异常，目标适配器也在首次处理时抛出异常；各组件按自己的机制再次处理。测试只核对两处故障确实触发，以及目标最终恰好保留输入中的两行和值，不读取 Store/Meta 或规定领取批次。

例如某轮先发出一条、随后重读包含它的批次，MQ 可能出现重复事件；这个例子用于解释“为什么要幂等”，不是要求应用把重复条数当成功标准。接收端按主键覆盖后，最终目标才是功能验收对象。

这展示允许重复而非恰好一次。覆盖同一行、删除不存在行可设计为幂等；累加金额或发通知需要业务去重。幂等也不自动解决任意旧事件覆盖新事件，当前测试验证本例业务输入与故障下的最终结果，不代表覆盖任意并发旧事件覆盖问题。

## 10. 顺着日志调试

| 日志                                 | 表示的真实阶段                |
|------------------------------------|------------------------|
| CANAL_ENTRY_PARSED                 | Parser已解释输入，尚需Sink成功存储 |
| CANAL_EVENTS_STORED                | Sink已把本批写入Store        |
| CANAL_BATCH_READ                   | 发布器取得一个非空领取批次          |
| CANAL_MESSAGE_SAVED                | 某条Dml取得MQ保存回执          |
| CANAL_STORE_ACK / CANAL_SOURCE_ACK | Store确认边界推进 / 源批次确认返回  |
| CANAL_TARGET_APPLIED               | 适配器已成功，SDK还需执行消费确认     |
| CANAL_BATCH_RETRY                  | 源批次发布本轮失败，后续重读缓冲       |

对照源日志号、批次号、MQ编号与线程名，不能只看控制台行号。功能测试在提交 DELETE 后核对实际收到的三种已提交事件和最终目标，不用“等一秒没消息”判断回滚。

下一章：[05 模块与源码导航](05-code-reading.md)。
