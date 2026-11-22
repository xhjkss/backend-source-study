# 02 文章单表同步：从业务变化到搜索结果

[第 01 章](01-data-synchronization-overview.md)已经介绍源端、Canal、MQ 和目标端的共同关系。本章说明文章单表事件到搜索文档的转换，以及业务操作对最终查询结果的影响。Lucene 方法在这里先按保存、删除、提交理解，具体 API 放到[第 04 章](04-lucene-index-and-query.md)。

完整入口是 [TestArticleSynchronization](../sync/src/test/java/com/xhj/datasync/sync/TestArticleSynchronization.java)。预期行为是：已发布文章可搜索，修改标题后旧词消失，下架或删除后文档消失；消费者第一次处理消息失败后，SDK 再次调用处理方法，最终搜索结果仍然正确。

这个类有两个独立测试，不是把全量和增量拆成两个方法，也不要求先运行第一个再运行第二个：

| 测试方法                                           | 执行步骤                                              | 结果检查                      |
|------------------------------------------------|---------------------------------------------------|---------------------------|
| `testRebuildArticleIndexAndSynchronizeChanges` | 先从数据库读取全部已发布文章建立索引，再通过 Canal 和 MQ 同步后续新增、修改、下架与删除 | 初始索引内容正确，后续搜索结果随文章变化更新    |
| `testRetryArticleConsumptionWhenAdapterFails`  | 不做全量重建；启动增量链，故意让消费者第一次处理消息时抛异常，再由 SDK 重试          | 消费者能继续处理消息，最终索引保留文章修改后的标题 |

JUnit 会在每个方法执行前分别调用 `setUp()`，执行后分别调用 `tearDown()`；两个方法各自使用新数据库、Broker 和索引，不共享上一个测试的结果。第一个测试覆盖“建立初始索引＋同步后续变化”，第二个测试覆盖“消费失败后的重试”。

**文章增量同步通过 Canal、mini-rocketmq 和目标消费者分阶段完成。** `CanalMQStarter` 先经 `getWithoutAck` 取得源批次，再由连接器调用 mini-rocketmq Producer；`PushConsumerImpl` 从 Broker 领取后，才回调 `AdapterProcessor → ArticleAdapter`。完整的启动、线程、RPC 和确认边界见[总览第 5 节](01-data-synchronization-overview.md#5-增量同步的完整处理链路)。第 6 节的离线全量读取是另一条独立初始化路径。

## 1. 文章的 Entity、变化事件与目标 Document

### 1.1 ArticleEntity：数据库读取结果

| 字段        | 含义           | 状态修改入口                       |
|-----------|--------------|------------------------------|
| id        | 文章业务主键，本例不修改 | 创建文章时指定                      |
| title     | 业务标题         | ArticleService.create/update |
| published | 是否允许进入搜索     | 创建、发布或下架操作                   |

ArticleEntity 是 JDBC 查询组装的值对象，不是数据库里被所有线程共享并持续修改的 Java 对象。下架保留数据库行，只将 published 改为 false；删除则移除源行。

### 1.2 Dml：已经发生的一次行变化

Dml 保存库表、操作类型、主键列名和行数据。当前模拟器一条行变化对应一个 Dml；MQ 发布器每个 Dml 发一条消息。AdapterProcessor 当前将一个 Dml 放进 List 调用适配器，List 契约也允许一次处理多个 Dml。

文章 1 从 `lucene first` 改为 `lucene refreshed` 时，核心内容是：

```json
{
  "database": "public",
  "table": "article",
  "type": "UPDATE",
  "pkNames": ["id"],
  "data": [{"id": 1, "title": "lucene refreshed", "published": true}],
  "old": [{"id": 1, "title": "lucene first", "published": true}]
}
```

- database 在本例对应 H2 schema，不是 JDBC URL、Canal destination 或 MQ topic。
- data 是本条事件的完整变化行。DELETE 时仍保存被删除行，主键从这里取得。
- old 在 UPDATE 时保存完整旧行；INSERT 和 DELETE 为空。
- id 是业务主键；日志记录号、Canal 批次号和 MQ 消息编号是其他标识，不能混用。

这份 JSON 经 MQ 传输；目标按事件中的 title/published 处理，不丢弃行内容后再查询当前源状态。old 可帮助理解变化，但本例目标更新不需要读取它。

### 1.3 ArticleDocument：目标搜索文档

只保留 id、title。published 用来决定是否存在文档，无须再存一个永远为 true 的目标字段。

它是应用的目标模型，不是 `org.apache.lucene.document.Document`。真正的 Lucene Document 在具体目标实现内部组装，外层适配器不需要知道字段编解码细节。

三者分别承担源状态表示、变化传输和目标检索建模的职责。

## 2. 文章代码中的类关系

```mermaid
flowchart TB
    subgraph Source[application：源端业务]
        ArticleService --> ArticleDao
        ArticleDao --> H2[H2 数据库]
    end
    subgraph Middleware[已有中间件接收侧]
        AdapterProcessor --> OuterAdapter
    end
    subgraph Target[sync：目标同步]
        ArticleAdapter --> ArticleDocumentSearchService
        LuceneArticleDocumentSearchService -. 实现 .-> ArticleDocumentSearchService
    end
    ArticleAdapter -. 实现 .-> OuterAdapter
```

实线表示使用依赖，虚线表示接口实现。源与目标之间没有一条“目标 Service 调用源 DAO”的引用线。实际变化如何跨越两端，见第 01 章时序图。

代码采用同一根包 `com.xhj.datasync`：源操作位于 `application.dao/service`，目标处理位于 `sync.adapter/service/lucene`；模型在同一级 `model.entity` 与 `model.document`。这些是两个模块各自提供的不同包，不是另外建立一个公共模型模块。

本例没有通用同步模板、全量/增量抽象父类或额外 Service 转发链。ArticleAdapter 负责源匹配和异常边界，简单字段转换直接写在 Lucene 实现的 apply 中，不额外增加组装转发类。

## 3. 文章 DAO 的源事务范围

每个写方法自己取得连接，只执行一条 SQL，并显式使用自动提交。因此每次 create/update/delete 是独立事务，连续调用几个方法不是一个多语句事务。Trigger 使用本次 SQL 的同一连接写日志，随之提交或回滚。

案例还在独立 JDBC 连接中明确开启并回滚一次修改，最终期望仍是回滚前的文章内容。环境连接只负责准备并保持内存库存活，不共享给其他线程执行事务，也不在 DAO 中新增事务框架。

## 4. Adapter 与搜索接口采用统一入口

[ArticleAdapter](../sync/src/main/java/com/xhj/datasync/sync/adapter/ArticleAdapter.java) 与 ProductAdapter 都直接实现已有 OuterAdapter，处理阶段相同：

1. 匹配 Dml.database/table，跳过其他业务的事件。
2. 调用本业务 DocumentSearchService.apply(Dml)。接口由真实 Lucene 实现，不是保存行 Map 的模拟数据库。
3. apply 成功返回才向 AdapterProcessor 正常返回，之后由 SDK 确认消费；IO 失败在适配器边界转换后继续抛出。

[LuceneArticleDocumentSearchService.apply](../sync/src/main/java/com/xhj/datasync/sync/lucene/LuceneArticleDocumentSearchService.java) 内完成文章转换和提交：

| 事件                              | 使用的字段                      | 目标操作                       |
|---------------------------------|----------------------------|----------------------------|
| INSERT / UPDATE，published=true  | data 中的 id、title、published | 创建 ArticleDocument，按文章主键保存 |
| INSERT / UPDATE，published=false | data 中的 id、published       | 删除文档，不删除源行                 |
| DELETE                          | data 中的 id                 | 删除文档，不回查源库                 |

本例完整文章行必须包含 published，缺失是坏数据，不能当作 false 而误删。DELETE 只需主键。每条事件完成保存/删除后提交，成功返回只说明目标操作成功，不把源库、索引和 MQ 组成全局事务。

Dml 的行 Map 是本条消息的输入，不是目标侧长期保存的一套表。ReceiptHandle、消费进度和重试仍由已有 MQ/SDK 管理。

## 5. 请求入口与状态变更时机

| 根入口                         | 调用链                                                                                               | 状态变化                     |
|-----------------------------|---------------------------------------------------------------------------------------------------|--------------------------|
| 业务新增、修改、删除                  | ArticleService → ArticleDao → SQL → H2RowChangeTrigger                                            | 源行与同事务模拟日志；不直接改变索引       |
| Controller.start            | Server/Instance 启动 Parser → H2Connection.dump → H2LogParser → Sink/Store                          | 将已提交日志转换为 Entry 并写入缓冲    |
| CanalMQStarter.start        | 发布线程 → Server.getWithoutAck → Producer.send → 源批次确认                                               | 推进源批次，并使 MQ 保存消息；不等于目标成功 |
| PushConsumer.start          | SDK 拉取与工作线程 → AdapterProcessor.consume → ArticleAdapter.sync → ArticleDocumentSearchService.apply | 使用事件行数据调用目标保存/删除，随后提交    |
| searchAll/searchByTitleTerm | 新开 DirectoryReader → IndexSearcher.search                                                         | 读取目标已提交视图，不修改源库或索引       |

采集缓冲/Meta 的详细字段变化见 [Canal 第 03 章](../../mini-canal/study-docs/03-batch-and-acknowledgment.md)。消息的缓存、消费顺序、确认与失败链见 [MQ 学习入口](../../mini-rocketmq/README.md)，这里不再复制一套调度器。

## 6. 已有文章的离线全量索引构建

入口：`testRebuildArticleIndexAndSynchronizeChanges`。

此时没有启动采集、发布或增量消费者，业务任务先创建：

| 文章 id | 数据库标题        | published | 全量后是否可搜索 |
|-------|--------------|-----------|----------|
| 1     | lucene first | true      | 是        |
| 2     | canal entry  | true      | 是        |
| 3     | mq entry     | true      | 是        |
| 4     | draft entry  | false     | 否        |

同一任务继续直接编排全量步骤：

```text
清空目标文档
    → ArticleService.listAll → ArticleDao.listAll 读取源行
    → 只为 published=true 的行创建 ArticleDocument
    → 索引服务 save → commit
```

这里由案例代码完成源模型到目标模型的交接，没有给增量适配器注入 DAO。数据库读取只存在于全量编排，不是 ArticleAdapter 的隐式依赖。

全量完成后查询应得到 1、2、3，草稿保留在数据库，不生成目标搜索文档。全量必须在业务写入和增量消费均暂停时进行；这不是在线全量快照和增量位点无缝切换。

## 7. 后续文章变化的增量同步

顺序是 Controller → PushConsumer → CanalMQStarter。初始文章的日志仍在模拟表中，Parser 会从头采集，并不会因执行过全量就自动跳过这些日志。

按主键覆盖允许初始文档重复写入，但本例现在应用的是事件值：重放旧行可能短暂覆盖较新的目标内容，待有序后续事件处理完才得到最终结果。它不是精确快照位点衔接协议。

业务任务连续发出：

| 操作                              | 源数据库最终状态                      | 目标最终状态              |
|---------------------------------|-------------------------------|---------------------|
| 修改文章 1                          | lucene refreshed，已发布          | 旧 first 不再命中，新标题能命中 |
| 下架文章 2                          | 行保留，published=false           | 搜索文档删除              |
| 删除文章 3                          | 行不存在                          | 搜索文档删除              |
| 保留文章 4                          | 草稿                            | 不进入索引               |
| 新增文章 5                          | lucene canal，已发布              | 新文档可搜索              |
| 在独立事务中将文章 1 改为 rolled back，随后回滚 | 仍是 lucene refreshed，相应变化日志也回滚 | 不出现 rolled back 文档  |

最终只应看到 1、5。测试同时核对结果数量与内容集合，避免转 Set 后掩盖重复文档；还查询旧词 first、新词 lucene 检查替换效果。

`Awaitility.untilAsserted` 只在等待上限内反复查询最终结果，不控制 Parser、发布器或消费者的内部推进。SQL 任务完成只表示源操作完成，索引更新仍要经过采集、发送、消费及 commit。

文章业务方法完成只表示源数据库操作结束；消费者尚未处理变化时，搜索结果可以暂时保留旧标题，或尚未出现新文章。事件应用并提交后，新查询才能读取更新后的索引。当前案例验证最终结果的收敛，不要求源操作返回后的第一次查询立即得到新值；成立条件与故障边界见[总览第 1.1、1.2 节](01-data-synchronization-overview.md#11-异步同步与最终一致性)。

## 8. 单行顺序、FIFO 分组与重复处理

CanalRocketMQProducer 按 schema、表名及主键构造 messageGroup。文章只有一张源表，一行对应一篇目标文章，因此这里正好是“同一文章 id 的变化使用同一组，不同文章 id 使用不同组”。

下面只用表和主键说明组的身份，不是实际的长度前缀编码字符串：

| 源业务操作               | 分组依据                   | 与其他操作的关系                  |
|---------------------|------------------------|---------------------------|
| 新增 article.id=1     | 当前 schema、article、id=1 | 与文章 1 后续改名、下架、删除属于同一组     |
| 修改 article.id=1 的标题 | 当前 schema、article、id=1 | 保持文章 1 本身的变化顺序            |
| 新增 article.id=2     | 当前 schema、article、id=2 | 与文章 1 不同组，不要求两篇文章之间保持先后关系 |

生产者的通用连接器不需要知道“标题”和“发布状态”的含义，就能从 Dml.pkNames 及行值中取出文章主键。它不是按每次变化新生成的日志编号分组，也不是因为共用一个发布器，就把所有文章塞进同一个消息组。

消费者已开启 `fifoConsumeAccelerator(true)`，工作池有两个线程。同一领取批次含有不同文章组时，SDK 可以同时安排这两组的消费任务；文章 1 的第二条消息则要等该组前一条业务处理及消费确认完成后才继续。不同组共享工作池，不是每篇文章各创建一个消费者或线程。

当前 Topic 仍只有一条物理队列；消息组不等于队列。SDK 的批内分组加速与 Broker 的队列级批次限制也不同：某组尚未结束可能阻塞下一批，但不必阻塞本批中另一个组的任务。完整限制见[总览第 5.6 节](01-data-synchronization-overview.md#56-fifo-分组粒度与并发边界)。业务适配器不另建文章锁。

例如文章 1 依次提交标题 first、second、third，目标按收到的有序事件依次写入对应标题，不会因为源库已是 third 就跳过前两条。查询是否恰好观察到每个中间值仍取决于查询时机，这不是逐条审计查询接口。

DELETE 后同主键重新创建时，也依赖 DELETE、INSERT 的正确先后：先删除，再保存新文档。若把旧 DELETE 任意重放到新 INSERT 之后，当前适配器会删除新文档；它不会回查数据库替你纠正顺序。

必须区分：

- 相同事件重复处理：按主键替换或删除不会新增同主键可见文档。
- 过期事件晚于新事件到达：按主键覆盖本身不能阻止新值被旧值覆盖。

本例不提供版本比较或任意历史重放的防覆盖协议。正常用例使用现有有序输入/消费路径；离线全量后从头采集会短暂重新应用旧行，直到后续事件处理完。对重放与恢复的要求不能仅用“幂等”一词替代。

## 9. 消费失败与 SDK 重试

入口：`testRetryArticleConsumptionWhenAdapterFails`。

测试中的 OuterAdapter 包装了 ArticleAdapter：第一次调用时直接抛异常，还没有执行 ArticleAdapter，也没有写入 Lucene；之后的调用正常进入 ArticleAdapter。这里模拟的是消费者处理消息失败，不是让 Lucene 磁盘真的损坏。Broker 和 SDK 都使用原有实现，重试由 SDK 自己执行。

业务连续提交同主键的 INSERT、UPDATE：标题先 lucene before，再 lucene after。消费者第一次处理消息抛异常后，已有 FIFO SDK 再次调用消费方法，并维持同组处理顺序。适配器按各条事件的行数据应用，不回查数据库跳过旧值。最终只能搜索到一篇 lucene after，before 不再命中。

测试只核对确实发生过首次失败、最终文档内容及数量，不要求固定领取批次、重试次数或确认顺序。它不验证任意乱序历史重放，也不把短暂故障自动恢复扩展为永久故障保证。

## 10. 调用链与调试入口

```text
源业务：
ArticleService.update → ArticleDao.update → H2RowChangeTrigger.fire

后台采集与发布：
CanalController.start → Server.start(destination) → Instance.start → Parser.start
  → 采集线程：H2Connection.dump → H2LogParser.parse → Sink.sink → Store.put
CanalMQStarter.start → 发布线程 run
  → Server.getWithoutAck → Store.tryGet → Canal Message（批次号和 Entry 列表）
  → CanalRocketMQProducer.send → Dml JSON → ProducerImpl.send
  → RpcClientImpl → gRPC/TCP → GrpcMessagingApplication
  → SendMessageActivity → SendMessageProcessor → Broker 保存
  → 整批取得保存回执后，源 callback.commit → Server.ack → Store.ack

目标领取与处理（不等待源批次 ACK）：
PushConsumerImpl 接收循环 → receiveMessage RPC → Broker 返回领取响应 → SDK 还原 MessageView
  → FifoConsumeService → ConsumeTask.call → AdapterProcessor.consume → ArticleAdapter.sync
    → LuceneArticleDocumentSearchService.apply → save/delete
    → IndexWriter.updateDocument/deleteDocuments
    → LuceneArticleDocumentSearchService.commit → IndexWriter.commit
    → AdapterProcessor 返回 SUCCESS → SDK 向 Broker 请求消费 ACK

独立查询：
LuceneArticleDocumentSearchService.searchAll/searchByTitleTerm
    → search → DirectoryReader.open → IndexSearcher.search
```

源端和目标端 Javadoc 各自保留真实调用 link；完整测试可以同时链接两边，生产代码不为注释反向依赖另一个模块。

断点停住消费线程时，索引暂时落后是预期行为；长时间暂停也可能触发 RPC 超时或消费凭据过期，不能把调试时序当作稳定业务时序。

这条链中，源行和日志属于源数据库事务，适配器使用已提交事件中的字段，目标成功提交后 SDK 才继续确认消费。理解这条单表链后，再读[第 03 章](03-mall-synchronization.md)的多表关联；两者共用的字段存储和查询实现集中在[第 04 章](04-lucene-index-and-query.md)。
