# data-sync：业务数据同步到搜索索引

使用单表文章和五表商城两个业务案例，串起已有 mini-canal、mini-rocketmq 与真实 Lucene。这里学习的是完整同步应用及 Lucene 公共 API 的使用，不是 Lucene 内核实现。

```text
application：业务 Service → JDBC DAO → H2，Trigger 同事务写变化日志
    → Canal Parser：自动读取已提交日志 → Sink → EventStore
    → CanalMQStarter 发布线程：Server.getWithoutAck → 连接器 → MQ Producer
    → mini-rocketmq：gRPC/TCP → Broker 保存 → SDK 领取并调度消费
    → AdapterProcessor：解码 Dml → 业务 Adapter → 搜索接口 apply
    → Lucene 文档写入与提交 → SDK 确认 MQ 消费；查询方读取索引
```

**两个应用的增量同步都经过已有 mini-rocketmq。** EventStore 是 Canal 的采集缓冲，不是索引消费者直接读取的数据源；`CanalMQStarter` 的发布线程负责把源批次交给 MQ。文章的离线全量初始化是单独的 DAO 读取步骤，只有这一段不经过 Canal/MQ。

**一致性模型：** 源数据库与索引异步更新，处理中允许暂时不一致；在变化没有遗漏、单行顺序有效且目标最终处理成功等条件下，搜索结果逐步收敛。JDBC 提交不代表 Lucene 已更新，完整条件见第 01 章。

## 模块分工

| 模块                                   | 职责                                         | 不承担的职责                    |
|--------------------------------------|--------------------------------------------|---------------------------|
| [application](application/README.md) | 文章及商城 Entity、按表 DAO、业务操作与源事务               | 不依赖 Canal、MQ 或搜索目标        |
| [sync](sync/README.md)               | 实现 Canal OuterAdapter，转换文档，调用 Lucene 写入与查询 | 增量代码不依赖源 DAO，不回查另一个时刻的源状态 |

`data-sync` 是组织目录与教材入口，只登记两个子模块；没有额外的 Java 源码或构建脚本。

## 阅读顺序

先建立两个应用共有的关系，再分别读业务案例，最后统一理解 Lucene 目标实现：

1. [01 数据同步总览](study-docs/01-data-synchronization-overview.md)：同步目标、最终一致性的成立条件、模块职责、源事务、事件值策略、完整运行链路及各类确认。
2. [02 文章单表同步](study-docs/02-article-synchronization.md)：单行事件到搜索文档的转换、离线全量构建、增量更新、FIFO 分组及消费重试。
3. [03 商城多表同步](study-docs/03-mall-synchronization.md)：五表关联、库存联合键、Lucene 关联行存储、受影响 SKU 计算、中间状态与最终收敛。
4. [04 Lucene 索引与查询](study-docs/04-lucene-index-and-query.md)：两个案例的字段映射、按主键更新、金额范围、commit/Reader、资源关闭与源码入口。

建议先阅读第 01 章的一致性定义与源事务前提，再沿第 5 节的完整链路进入代码。文章案例用于建立单表处理模型，商城案例在相同阶段上增加多表关联。

Canal 内核的补充入口是 [mini-canal 第 03 章](../mini-canal/study-docs/03-batch-and-acknowledgment.md)与[第 04 章](../mini-canal/study-docs/04-mq-and-adapter.md)；MQ 消费与重试见 [mini-rocketmq](../mini-rocketmq/README.md)。

## 运行与调试

在 IDEA 中关联 `study-code/settings.gradle`，使用 JDK 17 与 Gradle 8.10，直接运行或调试 [TestArticleSynchronization](sync/src/test/java/com/xhj/datasync/sync/TestArticleSynchronization.java) 或 [TestProductSynchronization](sync/src/test/java/com/xhj/datasync/sync/TestProductSynchronization.java) 的 JUnit 方法。各角色在一个 JVM 内组装，业务、采集、发布、Broker 与 SDK 使用各自线程；不需要另装 MySQL 或外部 MQ。

在 `study-code` 目录也可运行：

```shell
gradle :data-sync:sync:test
```

示例使用随机 H2 内存库、系统分配的 TCP 端口、JUnit 临时磁盘目录及 `logback.xml`。H2 日志输入是 Trigger 和同事务日志表的模拟，不是 H2 原生日志或 MySQL binlog。
