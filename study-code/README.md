# 学习代码

参照后端框架的源码骨架编写精简实现，围绕实际调用链理解各层职责、数据模型与处理过程。当前学习代码按以下模块组织。

## 学习模块与进展

| 学习模块 | 实现进展 | 主要学习内容 |
|---|---|---|
| [mini-rocketmq](mini-rocketmq/README.md) | 核心消息链路与学习文档已整理 | 生产者、Broker、消费者的协作；消息存储、消费确认、顺序、延迟、重试与死信 |
| [mini-canal](mini-canal/README.md) | 模拟采集与 MQ 同步链路已打通 | 数据变化采集、事件解析、事件缓冲、批次确认与目标同步 |
| [data-sync](data-sync/README.md) | 文章与商城同步应用已实现 | 单表文章与五表商城业务，经 Canal/MQ 更新 Lucene 索引 |

## 模块之间的衔接

`mini-rocketmq` 提供消息传递与消费能力，`mini-canal` 采集变化后通过它传递事件，文章与商城同步应用据此更新 Lucene：

```text
H2 业务变更（Trigger 记录模拟日志）
    → mini-canal 采集与解析
    → mini-rocketmq 传递事件
    → ArticleAdapter / ProductAdapter 按 Dml 更新目标
    → Lucene 保存或删除文档、提交索引
    → 查询同步后的文章或商品
```

## 代码组织

- **mini-rocketmq**：按公共协议、客户端 SDK、Broker 和使用示例组织代码，对照 RocketMQ 服务端与 Java SDK 的核心职责。
- **mini-canal**：按采集解析、缓冲存储、批次元数据、实例与服务、MQ 连接器和目标适配器组织代码；H2 模拟输入及链路示例放在 example 中。
- **data-sync**：内部按 application 源业务与 sync 目标同步划分，包含文章与商城两个关联案例；教材集中在该学习单元。

各模块的学习文档放在自身的 `study-docs/` 目录，模块 README 提供阅读顺序和源码入口。

## 打开与阅读

在 IDEA 中关联本目录的 `settings.gradle`，使用 JDK 17 与 Gradle 8.10。具体运行方式、实现边界和源码对照见各模块 README。
