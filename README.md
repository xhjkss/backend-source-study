# backend-source-study

后端框架、基础类库与中间件的源码学习项目。参照原项目的包结构、核心类和调用链编写精简实现，并按模块整理学习文档。

## 学习进展

| 学习模块 | 实现进展 | 主要学习内容 | 文档入口 |
|---|---|---|---|
| [mini-rocketmq](study-code/mini-rocketmq/) | 核心消息链路已实现 | 生产者、Broker、消费者的协作；消息存储、消费确认、顺序、延迟、重试与死信 | [MQ 学习文档](study-code/mini-rocketmq/README.md) |
| [mini-canal](study-code/mini-canal/) | 模拟采集与 MQ 同步链路已打通 | 数据变化采集、事件解析、缓冲与批次确认，以及接收方如何更新目标数据 | [Canal 学习文档](study-code/mini-canal/README.md) |
| [data-sync](study-code/data-sync/README.md) | 文章与商城同步应用已实现 | 单表文章与五表商城业务，经 Canal/MQ 更新 Lucene 索引 | [数据同步案例](study-code/data-sync/README.md) |

## 模块之间的衔接

`mini-rocketmq` 学习消息如何在生产者、Broker 和消费者之间传递；`mini-canal` 复用它传递数据库变化事件，文章与商城同步应用接收这些变化，最终写入真实 Lucene，形成完整链路：

```text
H2 业务变更（Trigger 记录模拟日志）
    → mini-canal 采集与解析
    → mini-rocketmq 传递事件
    → ArticleAdapter / ProductAdapter 按 Dml 更新目标
    → Lucene 保存或删除文档、提交索引
    → 查询同步后的文章或商品
```

## 源码与学习代码

- [sources/](sources/)：原框架源码，供阅读、调试和对照实现。
- [study-code/](study-code/)：手写学习模块；各模块的介绍与学习文档分别放在自身目录中。

源码子模块使用私有仓库，递归克隆与读取这些源码需要对应仓库的访问权限；本仓库中的学习实现和文档公开。

已引入的源码如下，目录与模块名称保留上游结构：

| 源码 | 固定版本 | 目录 |
|---|---|---|
| Lucene | 9.12.2 | [sources/lucene](sources/lucene/) |
| Elasticsearch | v8.19.15 | [sources/elasticsearch](sources/elasticsearch/) |
| gRPC-Java | v1.85.1 | [sources/grpc-java](sources/grpc-java/) |
| RocketMQ | 5.5.1 | [sources/rocketmq](sources/rocketmq/) |
| RocketMQ Java SDK | 5.2.2 | [sources/rocketmq-clients](sources/rocketmq-clients/) |
| Canal | canal-1.1.8 | [sources/canal](sources/canal/) |

## 打开项目

在 IDEA 中关联 `study-code/settings.gradle`，使用 JDK 17 与 Gradle 8.10。各模块的运行方式、实现边界和源码阅读顺序见对应 README。
