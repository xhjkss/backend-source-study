# backend-source-study

后端框架、基础类库与中间件的源码学习项目。参照原项目的包结构、核心类和调用链编写精简实现，并按模块整理学习文档。

## 学习进展

| 学习模块 | 实现进展 | 主要学习内容 | 文档入口 |
|---|---|---|---|
| [mini-rocketmq](study-code/mini-rocketmq/) | 核心消息链路已实现 | 生产者、Broker、消费者的协作；消息存储、消费确认、顺序、延迟、重试与死信 | [MQ 学习文档](study-code/mini-rocketmq/README.md) |

## 源码与学习代码

- [sources/](sources/)：原框架源码，供阅读、调试和对照实现。
- [study-code/](study-code/)：手写学习模块；各模块的介绍与学习文档分别放在自身目录中。

已引入的源码如下，目录与模块名称保留上游结构：

| 源码 | 固定版本 | 目录 |
|---|---|---|
| Lucene | 9.12.2 | [sources/lucene](sources/lucene/) |
| Elasticsearch | v8.19.15 | [sources/elasticsearch](sources/elasticsearch/) |
| gRPC-Java | v1.85.1 | [sources/grpc-java](sources/grpc-java/) |
| RocketMQ | 5.5.1 | [sources/rocketmq](sources/rocketmq/) |
| RocketMQ Java SDK | 5.2.2 | [sources/rocketmq-clients](sources/rocketmq-clients/) |

## 打开项目

在 IDEA 中关联 `study-code/settings.gradle`，使用 JDK 17 与 Gradle 8.10。各模块的运行方式、实现边界和源码阅读顺序见对应 README。
