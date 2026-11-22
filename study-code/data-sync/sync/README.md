# sync：目标数据同步

生产代码不依赖 application，也不回查源 DAO。两个业务均按相同四类角色组织，复用已有 OuterAdapter/SDK 接收事件，最终存储和查询都使用真实 Lucene。

| 职责        | 文章                                                                                                                       | 商城                                                                                                                       |
|-----------|--------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------|
| 文档        | [ArticleDocument](src/main/java/com/xhj/datasync/model/document/ArticleDocument.java)                                    | [ProductDocument](src/main/java/com/xhj/datasync/model/document/ProductDocument.java)                                    |
| 事件回调      | [ArticleAdapter](src/main/java/com/xhj/datasync/sync/adapter/ArticleAdapter.java)                                        | [ProductAdapter](src/main/java/com/xhj/datasync/sync/adapter/ProductAdapter.java)                                        |
| 目标接口      | [ArticleDocumentSearchService](src/main/java/com/xhj/datasync/sync/service/ArticleDocumentSearchService.java)            | [ProductDocumentSearchService](src/main/java/com/xhj/datasync/sync/service/ProductDocumentSearchService.java)            |
| Lucene 实现 | [LuceneArticleDocumentSearchService](src/main/java/com/xhj/datasync/sync/lucene/LuceneArticleDocumentSearchService.java) | [LuceneProductDocumentSearchService](src/main/java/com/xhj/datasync/sync/lucene/LuceneProductDocumentSearchService.java) |

两条链均为 Adapter → 搜索接口.apply(Dml) → Lucene 转换/写入/提交。文章直接转换完整行；商城把关联行和最终 SKU 都保存在一个 Lucene 索引，通过文档类型和 row.* 字段区分，关联数据随索引提交保存，并用于后续事件重算。

同步测试按应用组织为两个类：[TestArticleSynchronization](src/test/java/com/xhj/datasync/sync/TestArticleSynchronization.java) 与 [TestProductSynchronization](src/test/java/com/xhj/datasync/sync/TestProductSynchronization.java)。商城在同一连续流程中正常停止消费者、重开相同 Lucene 索引，再通过真实 SQL/Trigger/Canal/MQ 更新商家和库存，源变化全部通过真实 SQL 产生。

源数据库与目标索引之间采用异步同步，以满足条件后的最终收敛为目标。源表已经修改而 Dml 尚未处理时，目标仍以 Lucene 已应用的行状态计算。当前事件写入后，内部 NRT Reader 可以读取这次修改；其他表的数据只有在对应事件被应用后才更新，不能回查源 DAO 越过事件。

依赖固定发布版 lucene-core:9.12.2，可对照 [sources/lucene](../../../sources/lucene/)，但不通过该源码目录替换运行依赖。阅读从[第 01 章](../study-docs/01-data-synchronization-overview.md)开始，商城存储见[第 03 章](../study-docs/03-mall-synchronization.md)，Lucene API 见[第 04 章](../study-docs/04-lucene-index-and-query.md)。
