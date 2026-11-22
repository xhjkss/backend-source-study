# 04 Lucene 索引写入、提交与查询

第 02、03 章已经说明“哪些事件应保存或删除哪些文档”。本章集中解释 Java 业务字段与 Lucene 字段的映射、按主键覆盖、持久化提交及查询视图。

两个实现均按事件应用、文档写入、提交和查询的阶段组织：

- [LuceneArticleDocumentSearchService](../sync/src/main/java/com/xhj/datasync/sync/lucene/LuceneArticleDocumentSearchService.java)：文章 id、标题，以及离线重建需要的 deleteAll。
- [LuceneProductDocumentSearchService](../sync/src/main/java/com/xhj/datasync/sync/lucene/LuceneProductDocumentSearchService.java)：SKU 字段、组合标题、价格范围和结果还原。

## 1. 文章文档的 Lucene 字段与业务主键

实际实现是 [LuceneArticleDocumentSearchService](../sync/src/main/java/com/xhj/datasync/sync/lucene/LuceneArticleDocumentSearchService.java)。它实现 sync 内的搜索端口，不依赖源业务模块。

### 1.1 字段映射

| 应用字段                  | Lucene 字段                      | 是否分词 | 是否保存原值 | 用途               |
|-----------------------|--------------------------------|------|--------|------------------|
| ArticleDocument.id    | StringField("article_id", ...) | 否    | 是      | 精确替换、删除，并还原业务 id |
| ArticleDocument.title | TextField("title", ...)        | 是    | 是      | 标题词项检索，并展示原始标题   |

StringField 的“不分词”不是“不建索引”，它将整段值作为精确词项。`Field.Store.YES` 的“存储”也不等于“可检索”，它用于命中后取回原值；本例两个字段同时参与索引和存储，方式不同。

标题使用 `StandardAnalyzer`。英文 `lucene refreshed` 会产生 `lucene`、`refreshed` 等词项；本例使用英文标题展示词项查询，中文语义检索需要另行选择适用的分析方案。

### 1.2 按业务主键更新文档

```java
Term term = new Term("article_id", Long.toString(articleDocument.getId()));
indexWriter.updateDocument(term, document);
```

`updateDocument` 不是按数据库行原地修改字段，而是按 Term 删除旧匹配并添加新文档。只要所有文章写入都使用同一个稳定业务主键规则，重复处理同主键通知后就只保留一份可见文档。Lucene 本身并没有替业务声明 SQL UNIQUE 约束；改成无条件 addDocument 会丢掉这里的重复处理保证。

底层可能保留待清理的旧文档与段文件，“搜索只看见一份”不等于立即从磁盘抹去旧字节。

### 1.3 业务主键删除与内部文档编号

```java
indexWriter.deleteDocuments(new Term("article_id", Long.toString(articleId)));
```

Lucene 的 `ScoreDoc.doc` 是某个 Reader 视图中的内部文档编号，可能随索引变化而改变。它不是文章 id；不能把一次查询返回的 docID 存下来，作为以后更新或删除文章的依据。

## 2. 商品文档的 Lucene 字段与金额查询

[LuceneProductDocumentSearchService](../sync/src/main/java/com/xhj/datasync/sync/lucene/LuceneProductDocumentSearchService.java) 与文章使用相同的写入、提交和新 Reader 查询步骤。

| 字段                                           | 数据来源                | Lucene 表达与用途                          |
|----------------------------------------------|---------------------|---------------------------------------|
| sku_id                                       | SKU.id              | StringField，按业务 id 精确更新/删除，并保存原值      |
| title                                        | 款式 brand/model/name | TextField，StandardAnalyzer 分词并保存标题    |
| price_cent                                   | SKU.price_cent      | LongPoint 做数值范围查询，另用 StoredField 读回金额 |
| in_stock                                     | 仓库与库存关联结果           | StoredField 保存 true/false，返回计算后的布尔状态  |
| product_id、merchant_id                       | SKU 的关联键            | 数值 StoredField，用于结果还原                 |
| merchant_name、merchant_sku、brand、model、color | 商家、款式与 SKU          | StoredField，仅供当前结果展示                  |

`internal_note` 不进入文档；当前没有 updatedAt/version 字段，也不假设某个 SKU 的更新时间可以代表其他表的事件版本。

两种金额字段不是多余重复：LongPoint 负责检索，StoredField 负责返回。`searchByPriceRange(100000, 120000, limit)` 是包含端点的“分”范围，不是字符串比较，也不是传入元后由系统猜测换算。

保存仍使用 updateDocument，以 sku_id Term 替换；查询仍新开 DirectoryReader，只看已提交视图。内部 docID 不是 SKU 主键。titleTerm 接口接收已经规范化的单词；这里没有额外引入查询解析器或中文分词能力。

## 3. 统一事件入口与两种 Reader

两侧 Adapter 都调用搜索接口 apply(Dml)，由真实 Lucene 实现完成转换和提交：

```text
文章 apply：本条完整文章行 → save/delete → commit
商品 apply：关联行 update/delete → Writer NRT Reader 查关联 → SKU save/delete → commit
```

### 3.1 Writer 修改、持久化提交与查询视图

| 根入口                  | 实际动作                                               | 结果                      |
|----------------------|----------------------------------------------------|-------------------------|
| 文章 apply             | 根据 Dml 调用 save/delete                              | Writer 接收文章文档修改         |
| 商品 apply             | writeSourceRow → loadProductDocument → save/delete | Writer 接收关联行和最终 SKU 修改  |
| apply 末尾             | IndexWriter.commit                                 | 成功修改形成新的目标提交，之后才返回消费成功  |
| 外部 searchAll/标题/金额查询 | DirectoryReader.open(directory)                    | 打开当时的已提交视图，不修改索引或 MQ 进度 |
| 文章离线初始化              | deleteAll → 源行组装 → save → commit                   | 无并发源写入/增量消费时重建文章集合      |

IndexWriter 本身线程安全。文章不同消息组可共用 Writer；商品 apply 另外用实例监视器保护完整的关联处理段，避免不同表事件交错组装后晚写旧文档。一个 Writer 的提交可能包含其他已写入的待提交操作，不等于源数据库事务；失败也没有事件级 rollback，重试不能被描述成原事务自动撤销。

环境初始化先 commit，让空索引也有可打开的目录视图。普通目录 Reader 不会因为 Writer flush 了文件就看到所有未提交修改；已经打开的 Reader 也不会在后续 commit 时自动改变，每次查询新开并关闭自己的 Reader。

### 3.2 商品关联计算的 NRT 读取视图

刚写入 merchant:1 后，本次还没有 commit；如果此时用 DirectoryReader.open(directory)，读到的可能仍是旧提交，就找不到本条事件的新名称。

因此商品 apply 使用 `DirectoryReader.open(indexWriter)` 打开近实时（NRT，Near Real Time）视图：

1. writeSourceRow 将本条变化交给同一 Writer。
2. 打开该 Writer 的 NRT Reader，看到本次写入及其删除效果。
3. 在同一视图中查询关联 SKU、款式、商家、仓库和库存，生成最终商品文档。
4. 更新最终文档后 commit，正常返回才允许 SDK 继续确认。

NRT Reader 是这次内部组装使用的读视图，不是另一套存储，更不是持久化成功凭据。外部商品查询仍打开目录 Reader，只看已提交视图，不读正在组装的中间状态。

### 3.3 关联行与最终文档的类型及字段隔离

商品索引中 `document_type` 区分五类关联行和 product_document，`document_key` 定位一条关联行，最终商品用 sku_id 定位。业务查询额外加类型过滤，不能使用裸 MatchAllDocsQuery 把所有关联行还原成 ProductDocument。

关联列使用 row.*：例如 row.sku_id 用 LongPoint 做数值关联，最终 sku_id 用 StringField 表达业务主键；同一个索引里的同名字段有一致性约束，不能只靠 document_type 让同名字段随意变换结构。两种用途分别命名，避免字段类型冲突。

行属性用 StoredField 读回，反向关联所需外键再建立 LongPoint；只保存组装需要的列，internal_note 不进入关联行或最终商品文档。数据真正位于 Lucene 文件中，不在服务对象的长期 Map 内。

### 3.4 外部查询流程

1. 标题入口创建 TermQuery；文章/商品的 searchAll 创建 MatchAllDocsQuery；商品金额入口创建 LongPoint 范围查询。
2. 打开目录 Reader，构造 IndexSearcher；商品额外组合 document_type=product_document 的过滤条件。
3. search 返回 TopDocs/ScoreDoc，其中 doc 是该 Reader 的内部编号。
4. 使用同一 Reader 的 storedFields 按 docID 读取已保存字段，再还原 ArticleDocument 或 ProductDocument。
5. 返回结果，关闭 Reader。

TermQuery 不分析整句输入，titleTerm 应是已规范化的单个词项，如 lucene 或 phone，而不是任意搜索表达式。金额范围是分值闭区间。接口最多返回 limit 条，不是完整分页；不保证业务主键顺序，测试需要同时检查列表数量与内容集合，不能用 Set 隐藏重复文档。

### 3.5 索引提交与跨系统一致性的区别

Lucene commit 发布的是目标索引自身的提交状态。商品 apply 成功时，本次关联行修改和生成的商品文档进入同一次目标提交；外部查询读取已提交目录视图，不会读取正在执行的这次关联计算。

这不表示一个源数据库事务已整体复制到目标：源事务可以产生多条行事件，各条事件分别触发 apply 和 commit。即使某次索引提交本身完整可见，目标仍可能处于只处理完部分源事件的中间状态。源提交、目标提交和 MQ 消费确认分别属于不同系统的完成边界。

## 4. 资源所有权与关闭顺序

- 文章 DAO 关闭自己取得的 Connection；商城由 MallService 在业务事务结束后关闭连接，各 DAO 只关闭借用连接上的 Statement。环境连接只负责准备并保持 H2 存活，不交给其他线程执行事务。
- 用例在关闭目标或源服务依赖前，先停止发布器与消费者。文章在退出用例时统一关闭；商城中途要重开目标，因此先正常停止旧消费者，保留外层发布器，待新消费者完成后再一起收尾。
- tearDown 先停止业务执行器，再利用 try-with-resources 按声明的逆序关闭资源：Controller → 消费端 ClientManager → 生产端 ClientManager → GrpcServer → BrokerController → 环境数据库连接 → 索引服务 → Directory。关闭顺序保证依赖方先退出、被依赖资源后回收。
- 索引服务拥有 IndexWriter 与 StandardAnalyzer，先关闭 Writer，再关闭分析器；外部组装方最后关闭 Directory。
- 每次查询的 DirectoryReader 在该查询结束时关闭；商品 apply 的 Writer NRT Reader 也在本次关联结束时关闭，不长期缓存视图。

## 5. 对照真实 Lucene 源码与调试入口

运行使用固定发布版 lucene-core:9.12.2，不通过本地源码构建替换。IDE 的源码关联用于阅读，看到本地源码不等于执行了本地修改。

- [IndexWriter](../../../sources/lucene/lucene/core/src/java/org/apache/lucene/index/IndexWriter.java)：按 Term 更新、删除和提交。
- [DirectoryReader](../../../sources/lucene/lucene/core/src/java/org/apache/lucene/index/DirectoryReader.java)：已提交视图与其他 Reader 打开方式。
- [IndexSearcher](../../../sources/lucene/lucene/core/src/java/org/apache/lucene/search/IndexSearcher.java)：查询与命中读取。
- [StandardAnalyzer](../../../sources/lucene/lucene/core/src/java/org/apache/lucene/analysis/standard/StandardAnalyzer.java)：本例标题分析器。

本学习单元的范围是 Lucene 公共 API 在同步应用中的协作。倒排、段文件和词典等内核机制不在本章展开；当前目标实现使用 Lucene，不包含 Elasticsearch。

整体复习：源业务提交行变化，Canal/MQ 传递事件，业务适配器筛选事件，搜索接口的 Lucene 实现负责数据转换、索引与查询。索引操作不代替源业务事务，查询 Reader 也不推进 MQ 消费状态。
