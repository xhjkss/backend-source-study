# 03 商城多表同步：关联存储与 SKU 文档构建

商品与文章都有 Document、Adapter、DocumentSearchService 和 Lucene 实现四类目标角色。本章解释商品真正多出的工作：从五张源表的变化生成 SKU 文档，但不在目标端另建一套 Java Map 关系存储，也不回查源 DAO。

完整 SQL/Trigger/MQ 案例只使用 [TestProductSynchronization](../sync/src/test/java/com/xhj/datasync/sync/TestProductSynchronization.java)。五表同步、暂停消费、重开索引和后续事件更新都在同一连续流程中验证，都从真实源业务操作观察最终查询结果。

**五张源表的增量均通过 mini-rocketmq 传递。** 各表 Trigger 写同一日志表，本实例的 Parser 将其放入 EventStore；`CanalMQStarter` 发布线程领取批次，经 `CanalRocketMQProducer` 发到 MQ，目标 SDK 再调用 `AdapterProcessor → ProductAdapter`。不是 `ProductAdapter` 直接从 EventStore 拉取五张表。共同链路及两处 ACK 见[总览第 5 节](01-data-synchronization-overview.md#5-增量同步的完整处理链路)。

## 1. SKU 搜索文档与五表数据模型

款式保存品牌、型号、名称；SKU 保存规格、商家、价格与上架状态；商家决定展示名和是否启用；仓库决定能否配送；库存记录一个 SKU 在一个仓库的数量与预留。

```mermaid
erDiagram
    catalog_product ||--o{ product_variant : contains
    merchant ||--o{ product_variant : sells
    product_variant ||--o{ inventory : stocks
    warehouse ||--o{ inventory : holds
    catalog_product {
        long id PK
        string name
        string brand
        string model
        string internal_note
    }
    merchant {
        long id PK
        string name
        boolean enabled
    }
    product_variant {
        long id PK
        long product_id FK
        long merchant_id FK
        string merchant_sku
        string color
        long price_cent
        boolean on_sale
    }
    warehouse {
        long id PK
        string name
        boolean serviceable
    }
    inventory {
        long sku_id PK,FK
        long warehouse_id PK,FK
        int on_hand
        int reserved
    }
```

一个款式可以有多个 SKU，一个 SKU 可以有多个仓库库存。最终只为商家启用、已上架且关联齐全的 SKU 生成一份 ProductDocument。没有可售库存时保留文档，但 inStock=false。

### 1.1 库存联合主键与记录身份

下面是独立的联合键示例，不是完整测试的全部库存：

| sku_id | warehouse_id | on_hand | reserved | 仓库是否可配送 |
|--------|--------------|---------|----------|---------|
| 1001   | 10           | 10      | 2        | 是       |
| 1001   | 20           | 5       | 1        | 否       |
| 1002   | 10           | 3       | 0        | 是       |

只用 SKU 会覆盖同 SKU 的另一个仓，只用仓库会覆盖该仓的另一个 SKU。源数据库用 `(sku_id, warehouse_id)` 联合主键；Lucene 用组合业务键分别定位：

```text
inventory:1001:10 → 该 SKU 在仓库 10 的行文档
inventory:1001:20 → 该 SKU 在仓库 20 的行文档
inventory:1002:10 → 该 SKU 在仓库 10 的行文档
```

UPDATE/DELETE 根据 Dml.pkNames 的既定顺序重新生成相同文本，使用 Term 定位原行。它不是 Lucene 内部 docID，也不是 MQ 消息编号；重复事件不会产生第二条同逻辑键的有效行。不同仓库的行仍独立保存，计算一份 SKU 文档时再一起读取。

如果在 Java Map 中表达同一联合身份，需要两个字段参与 equals/hashCode 的不可变键对象；本例不使用 Map 保存这些行，因此直接用 Term 表达联合身份即可，无须另建键类。联合主键是数据身份要求，不意味着必须为它新建一个 Java 存储类。

## 2. 源端：五个 DAO 与一个业务事务入口

[application](../application/README.md) 中保留五个 Entity、五个同名 DAO，以及 [MallService](../application/src/main/java/com/xhj/datasync/application/service/MallService.java)。

```text
MallService
  → MerchantDao
  → CatalogProductDao
  → ProductVariantDao
  → WarehouseDao
  → InventoryDao
```

每个 DAO 只知道自己的一张表。跨表操作由业务 Service 编排，不建立跨五表的 MallDao，也不让消费者代替业务层删除源库存。

### 2.1 连接所有权与源事务边界

商城 DAO 接收 MallService 传入的 Connection，借用它执行 SQL，只关闭 PreparedStatement，不关闭连接、不自行提交。

这与文章 DAO 的区别来自实际业务需求：文章一次业务方法只有一条 SQL，可以自己取得连接；商城创建/删除需要多表共享一笔事务，必须由 Service 提供同一连接。两种写法不能混用，否则会把本应一起提交的操作拆成多个事务。

| 业务入口                                                                       | 源数据库动作               | 事务范围                  |
|----------------------------------------------------------------------------|----------------------|-----------------------|
| createMerchant/createWarehouse/createInventory                             | 各插入一行                | 单条 SQL 自动提交           |
| updateMerchant/updateProduct/updateVariant/updateWarehouse/updateInventory | 更新指定源行               | 单条 SQL 自动提交           |
| createProduct                                                              | 插入款式，再插入所属 SKU 列表    | 同一 Connection 显式提交或回滚 |
| deleteVariant                                                              | 先删除该 SKU 的库存，再删除 SKU | 同一 Connection 显式提交或回滚 |

表的外键约束负责拒绝不存在的商家、款式、SKU 或仓库引用；Service 还检查创建的 SKU 是否属于本次款式。任一步失败都回滚，保留原异常；回滚自身出错作为 suppressed 异常附在原异常上，不把业务失败隐藏成成功。

每张表都安装已有 H2RowChangeTrigger，使用当前 SQL 的同一事务连接写 canal_change_log。创建款式和两条 SKU 成功时会产生三条行变化记录，它们在源数据库中一起提交；第二条 SKU 失败时，这些源行和已写的日志一起回滚。

**三条日志不是一个 MQ 消息，也不是目标三行原子事务。** 当前协议仍按行传递，没有增加源事务分组复制能力。

## 3. Lucene 关联行存储与商品文档构建

[ProductAdapter](../sync/src/main/java/com/xhj/datasync/sync/adapter/ProductAdapter.java) 与 ArticleAdapter 采用相同的三个步骤：匹配来源 → 调用搜索接口 apply(Dml) → 报告成功或向外抛异常。

[LuceneProductDocumentSearchService](../sync/src/main/java/com/xhj/datasync/sync/lucene/LuceneProductDocumentSearchService.java) 在一个 Directory、一个 IndexWriter 中保存两类**真实 Lucene 文档**：

| 类型        | document_type                                                | 定位字段示例                       | 用途                 |
|-----------|--------------------------------------------------------------|------------------------------|--------------------|
| 已接收的关联行   | merchant、catalog_product、product_variant、warehouse、inventory | merchant:1、inventory:1001:10 | 保存关联所需数据，重建商品文档时检索 |
| 最终 SKU 文档 | product_document                                             | sku_id=1001                  | 面向商品标题/价格查询和结果展示   |

源 H2 仍是业务数据源，这些行文档只是已消费事件在目标中的表示，不负责执行源 SQL、外键约束或业务事务。它们不是第二个 MySQL 模拟器，也不是五份长期 Map。

业务 searchAll、标题和价格查询全部增加 `document_type=product_document` 条件。初始案例有 9 条有效关联行和 2 份 SKU 文档，Lucene 当前有效文档数可为 11，但业务查询只返回 2 份 SKU。下架/删除后搜索为空，也不代表商家、款式、仓库等关联行被全部清空。

### 3.1 关联行的字段与读取方式

商家行文档的逻辑字段例如：

```text
document_type = merchant       // StringField，仅索引
document_key  = merchant:1     // StringField，仅索引
row.id        = 1              // StoredField
row.name      = Acme store     // StoredField
row.enabled   = true           // StoredField
```

`document_type/document_key` 可用于 Term 查询，但不标记 Store.YES，不由 storedFields 读回；业务行列存为 `row.*` 字段，用于组装。需要反向查关联的 `row.product_id/merchant_id/sku_id/warehouse_id` 同时建立 LongPoint。

**类型区分不等于字段类型隔离。** 同一个索引中，同名 Lucene 字段必须保持兼容结构；最终文档 sku_id 是精确文本主键，而关联查询 row.sku_id 是数值 Point，所以使用不同字段名。不能只加 document_type，就对同一字段任意混用类型。

### 3.2 单条事件的索引更新流程

根链为 SDK → AdapterProcessor.consume → ProductAdapter.sync → ProductDocumentSearchService.apply → Lucene 实现：

1. writeSourceRow：按表名和主键更新/删除关联行 Document。
2. 打开 `DirectoryReader.open(indexWriter)` 的 NRT 视图，读取本次刚写入、尚未提交的行。
3. collectAffectedSkuIds：在该视图中查询受影响 SKU。
4. loadProductDocument：从同一视图查 SKU、款式、商家、库存和仓库，组装最终文档。
5. save/delete 最终 SKU 文档，最后 commit。成功返回后 SDK 才继续确认消费。

即使本次没有已知 SKU，关联行也必须提交。例如先收到商家行时，不输出商品，但后续 SKU 到达或重新创建服务实例时仍能从 Lucene 找到这个商家。

| 事件              | 首先修改的行文档                | 用 Lucene 查哪些受影响 SKU                        |
|-----------------|-------------------------|--------------------------------------------|
| merchant        | merchant:id             | product_variant 类型中 row.merchant_id 匹配的行   |
| catalog_product | catalog_product:id      | product_variant 类型中 row.product_id 匹配的行    |
| product_variant | product_variant:id      | 直接使用事件 SKU 主键，删除也保留该编号用于删商品                |
| warehouse       | warehouse:id            | inventory 类型中 row.warehouse_id 匹配行的 sku_id |
| inventory       | inventory:sku:warehouse | 直接使用事件 sku_id                              |

源商家改名不会自动让 SKU 表产生 Trigger 事件；是商家事件到达目标后，Lucene 关联查询找到该商家的 SKU 并重建名称。仓库改变配送状态也同理，不能等每条库存自己再变化一次。

### 3.3 跨表事件的中间状态与最终收敛

目标计算的依据是**当前事件加上 Lucene 已经应用的其他行**，不是源数据库此刻的最新值。

例如，假设本次 SKU 调价事件先被处理，商家改名事件仍在路上：

| 时机         | 源数据库              | Lucene 已应用的行              | 目标处理结果                 |
|------------|-------------------|---------------------------|------------------------|
| 初始         | 商家名 A、价格 129900   | 商家名 A、价格 129900           | 商品显示 A、129900          |
| 源库提交改名     | 商家名 B，改名 Dml 尚未处理 | 商家仍是 A                    | 不能因为源库已是 B 就直接使用 B     |
| 处理调价 Dml   | 新价格为 119900       | 本次 SKU 行写为 119900，商家行仍是 A | NRT 查询后生成 A、119900     |
| 后续处理改名 Dml | 商家名 B             | 商家行更新为 B，SKU 行已经是 119900  | 查询受影响 SKU，重建为 B、119900 |

SKU 事件和商家事件属于不同消息组，表格描述一种可能的处理顺序，不要求每次都按此顺序完成。关键是每次都只使用已应用的事件状态；如果改名先被应用，调价处理自然会读到 B。

如果处理调价时去源 DAO 查询商家，便会提前拿到 B，把尚未处理的事件结果混入当前目标计算。当前同步端没有源 DAO/DataSource 依赖，关联查询只发生在 Lucene。

这里采用逐条应用、逐步重算的方式：A、119900 是已应用行组合形成的中间状态，B、119900 是两条相关事件处理完成后的结果。源库停止继续修改，且全部相关事件按有效顺序成功处理后，目标应收敛到对应的商品业务状态。

目标计算不等待多张表作为同一源事务一起发布，也没有对外提供该源事务的原子可见性。事件遗漏、永久消费失败、关联数据丢失或旧事件乱序覆盖都会破坏收敛条件，不能仅凭 FIFO 或当前互斥锁推导无条件的最终一致性。整体定义见[总览第 1.1、1.2 节](01-data-synchronization-overview.md#11-异步同步与最终一致性)。

### 3.4 关联缺失、上下架与库存规则

不同表不属于同一 FIFO 消息组，不能假设它们一定按源事务中的顺序完成消费。

SKU 已到但款式/商家未到：先持久化 SKU 行，不输出不完整商品；款式/商家到达时会查询已保存的 SKU，再组装。库存先到但仓库未到：先保存库存行，不计入可售，仓库到达后重新计算。

SKU 不存在或下架、商家停用、款式或商家缺失时，组装结果为 null，删除最终商品文档。没有有效库存只让 inStock=false。规则仍是任一可配送仓满足 on_hand > reserved；标题仍由 brand、model、name 组合，内部备注不进入最终商品文档。

## 4. 并发、失败与重新打开索引

### 4.1 源记录分组与 SKU 聚合分组的区别

商城也使用通用连接器的“schema＋表名＋主键”规则。下面忽略相同的 schema，只列出每组的表和主键身份，不是实际编码字符串：

| 变化来自哪一行                                 | messageGroup 的分组依据                    | 可能影响哪个目标                |
|-----------------------------------------|---------------------------------------|-------------------------|
| product_variant.id=1001                 | product_variant、id=1001               | SKU 1001                |
| inventory 的 sku_id=1001、warehouse_id=10 | inventory、sku_id=1001、warehouse_id=10 | SKU 1001 的库存计算          |
| inventory 的 sku_id=1001、warehouse_id=20 | inventory、sku_id=1001、warehouse_id=20 | 仍是 SKU 1001 的库存计算       |
| merchant.id=1                           | merchant、id=1                         | 这个商家关联的所有 SKU，可能不止 1001 |

前三行虽然都可能修改 SKU 1001 的最终搜索文档，却是三个不同消息组。同一条仓库库存行反复修改时保持同组；同一 SKU 在不同仓库的库存行则不同组。`merchant.id=1` 也不会因为数字相同，就与其他表的 `id=1` 合为一组。

连接器只知道源记录的身份，不知道 product_variant 就是最终 SKU，也不知道商家、款式、库存和仓库应当如何关联。**当前没有实现“最终 SKU 相同，所有相关表的事件都进入同一消息组”。** 商家或仓库变化还可能同时影响多份商品文档，不能只取这行自己的 id 就当作统一 SKU 分组键。

当前 FIFO 分组不提供跨表处理顺序：一条 SKU 事件与该 SKU 的库存事件属于不同组，SDK 允许它们被分别调度；当前消费者虽然有两个工作线程且已开启分组加速，也不能据此承诺两条关联事件按源事务顺序完成。

### 4.2 关联更新的互斥范围

商品 apply 使用本实例监视器保护“行更新 → NRT 读取 → 商品重建 → commit”。如果不同表同时影响一个 SKU，不能先各自读一份状态，再让较早组装的文档晚写覆盖。锁在真实索引实现，而不是在一个额外 Map Service；外部查询仍独立读取已提交 Reader。

这把锁覆盖当前商品索引服务实例的整个 apply，不是按 SKU 建立多把锁。因此，SDK 可以并发调度不同消息组，但该实例中的两个商品更新仍要依次进入 apply；SKU 1001 和 SKU 1002 也不例外。当前采用的是“源记录分别保序＋目标关联更新整体串行”，没有实现“同 SKU 全链路串行、不同 SKU 全链路并行”。

这把锁只避免两个关联更新同时读写造成覆盖，不会把跨表消息重新排成源事务顺序。先到的事件使用索引里已经应用的关联行，后到的事件再重新计算受影响 SKU，处理过程见第 3.3、3.4 节。其同步粒度是源记录的顺序，而不是最终 SKU 的统一事件序列。

### 4.3 提交失败与重新打开索引

外部查询使用 DirectoryReader.open(directory)，内部关联使用 DirectoryReader.open(indexWriter)。NRT 视图只用于本次关联，不等于已经持久化或已确认消费，详见[第 04 章](04-lucene-index-and-query.md)。

失败前可能已有 Writer 待提交修改，本例没有事件级回滚。适配器不能提前返回成功；SDK 重试会按同一逻辑键重新应用行，重新列出 SKU 并写入目标。库存/SKU 删除仍从事件主键取得影响编号，不因行已删除而跳过重试。

成功 commit 后，关联行和生成的商品文档一起进入目标提交。商城用例在旧消费者正常退出后关闭并重新创建 Lucene 服务，再用同一消费组启动新消费者。后续只发送商家、库存的增量，不重新发送所有 SKU/款式/仓库；组装仍成功，说明关联数据来自原索引，而不是旧 Java 对象。所有结果检查继续排除关联行文档。

这不等于跨系统原子事务，也不解决任意旧事件重放覆盖、源模拟日志丢失或整份索引丢失。H2/Canal 的实验边界不变，不能因目标关联行已持久化就声称整个链路具有完整生产恢复协议。

## 5. 创建、关联更新、索引重开与删除案例

### 5.1 初始创建与事务回滚

业务任务先创建商家和两个仓库。一次 createProduct 故意令第二个 SKU 引用不存在的商家，数据库拒绝后整笔创建回滚；随后用相同款式和 SKU 主键正常创建，证明失败的创建没有占住这些源主键。

正常数据为：款式 100，名称 Nova phone、品牌 Acme、型号 N1；两个 SKU 均上架，商家启用。

| SKU  | 颜色    | 价格/分   | 库存           | 仓库状态 | 初始目标                               |
|------|-------|--------|--------------|------|------------------------------------|
| 1001 | black | 129900 | 仓 10：10，预留 2 | 可配送  | 标题 Acme N1 Nova phone，inStock=true |
| 1002 | white | 149900 | 仓 20：5，预留 1  | 不可配送 | 相同标题，inStock=false                 |

同一 SKU 1001 在两仓的行必须分别保存。仓 20 的数量已全部预留，即使稍后开启配送，也不能覆盖仓 10 的库存或凭空使 SKU 1001 有货。测试等待最终两篇文档及 phone 查询结果，不等待五表队列长度、批次号或线程名。

### 5.2 连续关联更新

一个业务任务连续提交商家改名、款式改名、SKU 1001 调价、仓 10 的 SKU 1001 库存更新、仓 20 开启配送。

| 最终字段         | SKU 1001         | SKU 1002         |
|--------------|------------------|------------------|
| merchantName | Acme flagship    | Acme flagship    |
| title        | Acme N1 Nova pro | Acme N1 Nova pro |
| priceCent    | 119900           | 149900           |
| inStock      | false，库存 2 已全部预留 | true，仓 20 现在可配送  |

旧词 phone 不再命中，新词 pro 命中两篇；价格区间 [100000, 120000] 只返回 SKU 1001。结果列表同时检查数量和内容，不能只转成 Set 掩盖重复文档。

### 5.3 消费暂停与索引重开后的增量处理

保持 Canal 发布器运行，先正常关闭旧消费者，再关闭旧 Lucene 服务并从相同 Directory 创建新服务。此时仍应查到上一步两份文档，查询不能返回其他关联行。

消费者尚未重启时，业务任务把商家改为 Acme reopened（相同值重复更新一次），并把 SKU 1001 在仓 10 的数量改为 5、预留 2。源库操作已经提交，目标查询却仍应是旧的 Acme flagship 和原库存状态，因为新 Dml 还没有被消费。

然后创建绑定新 Lucene 服务的 ProductAdapter/AdapterProcessor，使用同一消费组启动新 PushConsumer。等待结果变为：

- 两份文档商家名均为 Acme reopened，没有重复 SKU。
- SKU 1001 的 inStock 从 false 变为 true；价格仍是 119900。
- 款式、颜色、另一 SKU、仓库信息没有重新发送，必须使用原索引已经保存的关联行。
- 标题 pro 仍命中两篇，价格区间仍只命中 SKU 1001。

这不是进程崩溃恢复测试，也不靠人工构造 Dml 或清理源进度来重放全部数据。消费者的正常停止和重启是本案例真实生命周期的一部分，不是逐条消息的线程放行工具。

### 5.4 下架与删除

最后一个任务将 SKU 1001 下架，并调用 deleteVariant(1002)，由源事务先删库存再删 SKU。最终搜索为空。下架保留源行，删除移除源行，目标对这两种情况都删除对应文档。

每个阶段只等待该组业务输入对应的最终查询结果；没有为了观察局部过程逐层放行中间件，也没有新增进程或 main 方法。源事务提交后搜索暂时落后，仍是正常异步同步时序。

## 6. 文章与商城的职责对应

| 阶段     | 文章                                       | 商城                                       |
|--------|------------------------------------------|------------------------------------------|
| 源业务入口  | ArticleService                           | MallService                              |
| 源数据访问  | ArticleDao 自管单条操作连接                      | 五表 DAO 借用 Service 事务连接                   |
| 事件回调   | ArticleAdapter                           | ProductAdapter                           |
| 目标接口   | ArticleDocumentSearchService.apply       | ProductDocumentSearchService.apply       |
| 真实实现   | LuceneArticleDocumentSearchService.apply | LuceneProductDocumentSearchService.apply |
| 数据转换   | 本条完整文章行直接形成文档                            | 本条行先进入关联行索引，再用 NRT 查关联组装 SKU             |
| 最终目标动作 | save/delete/commit                       | save/delete/commit                       |

两者均使用搜索接口及真实 Lucene 实现。主要差异在于文章直接转换一行数据，商城需要维护多表关联状态并计算受影响的 SKU。

断点先从 MallService 到各表 DAO 和 Trigger，再沿中间件到 ProductAdapter.sync，随后进入 Lucene apply，看 writeSourceRow、NRT Reader、关联查询和最终提交。资源关闭顺序见[第 04 章](04-lucene-index-and-query.md)，源事务与消费确认见[第 01 章](01-data-synchronization-overview.md)。
