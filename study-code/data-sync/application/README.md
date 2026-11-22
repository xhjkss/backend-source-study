# application：源端业务

文章和商城源业务共用标准 JDBC 访问方式，不依赖 Canal、MQ、目标 Document 或 Lucene。连接来自使用方提供的 DataSource，示例使用 H2。

## 文章：单表入门

- [ArticleEntity](src/main/java/com/xhj/datasync/model/entity/ArticleEntity.java)：源文章行。
- [ArticleDao](src/main/java/com/xhj/datasync/application/dao/ArticleDao.java)：每次操作自己取得并关闭连接。
- [ArticleService](src/main/java/com/xhj/datasync/application/service/ArticleService.java)：增改删与离线读取。

## 商城：按表 DAO 与业务事务

[MerchantEntity](src/main/java/com/xhj/datasync/model/entity/MerchantEntity.java)、[CatalogProductEntity](src/main/java/com/xhj/datasync/model/entity/CatalogProductEntity.java)、[ProductVariantEntity](src/main/java/com/xhj/datasync/model/entity/ProductVariantEntity.java)、[WarehouseEntity](src/main/java/com/xhj/datasync/model/entity/WarehouseEntity.java)、[InventoryEntity](src/main/java/com/xhj/datasync/model/entity/InventoryEntity.java) 分别对应商家、款式、SKU、仓库和库存。

各表 DAO 分别承担单表 SQL 访问。[MallService](src/main/java/com/xhj/datasync/application/service/MallService.java) 拥有连接和事务：单行操作自动提交；创建款式与 SKU、删除库存与 SKU 使用同一显式事务。商城 DAO 只关闭自己的 PreparedStatement，不关闭借用连接。

H2 Trigger、日志表和整体环境由案例安装。源业务提交覆盖业务行及同事务日志，不覆盖 Canal、MQ 或目标索引。详细边界见[第 01 章](../study-docs/01-data-synchronization-overview.md)和[第 03 章](../study-docs/03-mall-synchronization.md)，运行入口见[学习单元 README](../README.md)。
