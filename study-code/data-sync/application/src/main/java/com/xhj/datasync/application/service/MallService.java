package com.xhj.datasync.application.service;

import com.xhj.datasync.application.dao.CatalogProductDao;
import com.xhj.datasync.application.dao.InventoryDao;
import com.xhj.datasync.application.dao.MerchantDao;
import com.xhj.datasync.application.dao.ProductVariantDao;
import com.xhj.datasync.application.dao.WarehouseDao;
import com.xhj.datasync.model.entity.CatalogProductEntity;
import com.xhj.datasync.model.entity.InventoryEntity;
import com.xhj.datasync.model.entity.MerchantEntity;
import com.xhj.datasync.model.entity.ProductVariantEntity;
import com.xhj.datasync.model.entity.WarehouseEntity;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

import javax.sql.DataSource;

/**
 * MallService
 *
 * @author XJks
 * @description 商城源业务入口，按表调用 DAO；只操作源数据库，不发送消息或更新目标文档。
 * TODO:单行操作自动提交；创建款式及其 SKU、删除 SKU 及其库存使用同一连接的显式事务。
 *   各表 Trigger 也使用该事务连接记录变化，失败时源行与日志一起回滚。
 *   这些事务不跨越 MQ 或索引，不能将同事务源行误称为目标一起原子可见。
 */
public class MallService {
    /**
     * 每个业务方法独占自己的连接，不跨线程共享。
     */
    private final DataSource dataSource;

    /**
     * 商家表 DAO。
     */
    private final MerchantDao merchantDao;

    /**
     * 商品款式表 DAO。
     */
    private final CatalogProductDao catalogProductDao;

    /**
     * SKU 表 DAO。
     */
    private final ProductVariantDao productVariantDao;

    /**
     * 仓库表 DAO。
     */
    private final WarehouseDao warehouseDao;

    /**
     * 库存表 DAO。
     */
    private final InventoryDao inventoryDao;

    /**
     * 显式注入按表分工的 DAO，不创建一个跨五张表的通用 MallDao。
     */
    public MallService(
            DataSource dataSource,
            MerchantDao merchantDao,
            CatalogProductDao catalogProductDao,
            ProductVariantDao productVariantDao,
            WarehouseDao warehouseDao,
            InventoryDao inventoryDao) {
        this.dataSource = dataSource;
        this.merchantDao = merchantDao;
        this.catalogProductDao = catalogProductDao;
        this.productVariantDao = productVariantDao;
        this.warehouseDao = warehouseDao;
        this.inventoryDao = inventoryDao;
    }

    // ==================== 单行新增与修改：源事务各自提交 ====================

    /**
     * 新增 MerchantEntity 对应的源行，Trigger 随本次 SQL 提交日志。
     */
    public void createMerchant(MerchantEntity merchantEntity) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            merchantDao.insert(connection, merchantEntity);
        }
    }

    /**
     * 修改 MerchantEntity 对应的源行，Trigger 随本次 SQL 提交日志。
     */
    public void updateMerchant(MerchantEntity merchantEntity) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            merchantDao.update(connection, merchantEntity);
        }
    }

    /**
     * 修改 CatalogProductEntity 对应的源行，Trigger 随本次 SQL 提交日志。
     */
    public void updateProduct(CatalogProductEntity catalogProductEntity) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            catalogProductDao.update(connection, catalogProductEntity);
        }
    }

    /**
     * 修改 ProductVariantEntity 对应的源行，Trigger 随本次 SQL 提交日志。
     */
    public void updateVariant(ProductVariantEntity productVariantEntity) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            productVariantDao.update(connection, productVariantEntity);
        }
    }

    /**
     * 新增 WarehouseEntity 对应的源行，Trigger 随本次 SQL 提交日志。
     */
    public void createWarehouse(WarehouseEntity warehouseEntity) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            warehouseDao.insert(connection, warehouseEntity);
        }
    }

    /**
     * 修改 WarehouseEntity 对应的源行，Trigger 随本次 SQL 提交日志。
     */
    public void updateWarehouse(WarehouseEntity warehouseEntity) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            warehouseDao.update(connection, warehouseEntity);
        }
    }

    /**
     * 新增 InventoryEntity 对应的源行，Trigger 随本次 SQL 提交日志。
     */
    public void createInventory(InventoryEntity inventoryEntity) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            inventoryDao.insert(connection, inventoryEntity);
        }
    }

    /**
     * 修改 InventoryEntity 对应的源行，Trigger 随本次 SQL 提交日志。
     */
    public void updateInventory(InventoryEntity inventoryEntity) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            inventoryDao.update(connection, inventoryEntity);
        }
    }

    // ==================== 跨表业务：同一连接内提交或回滚 ====================

    /**
     * 创建一个款式和所属 SKU；任一外键或字段检查失败，整笔创建和相应日志一起回滚。
     */
    public void createProduct(
            CatalogProductEntity catalogProductEntity,
            List<ProductVariantEntity> productVariantEntityList)
            throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                // 1. 源款式与 SKU 归属必须一致，不能悄悄插入另一款式的规格。
                catalogProductDao.insert(connection, catalogProductEntity);
                for (ProductVariantEntity productVariantEntity : productVariantEntityList) {
                    if (productVariantEntity.getProductId() != catalogProductEntity.getId()) {
                        throw new IllegalArgumentException("SKU 与款式不匹配");
                    }
                    productVariantDao.insert(connection, productVariantEntity);
                }

                // 2. 只有所有源行与 Trigger 日志都成功，才提交本次业务事务。
                connection.commit();
            } catch (SQLException | RuntimeException exception) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackException) {
                    exception.addSuppressed(rollbackException);
                }
                throw exception;
            }
        }
    }

    /**
     * 先删除库存，再删除 SKU；两步属于同一源事务，不由目标消费者代做业务级联。
     */
    public void deleteVariant(long skuId) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                inventoryDao.deleteBySkuId(connection, skuId);
                productVariantDao.deleteById(connection, skuId);
                connection.commit();
            } catch (SQLException | RuntimeException exception) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackException) {
                    exception.addSuppressed(rollbackException);
                }
                throw exception;
            }
        }
    }
}
