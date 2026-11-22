package com.xhj.datasync.application.dao;

import com.xhj.datasync.model.entity.ProductVariantEntity;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * ProductVariantDao
 *
 * @author XJks
 * @description 只访问 product_variant 表，连接和事务由 {@link com.xhj.datasync.application.service.MallService} 拥有，不自行提交或关闭传入连接。
 * @see com.xhj.datasync.application.service.MallService#createProduct
 * @see com.xhj.datasync.application.service.MallService#updateVariant
 * @see com.xhj.datasync.application.service.MallService#deleteVariant
 */
public class ProductVariantDao {
    /**
     * 插入一行；主键、外键和字段约束由数据库检查。
     */
    public void insert(Connection connection, ProductVariantEntity productVariantEntity)
            throws SQLException {
        String sql =
                "INSERT INTO product_variant (id, product_id, merchant_id, merchant_sku, color, price_cent, on_sale) VALUES (?, ?, ?, ?, ?, ?, ?)";
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.setLong(1, productVariantEntity.getId());
            preparedStatement.setLong(2, productVariantEntity.getProductId());
            preparedStatement.setLong(3, productVariantEntity.getMerchantId());
            preparedStatement.setString(4, productVariantEntity.getMerchantSku());
            preparedStatement.setString(5, productVariantEntity.getColor());
            preparedStatement.setLong(6, productVariantEntity.getPriceCent());
            preparedStatement.setBoolean(7, productVariantEntity.isOnSale());
            preparedStatement.executeUpdate();
        }
    }

    /**
     * 更新已有行；找不到目标行时抛出异常，不能把未发生的修改当作成功。
     */
    public void update(Connection connection, ProductVariantEntity productVariantEntity)
            throws SQLException {
        String sql =
                "UPDATE product_variant SET product_id=?, merchant_id=?, merchant_sku=?, color=?, price_cent=?, on_sale=? WHERE id=?";
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.setLong(1, productVariantEntity.getProductId());
            preparedStatement.setLong(2, productVariantEntity.getMerchantId());
            preparedStatement.setString(3, productVariantEntity.getMerchantSku());
            preparedStatement.setString(4, productVariantEntity.getColor());
            preparedStatement.setLong(5, productVariantEntity.getPriceCent());
            preparedStatement.setBoolean(6, productVariantEntity.isOnSale());
            preparedStatement.setLong(7, productVariantEntity.getId());
            if (preparedStatement.executeUpdate() != 1) {
                throw new SQLException("更新 product_variant 失败：目标行不存在");
            }
        }
    }

    /**
     * 删除指定 SKU 行，仍由调用方控制提交。
     */
    public void deleteById(Connection connection, long skuId) throws SQLException {
        try (PreparedStatement preparedStatement =
                     connection.prepareStatement("DELETE FROM product_variant WHERE id=?")) {
            preparedStatement.setLong(1, skuId);
            preparedStatement.executeUpdate();
        }
    }
}
