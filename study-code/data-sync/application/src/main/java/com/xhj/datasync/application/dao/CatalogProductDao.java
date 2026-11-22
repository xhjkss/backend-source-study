package com.xhj.datasync.application.dao;

import com.xhj.datasync.model.entity.CatalogProductEntity;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * CatalogProductDao
 *
 * @author XJks
 * @description 只访问 catalog_product 表，连接和事务由 {@link com.xhj.datasync.application.service.MallService} 拥有，不自行提交或关闭传入连接。
 * @see com.xhj.datasync.application.service.MallService#createProduct
 * @see com.xhj.datasync.application.service.MallService#updateProduct
 */
public class CatalogProductDao {
    /**
     * 插入一行；主键、外键和字段约束由数据库检查。
     */
    public void insert(Connection connection, CatalogProductEntity catalogProductEntity)
            throws SQLException {
        String sql =
                "INSERT INTO catalog_product (id, name, brand, model, internal_note) VALUES (?, ?, ?, ?, ?)";
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.setLong(1, catalogProductEntity.getId());
            preparedStatement.setString(2, catalogProductEntity.getName());
            preparedStatement.setString(3, catalogProductEntity.getBrand());
            preparedStatement.setString(4, catalogProductEntity.getModel());
            preparedStatement.setString(5, catalogProductEntity.getInternalNote());
            preparedStatement.executeUpdate();
        }
    }

    /**
     * 更新已有行；找不到目标行时抛出异常，不能把未发生的修改当作成功。
     */
    public void update(Connection connection, CatalogProductEntity catalogProductEntity)
            throws SQLException {
        String sql =
                "UPDATE catalog_product SET name=?, brand=?, model=?, internal_note=? WHERE id=?";
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.setString(1, catalogProductEntity.getName());
            preparedStatement.setString(2, catalogProductEntity.getBrand());
            preparedStatement.setString(3, catalogProductEntity.getModel());
            preparedStatement.setString(4, catalogProductEntity.getInternalNote());
            preparedStatement.setLong(5, catalogProductEntity.getId());
            if (preparedStatement.executeUpdate() != 1) {
                throw new SQLException("更新 catalog_product 失败：目标行不存在");
            }
        }
    }
}
