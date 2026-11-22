package com.xhj.datasync.application.dao;

import com.xhj.datasync.model.entity.MerchantEntity;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * MerchantDao
 *
 * @author XJks
 * @description 只访问 merchant 表，连接和事务由 {@link com.xhj.datasync.application.service.MallService} 拥有，不自行提交或关闭传入连接。
 * @see com.xhj.datasync.application.service.MallService#createMerchant
 * @see com.xhj.datasync.application.service.MallService#updateMerchant
 */
public class MerchantDao {
    /**
     * 插入一行；主键、外键和字段约束由数据库检查。
     */
    public void insert(Connection connection, MerchantEntity merchantEntity) throws SQLException {
        String sql = "INSERT INTO merchant (id, name, enabled) VALUES (?, ?, ?)";
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.setLong(1, merchantEntity.getId());
            preparedStatement.setString(2, merchantEntity.getName());
            preparedStatement.setBoolean(3, merchantEntity.isEnabled());
            preparedStatement.executeUpdate();
        }
    }

    /**
     * 更新已有行；找不到目标行时抛出异常，不能把未发生的修改当作成功。
     */
    public void update(Connection connection, MerchantEntity merchantEntity) throws SQLException {
        String sql = "UPDATE merchant SET name=?, enabled=? WHERE id=?";
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.setString(1, merchantEntity.getName());
            preparedStatement.setBoolean(2, merchantEntity.isEnabled());
            preparedStatement.setLong(3, merchantEntity.getId());
            if (preparedStatement.executeUpdate() != 1) {
                throw new SQLException("更新 merchant 失败：目标行不存在");
            }
        }
    }
}
