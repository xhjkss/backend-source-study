package com.xhj.datasync.application.dao;

import com.xhj.datasync.model.entity.WarehouseEntity;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * WarehouseDao
 *
 * @author XJks
 * @description 只访问 warehouse 表，连接和事务由 {@link com.xhj.datasync.application.service.MallService} 拥有，不自行提交或关闭传入连接。
 * @see com.xhj.datasync.application.service.MallService#createWarehouse
 * @see com.xhj.datasync.application.service.MallService#updateWarehouse
 */
public class WarehouseDao {
    /**
     * 插入一行；主键、外键和字段约束由数据库检查。
     */
    public void insert(Connection connection, WarehouseEntity warehouseEntity) throws SQLException {
        String sql = "INSERT INTO warehouse (id, name, serviceable) VALUES (?, ?, ?)";
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.setLong(1, warehouseEntity.getId());
            preparedStatement.setString(2, warehouseEntity.getName());
            preparedStatement.setBoolean(3, warehouseEntity.isServiceable());
            preparedStatement.executeUpdate();
        }
    }

    /**
     * 更新已有行；找不到目标行时抛出异常，不能把未发生的修改当作成功。
     */
    public void update(Connection connection, WarehouseEntity warehouseEntity) throws SQLException {
        String sql = "UPDATE warehouse SET name=?, serviceable=? WHERE id=?";
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.setString(1, warehouseEntity.getName());
            preparedStatement.setBoolean(2, warehouseEntity.isServiceable());
            preparedStatement.setLong(3, warehouseEntity.getId());
            if (preparedStatement.executeUpdate() != 1) {
                throw new SQLException("更新 warehouse 失败：目标行不存在");
            }
        }
    }
}
