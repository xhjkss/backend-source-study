package com.xhj.datasync.application.dao;

import com.xhj.datasync.model.entity.InventoryEntity;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * InventoryDao
 *
 * @author XJks
 * @description 只访问 inventory 表，连接和事务由 {@link com.xhj.datasync.application.service.MallService} 拥有，不自行提交或关闭传入连接。
 * @see com.xhj.datasync.application.service.MallService#createInventory
 * @see com.xhj.datasync.application.service.MallService#updateInventory
 * @see com.xhj.datasync.application.service.MallService#deleteVariant
 */
public class InventoryDao {
    /**
     * 插入一行；主键、外键和字段约束由数据库检查。
     */
    public void insert(Connection connection, InventoryEntity inventoryEntity) throws SQLException {
        String sql =
                "INSERT INTO inventory (sku_id, warehouse_id, on_hand, reserved) VALUES (?, ?, ?, ?)";
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.setLong(1, inventoryEntity.getSkuId());
            preparedStatement.setLong(2, inventoryEntity.getWarehouseId());
            preparedStatement.setInt(3, inventoryEntity.getOnHand());
            preparedStatement.setInt(4, inventoryEntity.getReserved());
            preparedStatement.executeUpdate();
        }
    }

    /**
     * 更新已有行；找不到目标行时抛出异常，不能把未发生的修改当作成功。
     */
    public void update(Connection connection, InventoryEntity inventoryEntity) throws SQLException {
        String sql = "UPDATE inventory SET on_hand=?, reserved=? WHERE sku_id=? AND warehouse_id=?";
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.setInt(1, inventoryEntity.getOnHand());
            preparedStatement.setInt(2, inventoryEntity.getReserved());
            preparedStatement.setLong(3, inventoryEntity.getSkuId());
            preparedStatement.setLong(4, inventoryEntity.getWarehouseId());
            if (preparedStatement.executeUpdate() != 1) {
                throw new SQLException("更新 inventory 失败：目标行不存在");
            }
        }
    }

    /**
     * 删除指定 SKU 的所有仓库库存，仍由调用方控制提交。
     */
    public void deleteBySkuId(Connection connection, long skuId) throws SQLException {
        try (PreparedStatement preparedStatement =
                     connection.prepareStatement("DELETE FROM inventory WHERE sku_id=?")) {
            preparedStatement.setLong(1, skuId);
            preparedStatement.executeUpdate();
        }
    }
}
