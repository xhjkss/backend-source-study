package com.xhj.canal.simulator.h2;

import com.xhj.canal.client.adapter.support.Dml;
import com.xhj.canal.client.adapter.support.DmlCodec;
import com.xhj.canal.parse.inbound.h2.H2Connection;

import org.h2.api.Trigger;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * H2RowChangeTrigger
 *
 * @author XJks
 * @description 数据库侧输入前提：H2 在业务 SQL 的 AFTER ROW 时调用，本类把行变化写入同事务变更表。
 * TODO:H2 没有本实验可直接接入 Canal 的 MySQL binlog/复制订阅接口，MODE=MySQL 也不会产生 binlog。
 *   因此由本类捕获 oldRow/newRow，编码 Dml JSON 写入 canal_change_log，供独立采集连接读取。
 *   这是当前 H2 输入的前置设施，不是 Canal 内核；真实 MySQL 提供 binlog，不需要本例 Trigger 或表。
 *   未注册对应表的 Trigger 就不会记录该表变化；JSON 正文不是 MySQL binlog 二进制格式。
 * <p>
 * TODO:fire 不是提交回调。只使用 H2 传入的 Connection 写日志，不在这里 commit、rollback 或发送 MQ。
 *   业务 COMMIT 时业务修改与变更记录一起提交，业务 ROLLBACK 时一起撤销；另一连接只读已提交记录。
 *   原子性仅限当前数据库事务内的两项操作，不覆盖 Canal 缓冲、MQ 发送和目标更新；本例内存库不保证跨进程恢复。
 * <p>
 * TODO:本类属于数据库侧模拟插件，放在 example 不表示它是业务方手动调用的监听器。
 *   测试 setUp 通过 JDBC 执行 CREATE TRIGGER 注册本类，H2 随后调用 {@link #init(Connection, String, String, String, boolean, int)}。
 *   业务 SQL 入口 → H2 行操作 → {@link #fire(Connection, Object[], Object[])} → 新建 {@link Dml}
 *   → {@link DmlCodec#encode(Dml)} → 同业务事务追加日志；业务 commit/rollback 决定日志是否对其他连接可见。
 *   这条链不调用 CanalServer，也不直接发送 MQ；本类不是原 Canal 的 binlog Parser。
 *
 * <p>数据库接口：{@link org.h2.api.Trigger}。Canal原框架没有同名Trigger类，不能为其虚构Canal上游对应。
 */
public final class H2RowChangeTrigger implements Trigger {
    /**
     * 数据库注册 → {@link #init(Connection, String, String, String, boolean, int)} 设置；fire 只读，作为 Dml.database。
     */
    private String schemaName;

    /**
     * 数据库注册 → {@link #init(Connection, String, String, String, boolean, int)} 设置绑定表名，行操作不重设。
     */
    private String tableName;

    /**
     * {@link #init(Connection, String, String, String, boolean, int)} 从列元数据创建，fire 按此顺序映射 oldRow/newRow；不是事件缓存。
     */
    private List<String> columnNameList;

    /**
     * {@link #init(Connection, String, String, String, boolean, int)} 按 KEY_SEQ 创建；fire 只读取以构造 Dml 主键列名。
     */
    private List<String> pkNameList;

    /**
     * 从真实表元数据取得列和主键，不硬编码领域字段；只支持 AFTER ROW 的 INSERT/UPDATE/DELETE。
     *
     * <p>数据库回调：{@link org.h2.api.Trigger#init(java.sql.Connection, java.lang.String, java.lang.String, java.lang.String, boolean, int)}。这是H2接口，不是Canal同名骨架；由CREATE TRIGGER触发元数据初始化。
     */
    @Override
    public void init(
            Connection connection,
            String schemaName,
            String triggerName,
            String tableName,
            boolean before,
            int type)
            throws SQLException {
        if (before || (type & ~(INSERT | UPDATE | DELETE)) != 0) {
            throw new SQLException("本模拟器只支持 AFTER INSERT/UPDATE/DELETE 行触发器");
        }
        this.schemaName = schemaName;
        this.tableName = tableName;
        Map<Integer, String> position2ColumnNameMap = new TreeMap<>();
        try (ResultSet resultSet =
                     connection
                             .getMetaData()
                             .getColumns(connection.getCatalog(), schemaName, tableName, null)) {
            while (resultSet.next()) {
                // 本轮只支持基本 JSON 标量，拒绝会被 Long/Double 解码误解的 DECIMAL/日期/二进制。
                switch (resultSet.getInt("DATA_TYPE")) {
                    case Types.BIGINT,
                         Types.INTEGER,
                         Types.SMALLINT,
                         Types.TINYINT,
                         Types.VARCHAR,
                         Types.CHAR,
                         Types.BOOLEAN,
                         Types.BIT,
                         Types.DOUBLE,
                         Types.REAL,
                         Types.FLOAT -> {
                    }
                    default -> throw new SQLException(
                            "本例不支持的 SQL 列类型: " + resultSet.getString("TYPE_NAME"));
                }
                position2ColumnNameMap.put(
                        resultSet.getInt("ORDINAL_POSITION"), resultSet.getString("COLUMN_NAME"));
            }
        }
        columnNameList = List.copyOf(position2ColumnNameMap.values());
        Map<Integer, String> sequence2PkNameMap = new TreeMap<>();
        try (ResultSet resultSet =
                     connection
                             .getMetaData()
                             .getPrimaryKeys(connection.getCatalog(), schemaName, tableName)) {
            while (resultSet.next()) {
                sequence2PkNameMap.put(
                        resultSet.getInt("KEY_SEQ"), resultSet.getString("COLUMN_NAME"));
            }
        }
        pkNameList = List.copyOf(sequence2PkNameMap.values());
        if (pkNameList.isEmpty()) {
            throw new SQLException("被采集的表必须有主键: " + tableName);
        }
    }

    /**
     * 将本次行变化写入同事务变更表，不直接读写 H2 存储/恢复文件或 MySQL binlog。
     * TODO:业务 SQL → H2 行回调 → 使用参数 connection 写变更记录 → 返回业务线程等待提交/回滚。
     *   写日志异常向 H2 传播，不吞掉异常让本次业务语句假装成功；业务方仍按自己的事务边界回滚。
     *   不能改用另一个连接、内存队列或 MQ 替代同事务写入，它们的副作用不会随本事务自动撤销。
     *
     * <p>数据库回调：{@link org.h2.api.Trigger#fire(java.sql.Connection, java.lang.Object[], java.lang.Object[])}。仅在业务事务内记录日志，后续读取属于H2Connection。
     */
    @Override
    public void fire(Connection connection, Object[] oldRow, Object[] newRow) throws SQLException {

        // 1. 区分三类变化；删除的 data 仍使用旧行，保留主键供下游定位。
        String type = oldRow == null ? "INSERT" : newRow == null ? "DELETE" : "UPDATE";
        Map<String, Object> columnName2ValueMap = toRowMap(newRow == null ? oldRow : newRow);
        Map<String, Object> columnName2OldValueMap =
                "UPDATE".equals(type) ? toRowMap(oldRow) : null;
        Dml dml =
                new Dml(
                        schemaName,
                        tableName,
                        type,
                        pkNameList,
                        columnName2ValueMap,
                        columnName2OldValueMap);

        // 2. 必须沿用原业务连接；另开自动提交连接会导致业务回滚后仍留下日志。
        String sql = "INSERT INTO " + H2Connection.TABLE_NAME + " (body) VALUES (?)";
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.setString(1, DmlCodec.encode(dml));
            preparedStatement.executeUpdate();
        }
    }

    /**
     * 把 H2 的一行数组转换成稳定列名映射；支持数字、文本、布尔和 NULL。
     */
    private Map<String, Object> toRowMap(Object[] row) throws SQLException {
        Map<String, Object> columnName2ValueMap = new LinkedHashMap<>();
        for (int index = 0; index < columnNameList.size(); index++) {
            Object value = row[index];
            if (value != null
                    && !(value instanceof Number
                    || value instanceof String
                    || value instanceof Boolean)) {
                throw new SQLException(
                        "本例尚未支持的列类型: "
                                + columnNameList.get(index)
                                + " / "
                                + value.getClass().getName());
            }
            columnName2ValueMap.put(columnNameList.get(index), value);
        }
        return columnName2ValueMap;
    }
}
