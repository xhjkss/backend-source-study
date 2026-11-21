package com.xhj.canal.client.adapter.support;

import com.google.gson.annotations.SerializedName;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Dml
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.client.adapter.support.Dml}，保留库表、类型、主键和一行新旧值。
 * TODO:数据库侧 Trigger 构造 Dml 编码进模拟日志；采集 Parser 随后解释为 CanalEntry.Entry。
 *   内核 Sink/Store 不存 Dml，MQ 发送边界经 {@link MessageUtil#parse4Dml} 转回目标载荷；接收端用 {@link DmlCodec#decode(String)} 还原。
 *   每次变化产生新对象，不在原事件上更新data；UPDATE保留完整旧行，DELETE的data是被删除行。
 */
public final class Dml {
    /**
     * 本例是 H2 schema，对应 Canal 的数据库/schema 归属，不是 JDBC URL。
     */
    private final String database;

    /**
     * 源表名，不包含 schema。
     */
    private final String table;

    /**
     * INSERT、UPDATE 或 DELETE，与源项目字段命名及值对齐。
     */
    private final String type;

    /**
     * 按数据库主键顺序排列的列名，用于通用消息组路由。
     */
    @SerializedName("pkNames")
    private final List<String> pkNameList;

    /**
     * 单行变化数据；删除时也保留被删除行，不能丢掉其主键。
     */
    @SerializedName("data")
    private final List<Map<String, Object>> dataList;

    /**
     * 更新前的完整行，插入与删除为空列表。
     */
    @SerializedName("old")
    private final List<Map<String, Object>> oldList;

    /**
     * 固定一行变化的快照；当前 H2 模拟器支持 JSON 标量列，不声明支持所有 SQL 类型。
     */
    public Dml(
            String database,
            String table,
            String type,
            List<String> pkNameList,
            Map<String, Object> columnName2ValueMap,
            Map<String, Object> columnName2OldValueMap) {
        this.database = Objects.requireNonNull(database, "database");
        this.table = Objects.requireNonNull(table, "table");
        if (!List.of("INSERT", "UPDATE", "DELETE").contains(type)) {
            throw new IllegalArgumentException("不支持的行变更类型: " + type);
        }
        this.type = type;
        this.pkNameList = List.copyOf(pkNameList);
        if (this.pkNameList.isEmpty()) {
            throw new IllegalArgumentException("源表必须有主键");
        }
        Map<String, Object> columnName2DataValueMap = snapshot(columnName2ValueMap);
        for (String pkName : this.pkNameList) {
            Objects.requireNonNull(columnName2DataValueMap.get(pkName), "主键列: " + pkName);
        }
        dataList = List.of(columnName2DataValueMap);
        if ("UPDATE".equals(type)) {
            Map<String, Object> columnName2BeforeValueMap =
                    snapshot(
                            Objects.requireNonNull(
                                    columnName2OldValueMap, "columnName2OldValueMap"));
            for (String pkName : this.pkNameList) {
                if (!Objects.equals(
                        columnName2BeforeValueMap.get(pkName),
                        columnName2DataValueMap.get(pkName))) {
                    throw new IllegalArgumentException("本例不支持修改主键: " + pkName);
                }
            }
            oldList = List.of(columnName2BeforeValueMap);
        } else {
            oldList = List.of();
        }
    }

    /**
     * SQL NULL 合法，不能用会拒绝 null 值的 Map.copyOf。
     */
    private static Map<String, Object> snapshot(Map<String, Object> columnName2ValueMap) {
        return Collections.unmodifiableMap(
                new LinkedHashMap<>(
                        Objects.requireNonNull(columnName2ValueMap, "columnName2ValueMap")));
    }

    /**
     * 返回 schema。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.client.adapter.support.Dml#getDatabase()}。
     */
    public String getDatabase() {
        return database;
    }

    /**
     * 返回源表名。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.client.adapter.support.Dml#getTable()}。
     */
    public String getTable() {
        return table;
    }

    /**
     * 返回变更类型。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.client.adapter.support.Dml#getType()}。
     */
    public String getType() {
        return type;
    }

    /**
     * 对应官方 pkNames，局部与字段命名使用类型后缀。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.client.adapter.support.Dml#getPkNames()}。
     */
    public List<String> getPkNames() {
        return pkNameList;
    }

    /**
     * 对应官方 data；本例恰好一行，不是任意批次。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.client.adapter.support.Dml#getData()}。
     */
    public List<Map<String, Object>> getData() {
        return dataList;
    }

    /**
     * 对应官方 old；本例 UPDATE 是完整旧行。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.client.adapter.support.Dml#getOld()}。
     */
    public List<Map<String, Object>> getOld() {
        return oldList;
    }
}
