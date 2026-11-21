package com.xhj.canal.client.adapter.support;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.alibaba.otter.canal.protocol.Message;

import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * MessageUtil
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.client.adapter.support.MessageUtil} 的 parse4Dml：在离开采集协议时把 Entry 转成目标使用的 Dml。
 * TODO:Parser/Sink/Store 内部保留 Entry；Dml 只在模拟日志编码和 MQ 扁平载荷使用，不充当采集内核的 Event。
 */
public final class MessageUtil {
    /**
     * 静态转换工具不创建实例。
     */
    private MessageUtil() {
    }

    /**
     * 解释 ROWDATA；当前每个返回 Dml 恰好一行，保留 UPDATE 完整旧行和 SQL NULL。
     *
     * <p>上游入口：{@link com.alibaba.otter.canal.client.adapter.support.MessageUtil#parse4Dml(java.lang.String, java.lang.String, com.alibaba.otter.canal.protocol.Message)}。本例省略未使用的destination/groupId，按行生成不可变Dml。
     */
    public static List<Dml> parse4Dml(Message message) {
        List<Dml> dmlList = new ArrayList<>();
        for (CanalEntry.Entry entry : message.getEntries()) {
            if (entry.getEntryType() != CanalEntry.EntryType.ROWDATA) continue;
            try {
                CanalEntry.RowChange rowChange =
                        CanalEntry.RowChange.parseFrom(entry.getStoreValue());
                for (CanalEntry.RowData rowData : rowChange.getRowDatasList()) {
                    List<CanalEntry.Column> columnList =
                            rowChange.getEventType() == CanalEntry.EventType.DELETE
                                    ? rowData.getBeforeColumnsList()
                                    : rowData.getAfterColumnsList();
                    List<String> pkNameList = new ArrayList<>();
                    for (CanalEntry.Column column : columnList)
                        if (column.getIsKey()) pkNameList.add(column.getName());
                    Map<String, Object> columnName2ValueMap = toRow(columnList);
                    Map<String, Object> columnName2OldValueMap =
                            rowChange.getEventType() == CanalEntry.EventType.UPDATE
                                    ? toRow(rowData.getBeforeColumnsList())
                                    : null;
                    dmlList.add(
                            new Dml(
                                    entry.getHeader().getSchemaName(),
                                    entry.getHeader().getTableName(),
                                    rowChange.getEventType().name(),
                                    pkNameList,
                                    columnName2ValueMap,
                                    columnName2OldValueMap));
                }
            } catch (com.google.protobuf.InvalidProtocolBufferException exception) {
                throw new IllegalArgumentException("无法解析行变化协议", exception);
            }
        }
        return List.copyOf(dmlList);
    }

    /**
     * 将协议列按 JDBC 类型恢复为当前支持的 Java 标量，null 不转成字符串。
     */
    private static Map<String, Object> toRow(List<CanalEntry.Column> columnList) {
        Map<String, Object> columnName2ValueMap = new LinkedHashMap<>();
        for (CanalEntry.Column column : columnList) {
            Object value = null;
            if (!column.getIsNull())
                value =
                        switch (column.getSqlType()) {
                            case Types.BIGINT, Types.INTEGER, Types.SMALLINT, Types.TINYINT -> Long.valueOf(column.getValue());
                            case Types.DOUBLE, Types.FLOAT, Types.REAL -> Double.valueOf(column.getValue());
                            case Types.BOOLEAN, Types.BIT -> Boolean.valueOf(column.getValue());
                            case Types.VARCHAR, Types.CHAR -> column.getValue();
                            default -> throw new IllegalArgumentException(
                                    "不支持的列类型: " + column.getSqlType());
                        };
            columnName2ValueMap.put(column.getName(), value);
        }
        return columnName2ValueMap;
    }
}
