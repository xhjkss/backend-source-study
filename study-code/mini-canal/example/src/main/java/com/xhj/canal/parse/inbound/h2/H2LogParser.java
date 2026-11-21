package com.xhj.canal.parse.inbound.h2;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.xhj.canal.client.adapter.support.Dml;
import com.xhj.canal.client.adapter.support.DmlCodec;
import com.xhj.canal.common.AbstractCanalLifeCycle;
import com.xhj.canal.parse.inbound.BinlogParser;

import java.sql.Types;
import java.util.List;
import java.util.Map;

/**
 * H2LogParser
 *
 * @author XJks
 * @description H2 JSON 变更记录的解释器；实现 BinlogParser 骨架接口，但不解析 MySQL binlog 二进制格式。
 * TODO:H2 没有本例可直接订阅的 MySQL binlog；数据库侧 Trigger 先在业务事务中写变更表。
 *   本类读取 H2LogEvent.body 中的 Dml JSON，构造 CanalEntry.Entry/RowChange/RowData/Column。
 *   因输入是 JSON 行记录而命名 H2LogParser；协议输出相同不代表与 MySQL binlog 格式或复制协议相同。
 *   本类不查询数据库、不生成日志、不发送 MQ；查询属于 H2Connection，写记录属于 H2RowChangeTrigger。
 * <p>
 * TODO:根入口：Instance.start → AbstractEventParser.start → 采集线程 → H2Connection.dump
 *   → {@link #parse(H2LogEvent)} → EntryEventSink.sink → Store.put。
 *   Header.logfileName 借用为变更表名，logfileOffset 借用为记录 ID，不是文件名和字节偏移；
 *   Store.putSequence 是另行分配的缓冲序号，不能与记录 ID 或事务提交顺序混同。
 *
 * <p>上游接口：{@link com.alibaba.otter.canal.parse.inbound.BinlogParser}；
 * 源事件转 Entry 的职责对照 {@link com.alibaba.otter.canal.parse.inbound.mysql.dbsync.LogEventConvert}。
 * 上游接收 MySQL LogEvent，本例接收 {@link H2LogEvent}，不是二进制协议的替代实现。
 */
public final class H2LogParser extends AbstractCanalLifeCycle implements BinlogParser<H2LogEvent> {
    /**
     * 将已提交 JSON 行记录转换为协议事件；使用 Canal 协议不表示输入记录是 binlog。
     * TODO:body 解码为 Dml → 新旧行写入 RowData → 操作类型写入 RowChange
     *   → 表名/记录 ID 写入 Header 的模拟位置字段 → 输出 ROWDATA Entry。
     *   每次转换新建事件对象，不修改源业务表或日志表，也不推进 Meta 的确认游标。
     *
     * <p>接口职责参考：{@link com.alibaba.otter.canal.parse.inbound.BinlogParser#parse(java.lang.Object, boolean)}。本例解释JSON行日志为Entry，不声称实现MySQL字节解析。
     */
    @Override
    public CanalEntry.Entry parse(H2LogEvent h2LogEvent) {
        if (!running) throw new IllegalStateException("行解析器未启动");
        Dml dml = DmlCodec.decode(h2LogEvent.body());
        CanalEntry.RowData.Builder rowDataBuilder = CanalEntry.RowData.newBuilder();
        if (!dml.getOld().isEmpty())
            addColumns(rowDataBuilder, dml.getOld().get(0), dml.getPkNames(), true);
        boolean delete = "DELETE".equals(dml.getType());
        addColumns(rowDataBuilder, dml.getData().get(0), dml.getPkNames(), delete);
        CanalEntry.RowData rowData = rowDataBuilder.build();
        CanalEntry.RowChange rowChange =
                CanalEntry.RowChange.newBuilder()
                        .setEventType(CanalEntry.EventType.valueOf(dml.getType()))
                        .addRowDatas(rowData)
                        .build();
        CanalEntry.Header header =
                CanalEntry.Header.newBuilder()
                        .setSchemaName(dml.getDatabase())
                        .setTableName(dml.getTable())
                        .setLogfileName(H2Connection.TABLE_NAME)
                        .setLogfileOffset(h2LogEvent.id())
                        .build();
        return CanalEntry.Entry.newBuilder()
                .setHeader(header)
                .setEntryType(CanalEntry.EntryType.ROWDATA)
                .setStoreValue(rowChange.toByteString())
                .build();
    }

    /**
     * 根据 JSON 值推断本例使用的协议列类型；SQL NULL 仍有独立空标志。
     * TODO:日志没有保存完整 DDL 类型，整数统一为 BIGINT、浮点为 DOUBLE、布尔为 BOOLEAN，
     *   文本与 null 的类型标签为 VARCHAR；null 是否为空由 isNull 表示，不是字符串空值。
     *   这是行值语义的适配，不是还原源列精度、长度或全部 SQL 类型。
     */
    private void addColumns(
            CanalEntry.RowData.Builder rowDataBuilder,
            Map<String, Object> columnName2ValueMap,
            List<String> pkNameList,
            boolean before) {
        for (Map.Entry<String, Object> columnEntry : columnName2ValueMap.entrySet()) {
            Object value = columnEntry.getValue();
            int sqlType;
            if (value instanceof Boolean) {
                sqlType = Types.BOOLEAN;
            } else if (value instanceof Float || value instanceof Double) {
                sqlType = Types.DOUBLE;
            } else if (value instanceof Number) {
                sqlType = Types.BIGINT;
            } else {
                sqlType = Types.VARCHAR;
            }
            CanalEntry.Column column =
                    CanalEntry.Column.newBuilder()
                            .setName(columnEntry.getKey())
                            .setIsKey(pkNameList.contains(columnEntry.getKey()))
                            .setIsNull(value == null)
                            .setValue(value == null ? "" : value.toString())
                            .setSqlType(sqlType)
                            .build();
            if (before) rowDataBuilder.addBeforeColumns(column);
            else rowDataBuilder.addAfterColumns(column);
        }
    }
}
