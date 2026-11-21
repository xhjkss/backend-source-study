package com.xhj.canal.parse.inbound.h2;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.xhj.canal.parse.inbound.AbstractEventParser;
import com.xhj.canal.parse.inbound.BinlogParser;
import com.xhj.canal.parse.inbound.ErosaConnection;
import com.xhj.canal.sink.CanalEventSink;

import java.util.List;

import javax.sql.DataSource;

/**
 * H2EventParser
 *
 * @author XJks
 * @description H2 输入适配，对照 MysqlEventParser 的采集角色；复用 AbstractEventParser 线程与提交骨架。
 * TODO:前提是数据库侧已建立变更表并注册 H2RowChangeTrigger；MODE=MySQL 不会生成 binlog。
 *   本类不创建这些设施、不触发业务 SQL；业务事务提交后，H2Connection 才能读取对应记录。
 *   example组装→Instance.start→本类继承的start→独立线程构造连接/解释器→dump→parse→Sink。
 *
 * <p>上游角色：{@link com.alibaba.otter.canal.parse.inbound.mysql.MysqlEventParser}；
 * 本例只替换连接和记录解释器，公共线程职责仍由 {@link com.xhj.canal.parse.inbound.AbstractEventParser} 承担。
 */
public final class H2EventParser extends AbstractEventParser<H2LogEvent> {
    /**
     * 当前Parser拥有的模拟源连接，重连保留本次运行已解析编号。
     */
    private final H2Connection h2Connection;

    /**
     * 绑定 H2 输入与事件出口，公共采集线程仍由父类 start 启动。
     *
     * @param destination        采集实例名，与 Server 注册名一致
     * @param dataSource         源 H2 数据库，不在解析器内创建业务表或 Trigger
     * @param eventSink          解析结果出口，与所属 Instance 的 Sink 为同一对象
     * @param pollIntervalMillis H2 查询及源重连的轮询间隔，单位毫秒
     */
    public H2EventParser(
            String destination,
            DataSource dataSource,
            CanalEventSink<List<CanalEntry.Entry>> eventSink,
            long pollIntervalMillis) {
        super(destination, eventSink, pollIntervalMillis);
        h2Connection = new H2Connection(dataSource, pollIntervalMillis);
    }

    /**
     * 选择 JSON 行记录解释器，保留上游 buildParser 的构造职责。
     *
     * <p>解释器选择参考：{@link com.alibaba.otter.canal.parse.inbound.mysql.AbstractMysqlEventParser#buildParser()}。本例选择H2LogParser；上游选择LogEventConvert，二者输入分别是JSON行记录与MySQL日志事件。
     */
    @Override
    protected BinlogParser<H2LogEvent> buildParser() {
        return new H2LogParser();
    }

    /**
     * 返回当前输入连接，外部业务JDBC连接不共享给解析线程。
     *
     * <p>源连接选择参考：{@link com.alibaba.otter.canal.parse.inbound.mysql.MysqlEventParser#buildErosaConnection()}。本例选择H2Connection，不连接MySQL。
     */
    @Override
    protected ErosaConnection<H2LogEvent> buildErosaConnection() {
        return h2Connection;
    }
}
