package com.xhj.canal.parse.inbound.h2;

import com.xhj.canal.parse.inbound.ErosaConnection;
import com.xhj.canal.parse.inbound.SinkFunction;

import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

import javax.sql.DataSource;

/**
 * H2Connection
 *
 * @author XJks
 * @description 通过 JDBC 读取 H2 变更表，适配 ErosaConnection 的 connect/dump/disconnect；不实现 MySQL 复制协议。
 * TODO:本例输入前提是 H2RowChangeTrigger 在业务事务中写 canal_change_log；H2 不会自动创建该表。
 *   本类使用另一份 READ_COMMITTED 连接，只查询已提交记录，不轮询业务表当前值，不读取 H2 存储/恢复文件。
 *   业务提交决定记录是否成立；采集成功、Canal 批次确认或 MQ 消费确认都不负责提交源业务事务。
 * TODO:Controller→Instance→Parser线程调用 connect/dump；独立 READ_COMMITTED 连接只读已提交日志。
 *   dump → SinkFunction → BinlogParser.parse → EntryEventSink → Store.put 成功后才把本条id加入 parsedLogIdSet。
 *   集合只由 Parser 线程修改，表示“进入解析后缓冲”，不是 MQ 确认。Server.rollback 不清它。
 *   不能查询 id > lastId：事务先生成1后生成2，却先提交2时，晚提交的1仍需被采集。
 *   当前仅内存跟踪已解析id，源重启恢复/清理未实现；不使用 delivered 列替代 Meta 的消费游标。
 *
 * <p>上游角色：{@link com.alibaba.otter.canal.parse.inbound.mysql.MysqlConnection}；
 * 协议契约：{@link com.alibaba.otter.canal.parse.inbound.ErosaConnection}。
 * 这是JDBC日志输入适配，不是MySQL复制连接实现。
 */
public final class H2Connection implements ErosaConnection<H2LogEvent> {
    /**
     * 数据库侧由实验组装方创建的变更表；不是 H2 自带日志或 MySQL binlog 文件。
     * 其主键记录 ID 会借用为 Entry Header 的源位置，body 保存本例 Dml JSON。
     */
    public static final String TABLE_NAME = "canal_change_log";

    /**
     * 组装方拥有数据源，当前连接由本类创建/关闭。
     */
    private final DataSource dataSource;

    /**
     * 已完成 sink 的精确日志集合，connect/disconnect 不清除。
     */
    private final Set<Long> parsedLogIdSet = new HashSet<>();

    /**
     * 空闲轮询，不是测试猜测完成时间。
     */
    private final long pollIntervalMillis;

    /**
     * 只在 Parser 线程使用的源连接。
     */
    private Connection connection;

    /**
     * 绑定数据库与轮询参数，不创建业务表或触发器，也不在构造时启动采集。
     *
     * @param dataSource         源数据库连接来源，由组装方管理其生命周期
     * @param pollIntervalMillis 每轮查询已提交记录后的空闲间隔，单位毫秒
     */
    public H2Connection(DataSource dataSource, long pollIntervalMillis) {
        this.dataSource = Objects.requireNonNull(dataSource);
        if (pollIntervalMillis <= 0) throw new IllegalArgumentException("轮询间隔必须为正数");
        this.pollIntervalMillis = pollIntervalMillis;
    }

    /**
     * Parser 线程建立独立连接。
     *
     * <p>连接职责参考：{@link com.alibaba.otter.canal.parse.inbound.mysql.MysqlConnection#connect()}。本例打开JDBC日志连接，不建立MySQL复制连接。
     */
    @Override
    public void connect() throws IOException {
        try {
            connection = dataSource.getConnection();
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
        } catch (SQLException e) {
            throw new IOException("打开H2日志连接失败", e);
        }
    }

    /**
     * 每轮读取当前可见集合，仅跳过已经成功提交给 Sink 的精确编号。
     *
     * <p>输入适配参考：{@link com.alibaba.otter.canal.parse.inbound.mysql.MysqlConnection#dump(java.lang.String, java.lang.Long, com.alibaba.otter.canal.parse.inbound.SinkFunction)}。本例按精确已解析集合读取H2日志；不把日志id冒充MySQL binlog位置。
     */
    @Override
    public void dump(SinkFunction<H2LogEvent> sinkFunction)
            throws IOException, InterruptedException {
        while (!Thread.currentThread().isInterrupted()) {
            try (Statement statement = connection.createStatement();
                 ResultSet resultSet =
                         statement.executeQuery(
                                 "SELECT id, body FROM " + TABLE_NAME + " ORDER BY id")) {
                while (resultSet.next()) {
                    long id = resultSet.getLong("id");
                    if (parsedLogIdSet.contains(id)) continue;
                    H2LogEvent h2LogEvent = new H2LogEvent(id, resultSet.getString("body"));
                    if (!sinkFunction.sink(h2LogEvent)) return;
                    parsedLogIdSet.add(id);
                }
            } catch (SQLException e) {
                throw new IOException("读取H2日志失败", e);
            }
            Thread.sleep(pollIntervalMillis);
        }
    }

    /**
     * Parser 结束或重连时释放自己的连接，不关闭外部业务连接。
     *
     * <p>关闭职责参考：{@link com.alibaba.otter.canal.parse.inbound.mysql.MysqlConnection#disconnect()}。本例只关闭自己拥有的JDBC连接。
     */
    @Override
    public void disconnect() throws IOException {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException e) {
                throw new IOException("关闭H2日志连接失败", e);
            } finally {
                connection = null;
            }
        }
    }
}
