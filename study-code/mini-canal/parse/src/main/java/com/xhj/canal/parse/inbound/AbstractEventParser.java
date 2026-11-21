package com.xhj.canal.parse.inbound;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.xhj.canal.common.AbstractCanalLifeCycle;
import com.xhj.canal.parse.CanalEventParser;
import com.xhj.canal.sink.CanalEventSink;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * AbstractEventParser
 *
 * @param <E> 源记录类型
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.parse.inbound.AbstractEventParser}：构造解析器/源连接，独立线程 dump→parse→sink。
 * TODO:Controller.start → Server.start(destination) → Instance.start → {@link #start()} 创建 parseThread。
 *   输入连接每条记录先交给 BinlogParser，再经 EntryEventSink.sink → Store.put 入缓冲；本类不发送 MQ、不改消费游标。
 *   原版事务缓冲、心跳、主备和并行解析省略；当前输入只包含已提交行事件，不伪造 MySQL 事务边界。
 */
@Slf4j
public abstract class AbstractEventParser<E> extends AbstractCanalLifeCycle
        implements CanalEventParser<E> {
    /**
     * 当前实例名，不等于 MQ Topic。
     */
    protected final String destination;

    /**
     * 解析结果的唯一出口，Instance 组装时确定。
     */
    private final CanalEventSink<List<CanalEntry.Entry>> eventSink;

    /**
     * start 创建，stop 中断并 join；生命周期内只启动一次。
     */
    private Thread parseThread;

    /**
     * 后台异常供观察，成功解析后清除，沿用原版 exception 的运行诊断含义。
     */
    private volatile Throwable exception;

    /**
     * 当前纯 Java 源的空闲/失败轮询间隔。
     */
    private final long pollIntervalMillis;

    /**
     * 绑定实例、Sink 和轮询间隔，不启动线程。
     */
    protected AbstractEventParser(
            String destination,
            CanalEventSink<List<CanalEntry.Entry>> eventSink,
            long pollIntervalMillis) {
        this.destination = Objects.requireNonNull(destination);
        this.eventSink = Objects.requireNonNull(eventSink);
        if (pollIntervalMillis <= 0) throw new IllegalArgumentException("轮询间隔必须为正数");
        this.pollIntervalMillis = pollIntervalMillis;
    }

    /**
     * 由具体源提供日志解释器。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.parse.inbound.AbstractEventParser#buildParser()}。
     */
    protected abstract BinlogParser<E> buildParser();

    /**
     * 由具体源提供连接，不让通用 Parser 依赖 H2。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.parse.inbound.AbstractEventParser#buildErosaConnection()}。
     */
    protected abstract ErosaConnection<E> buildErosaConnection();

    // ==================== 线程生命周期 ====================

    /**
     * 启动独立采集线程；MQ 发布线程是另一条线程。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.parse.inbound.AbstractEventParser#start()}。
     */
    @Override
    public synchronized void start() {
        if (parseThread != null) throw new IllegalStateException("Parser 已启动过");
        super.start();
        parseThread = new Thread(this::run, "canal-parser-" + destination);
        parseThread.start();
    }

    /**
     * 停止 dump 与容量等待并有界回收线程，不能由 Parser 自己等待自己。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.parse.inbound.AbstractEventParser#stop()}。
     */
    @Override
    public void stop() {
        super.stop();
        Thread thread = parseThread;
        if (thread == null) return;
        if (thread == Thread.currentThread()) throw new IllegalStateException("Parser 不能等待自身退出");
        thread.interrupt();
        try {
            thread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("等待 Parser 退出被中断", e);
        }
        if (thread.isAlive()) throw new IllegalStateException("Parser 未在期限内退出");
    }

    /**
     * 返回当前后台异常，不更改源进度。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.parse.inbound.AbstractEventParser#getException()}。
     */
    public Throwable getException() {
        return exception;
    }

    // ==================== dump、解析与提交 ====================

    /**
     * 源连接只在本线程使用；异常重连允许重复，不把输入编号当全局提交水位。
     *
     * <p>上游线程创建入口：{@link com.alibaba.otter.canal.parse.inbound.AbstractEventParser#start()}。原循环位于start创建的Runnable中，没有同名私有run方法。
     */
    private void run() {
        BinlogParser<E> binlogParser = buildParser();
        binlogParser.start();
        try {
            while (running) {
                ErosaConnection<E> erosaConnection = buildErosaConnection();
                try {
                    erosaConnection.connect();
                    erosaConnection.dump(
                            event -> {
                                if (!running) return false;
                                CanalEntry.Entry entry = binlogParser.parse(event);
                                log.info(
                                        "CANAL_ENTRY_PARSED destination={} sourceLogId={}",
                                        destination,
                                        entry.getHeader().getLogfileOffset());
                                boolean accepted = eventSink.sink(List.of(entry), destination);
                                if (accepted) exception = null;
                                return accepted;
                            });
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (IOException | RuntimeException e) {
                    exception = e;
                } finally {
                    try {
                        erosaConnection.disconnect();
                    } catch (IOException e) {
                        exception = e;
                    }
                }
                if (running)
                    try {
                        Thread.sleep(pollIntervalMillis);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
            }
        } finally {
            binlogParser.stop();
            running = false;
        }
    }
}
