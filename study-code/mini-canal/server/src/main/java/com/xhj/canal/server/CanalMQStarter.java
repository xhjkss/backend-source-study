package com.xhj.canal.server;

import com.alibaba.otter.canal.protocol.ClientIdentity;
import com.alibaba.otter.canal.protocol.Message;
import com.xhj.canal.connector.core.spi.CanalMQProducer;
import com.xhj.canal.connector.core.util.Callback;
import com.xhj.canal.server.embedded.CanalServerWithEmbedded;

import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * CanalMQStarter
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.server.CanalMQStarter} 的订阅→读取→MQ发送→源批次确认/回退循环。
 * TODO:组装方先 Controller.start，再 {@link #start()}；本线程不是 Parser 线程。
 *   发布线程 → Server.getWithoutAck(identity) → Instance.Meta/Store；send成功回调→Server.ack(identity)。
 *   失败回退的是 Store 读取位置与 Meta 在途范围，数据库日志不会被改成 delivered，也不由本类触发重采集。
 */
@Slf4j
public final class CanalMQStarter implements AutoCloseable {
    /**
     * 源批次服务，不包含目标消费状态。
     */
    private final CanalServerWithEmbedded canalServer;

    /**
     * 此发布器的源订阅，不是 MQ 消费者组。
     * {@link ClientIdentity#getDestination()} 选择从哪份 CanalInstance 领取/确认事件，
     * 由 {@link CanalServerWithEmbedded#subscribe(ClientIdentity)} 和后续批次入口使用；
     * 发送到哪个 MQ Topic 则由具体 canalMQProducer 配置，两种名称不必相同。
     */
    private final ClientIdentity clientIdentity;

    /**
     * 具体 MQ 发送实现，由外部组装。
     */
    private final CanalMQProducer canalMQProducer;

    /**
     * 每轮最多读取的 Entry 数量。
     */
    private final int batchSize;

    /**
     * 无数据或失败后的等待。
     */
    private final long pollIntervalMillis;

    /**
     * 首次后台诊断，后续恢复也不清除。
     */
    private final AtomicReference<Throwable> failureAtomicReference = new AtomicReference<>();

    /**
     * start 创建，stop 中断并等待；退出后不清引用。
     */
    private Thread publisherThread;

    /**
     * start置true；stop或run退出置false。
     */
    private volatile boolean running;

    /**
     * 固定源订阅和发送契约，构造时不启动线程。
     */
    public CanalMQStarter(
            CanalServerWithEmbedded server,
            ClientIdentity identity,
            CanalMQProducer producer,
            int batchSize,
            Duration interval) {
        canalServer = Objects.requireNonNull(server);
        clientIdentity = Objects.requireNonNull(identity);
        canalMQProducer = Objects.requireNonNull(producer);
        if (batchSize <= 0 || interval.toMillis() <= 0)
            throw new IllegalArgumentException("批次和轮询间隔必须为正数");
        this.batchSize = batchSize;
        pollIntervalMillis = interval.toMillis();
    }

    // ==================== 生命周期 ====================

    /**
     * 先订阅已启动实例，再创建发布线程。
     *
     * <p>上游启动入口：{@link com.alibaba.otter.canal.server.CanalMQStarter#start(java.lang.String)}。本例源身份在构造时固定，只启动一个发布线程，故start不再接收destination列表。
     */
    public synchronized void start() {
        if (publisherThread != null) throw new IllegalStateException("Starter 已启动过");
        canalServer.subscribe(clientIdentity);
        running = true;
        publisherThread = new Thread(this::run, "canal-mq-publisher");
        publisherThread.start();
    }

    /**
     * 先停止发布器，再由组装方关闭 Controller，避免回调访问已停止 Store。
     *
     * <p>上游停止职责：{@link com.alibaba.otter.canal.server.CanalMQStarter#destroy()}。上游外层方法名为destroy，而非stop；本例回收自己的发布线程，不关闭外部SDK。
     */
    public void stop() throws InterruptedException {
        Thread thread;
        synchronized (this) {
            running = false;
            thread = publisherThread;
        }
        if (thread != null) {
            if (thread == Thread.currentThread()) throw new IllegalStateException("发布线程不能等待自身");
            thread.interrupt();
            thread.join(5000);
            if (thread.isAlive()) throw new IllegalStateException("发布线程未退出");
        }
    }

    /**
     * 停止发布，但不关闭外部 Controller/SDK。
     *
     * <p>资源适配：{@link com.alibaba.otter.canal.server.CanalMQStarter#destroy()}。本例AutoCloseable桥接到stop，上游无同名close。
     */
    @Override
    public void close() throws InterruptedException {
        stop();
    }

    /**
     * 返回首次诊断。
     */
    public Throwable getFailure() {
        return failureAtomicReference.get();
    }

    /**
     * 返回真实线程是否退出。
     */
    public synchronized boolean isTerminated() {
        return publisherThread == null || !publisherThread.isAlive();
    }

    // ==================== 发布与批次反馈 ====================

    /**
     * 一个线程依次读取与发送；网络调用时不持有 Instance 的批次锁。
     *
     * <p>上游发布循环：{@link com.alibaba.otter.canal.server.CanalMQStarter#worker(java.lang.String, java.util.concurrent.atomic.AtomicBoolean, java.util.concurrent.CountDownLatch)}。本例保留读取/发送/确认阶段，省略多destination工作线程管理。
     */
    private void run() {
        try {
            while (running) {
                try {
                    Message message = canalServer.getWithoutAck(clientIdentity, batchSize);
                    if (message.getId() != -1) {
                        log.info(
                                "CANAL_BATCH_READ batchId={} count={}",
                                message.getId(),
                                message.getEntries().size());
                        canalMQProducer.send(
                                message,
                                new Callback() {
                                    /** MQ 全部保存后推进 Meta 游标和 Store 确认。 */
                                    @Override
                                    public void commit() {
                                        canalServer.ack(clientIdentity, message.getId());
                                        log.info("CANAL_SOURCE_ACK batchId={}", message.getId());
                                    }

                                    /** 重读尚未确认的缓冲，不重写业务日志。 */
                                    @Override
                                    public void rollback() {
                                        canalServer.rollback(clientIdentity);
                                    }
                                });
                        continue;
                    }
                } catch (RuntimeException exception) {
                    canalServer.rollback(clientIdentity);
                    if (!running) break;
                    failureAtomicReference.compareAndSet(null, exception);
                    log.warn("CANAL_BATCH_RETRY buffer remains unacknowledged", exception);
                }
                Thread.sleep(pollIntervalMillis);
            }
        } catch (InterruptedException exception) {
            if (running) failureAtomicReference.compareAndSet(null, exception);
            Thread.currentThread().interrupt();
        } finally {
            running = false;
        }
    }
}
