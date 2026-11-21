package com.xhj.canal.server.embedded;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.alibaba.otter.canal.protocol.ClientIdentity;
import com.alibaba.otter.canal.protocol.Message;
import com.alibaba.otter.canal.protocol.position.LogPosition;
import com.alibaba.otter.canal.protocol.position.Position;
import com.alibaba.otter.canal.protocol.position.PositionRange;
import com.xhj.canal.common.AbstractCanalLifeCycle;
import com.xhj.canal.instance.core.CanalInstance;
import com.xhj.canal.instance.core.CanalInstanceGenerator;
import com.xhj.canal.meta.CanalMetaManager;
import com.xhj.canal.store.model.Event;
import com.xhj.canal.store.model.Events;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * CanalServerWithEmbedded
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.server.embedded.CanalServerWithEmbedded}，经 Instance 找 Meta/Store，批次范围归 MetaManager 管理。
 * TODO:WithEmbedded 沿用上游“嵌入式服务”的命名：调用方与本对象处于同一个 JVM，直接调用 Java 方法。
 *   例如 MQStarter 直接调用 getWithoutAck/ack，不先经过 Canal 网络协议；这不表示使用嵌入式数据库或只用一个线程。
 *   上游 {@link com.alibaba.otter.canal.server.netty.CanalServerWithNetty} 负责网络接入，内部也委托嵌入式核心，
 *   因而不是两套独立的批次实现。本例只保留嵌入式入口，没有实现远程 Canal 读取端口；MQ 仍使用自己的网络通信。
 * <p>
 * TODO:Controller 启动实例；MQStarter/直连测试先 subscribe，再 getWithoutAck/ack/rollback。
 *   每次批次操作锁定对应 CanalInstance，保证 Meta 与 Store 的推进顺序一致；锁外才执行 MQ RPC。
 *   当前每个实例只允许一个采集订阅，但支持该订阅连续领取多个在途批次并按序确认。
 */
public final class CanalServerWithEmbedded extends AbstractCanalLifeCycle {
    /**
     * 根据 destination 提供对应实例的生成器；Server 负责名称路由，不反向依赖 H2 或具体输入组装。
     */
    private final CanalInstanceGenerator canalInstanceGenerator;

    /**
     * 本 Server 按实例逻辑名管理采集管线：一个 Server 可以持有多份 CanalInstance。
     * TODO:destination 字面意为“目的地”，但在 Canal API 中约定为“要访问的采集实例名”，不是输出目标。
     *   例如 source-a → 实例 A，source-b → 实例 B；每个实例关联自己的 Parser、Sink、Store、Meta。
     *   名称在当前 Server 的注册表内区分实例，不是全局 ID、业务表名、数据库地址或 MQ Topic。
     *   一份实例可以采集多张表，不必为每张表新建 Instance 或 Server；各实例分别保存事件和进度。
     *   {@link #start(String)} → {@link CanalInstanceGenerator#generate(String)} 创建并注册；
     *   {@link #stop(String)} 停止并移除。订阅及批次入口通过 ClientIdentity.destination 找到同一份实例。
     */
    private final Map<String, CanalInstance> destination2CanalInstanceMap =
            new ConcurrentHashMap<>();

    /**
     * 每个 destination 对应当前精简实现允许的唯一源订阅；不同实例的订阅分别登记。
     * {@link #subscribe(ClientIdentity)} 写入，{@link #stop(String)} 移除，避免把同实例的共享读取指针伪装为多订阅广播。
     */
    private final Map<String, ClientIdentity> destination2ClientIdentityMap =
            new ConcurrentHashMap<>();

    /**
     * 注入实例生成器。
     */
    public CanalServerWithEmbedded(CanalInstanceGenerator generator) {
        canalInstanceGenerator = Objects.requireNonNull(generator);
    }

    // ==================== 实例生命周期与订阅 ====================

    /**
     * Controller 按 destination 逐个启动实例，实例内部管理四个核心组件。
     * 同名已注册时复用该映射；未注册时调用生成器，并校验实例自身名称与注册键一致。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.server.embedded.CanalServerWithEmbedded#start(java.lang.String)}。
     *
     * @param destination 要启动的采集实例逻辑名，须与生成器返回实例的 getDestination() 一致
     */
    public void start(String destination) {
        if (!running) throw new IllegalStateException("Server 未运行");
        CanalInstance canalInstance =
                destination2CanalInstanceMap.computeIfAbsent(
                        destination, canalInstanceGenerator::generate);
        synchronized (canalInstance) {
            if (!destination.equals(canalInstance.getDestination()))
                throw new IllegalArgumentException("实例名不一致");
            canalInstance.start();
        }
    }

    /**
     * 按 destination 停止对应实例，成功后释放该实例及其订阅的注册关系；其他实例保持不变。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.server.embedded.CanalServerWithEmbedded#stop(java.lang.String)}。
     *
     * @param destination 当前 Server 内要停止的采集实例名
     */
    public void stop(String destination) {
        CanalInstance canalInstance = destination2CanalInstanceMap.get(destination);
        if (canalInstance != null) {
            synchronized (canalInstance) {
                canalInstance.stop();
                destination2CanalInstanceMap.remove(destination);
                destination2ClientIdentityMap.remove(destination);
            }
        }
    }

    /**
     * Server 停止时收回所有实例。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.server.embedded.CanalServerWithEmbedded#stop()}。
     */
    @Override
    public void stop() {
        for (String destination : List.copyOf(destination2CanalInstanceMap.keySet()))
            stop(destination);
        super.stop();
    }

    /**
     * 先用 ClientIdentity.destination 选择实例，再在该实例的 Meta 中登记源订阅。
     * 订阅的是一条具名采集管线，不是按该字符串选择 MQ Topic 或源数据库网络连接。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.server.embedded.CanalServerWithEmbedded#subscribe(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    public void subscribe(ClientIdentity clientIdentity) {
        CanalInstance canalInstance = getInstance(clientIdentity.getDestination());
        synchronized (canalInstance) {
            ClientIdentity existingClientIdentity =
                    destination2ClientIdentityMap.putIfAbsent(
                            clientIdentity.getDestination(), clientIdentity);
            if (existingClientIdentity != null && !existingClientIdentity.equals(clientIdentity))
                throw new IllegalStateException("当前实例仅支持一个采集订阅");
            canalInstance.getMetaManager().subscribe(clientIdentity);
        }
    }

    // ==================== 读取、确认与回退 ====================

    /**
     * 读取推进 Store.getSequence，Meta.addBatch 为非空范围分配批次号。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.server.embedded.CanalServerWithEmbedded#getWithoutAck(com.alibaba.otter.canal.protocol.ClientIdentity, int)}。
     */
    public Message getWithoutAck(ClientIdentity clientIdentity, int batchSize) {
        CanalInstance canalInstance = getSubscribedInstance(clientIdentity);
        synchronized (canalInstance) {
            CanalMetaManager metaManager = canalInstance.getMetaManager();
            PositionRange<LogPosition> lastRange = metaManager.getLastestBatch(clientIdentity);
            Position startPosition =
                    lastRange == null ? metaManager.getCursor(clientIdentity) : lastRange.getEnd();
            if (startPosition == null)
                startPosition = canalInstance.getEventStore().getFirstPosition();
            Events<Event> events = canalInstance.getEventStore().tryGet(startPosition, batchSize);
            if (events.getEvents().isEmpty()) return new Message(-1, List.of());
            long batchId = metaManager.addBatch(clientIdentity, events.getPositionRange());
            List<CanalEntry.Entry> entryList = new ArrayList<>();
            for (Event event : events.getEvents()) entryList.add(event.getEntry());
            return new Message(batchId, entryList);
        }
    }

    /**
     * 沿用原版先移除首批、更新游标、确认存储的主阶段；当前为同进程内存状态，不宣称跨组件磁盘事务。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.server.embedded.CanalServerWithEmbedded#ack(com.alibaba.otter.canal.protocol.ClientIdentity, long)}。
     */
    public void ack(ClientIdentity clientIdentity, long batchId) {
        CanalInstance canalInstance = getSubscribedInstance(clientIdentity);
        synchronized (canalInstance) {
            PositionRange<LogPosition> range =
                    canalInstance.getMetaManager().removeBatch(clientIdentity, batchId);
            canalInstance.getMetaManager().updateCursor(clientIdentity, range.getAck());
            canalInstance.getEventStore().ack(range.getEnd(), range.getEndSeq());
        }
    }

    /**
     * 清除在途映射并回退读取指针；不回滚源业务，不清已确认游标，不要求 Parser 重读源日志。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.server.embedded.CanalServerWithEmbedded#rollback(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    public void rollback(ClientIdentity clientIdentity) {
        CanalInstance canalInstance = getSubscribedInstance(clientIdentity);
        synchronized (canalInstance) {
            canalInstance.getMetaManager().clearAllBatchs(clientIdentity);
            canalInstance.getEventStore().rollback();
        }
    }

    /**
     * 对照原版 listBatchIds，用于理解在途批次，不暴露可修改容器。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.server.embedded.CanalServerWithEmbedded#listBatchIds(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    public List<Long> listBatchIds(ClientIdentity clientIdentity) {
        CanalInstance canalInstance = getSubscribedInstance(clientIdentity);
        synchronized (canalInstance) {
            return List.copyOf(
                    canalInstance.getMetaManager().listAllBatchs(clientIdentity).keySet());
        }
    }

    // ==================== 内部状态检查 ====================

    /**
     * 从名称注册表中定位已启动实例；本方法不创建实例、不建立网络连接。
     * {@link #subscribe(ClientIdentity)} 直接传入 ClientIdentity.destination；
     * 其余批次入口通过 {@link #getSubscribedInstance(ClientIdentity)} 传入同一字段。
     */
    private CanalInstance getInstance(String destination) {
        CanalInstance canalInstance = destination2CanalInstanceMap.get(destination);
        if (!running || canalInstance == null || !canalInstance.isStart())
            throw new IllegalStateException("实例未运行: " + destination);
        return canalInstance;
    }

    /**
     * 批次入口先以 ClientIdentity.destination 选择实例，再校验该实例是否登记了此订阅。
     * 共同调用链：getWithoutAck / ack / rollback / listBatchIds → 本方法 → getInstance → 对应实例的 Meta/Store。
     * 因而批次号并不单独决定操作对象，实例与订阅身份也是定位进度所需的上下文。
     */
    private CanalInstance getSubscribedInstance(ClientIdentity clientIdentity) {
        CanalInstance canalInstance = getInstance(clientIdentity.getDestination());
        if (!canalInstance.getMetaManager().hasSubscribe(clientIdentity))
            throw new IllegalStateException("尚未订阅");
        return canalInstance;
    }
}
