package com.xhj.canal.meta;

import com.alibaba.otter.canal.protocol.ClientIdentity;
import com.alibaba.otter.canal.protocol.position.LogPosition;
import com.alibaba.otter.canal.protocol.position.Position;
import com.alibaba.otter.canal.protocol.position.PositionRange;
import com.xhj.canal.common.AbstractCanalLifeCycle;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/**
 * MemoryMetaManager
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.meta.MemoryMetaManager} 的订阅、游标与每订阅批次状态。
 * TODO:Controller → Instance.start 启动；Server.subscribe 创建订阅；getWithoutAck → addBatch；
 *   MQ commit → Server.ack → removeBatch/updateCursor；失败 → Server.rollback → clearAllBatchs。
 *   所有容器由本对象锁保护，持有锁期间不执行 MQ 调用；stop 清理内存，不提供重启持久化。
 */
public final class MemoryMetaManager extends AbstractCanalLifeCycle implements CanalMetaManager {
    /**
     * {@link #subscribe(ClientIdentity)} 加入，{@link #stop()} 清除；身份键在注册后不得修改。
     */
    private final Map<ClientIdentity, MemoryClientIdentityBatch> clientIdentity2BatchMap =
            new HashMap<>();

    /**
     * 仅 Server.ack → {@link #updateCursor(ClientIdentity, Position)} 更新；读取与 rollback 不修改。
     */
    private final Map<ClientIdentity, Position> clientIdentity2CursorMap = new HashMap<>();

    /**
     * 创建订阅的批次状态；重复订阅不抹除旧进度。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.MemoryMetaManager#subscribe(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    @Override
    public synchronized void subscribe(ClientIdentity clientIdentity) {
        ensureOpen();
        clientIdentity2BatchMap.computeIfAbsent(
                clientIdentity, key -> new MemoryClientIdentityBatch());
    }

    /**
     * 返回订阅是否存在。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.MemoryMetaManager#hasSubscribe(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    @Override
    public synchronized boolean hasSubscribe(ClientIdentity clientIdentity) {
        return running && clientIdentity2BatchMap.containsKey(clientIdentity);
    }

    /**
     * 返回已确认源位置。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.MemoryMetaManager#getCursor(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    @Override
    public synchronized Position getCursor(ClientIdentity clientIdentity) {
        getClientBatch(clientIdentity);
        return clientIdentity2CursorMap.get(clientIdentity);
    }

    /**
     * 确认时保存该批安全位置，不以数值大小判断源日志先后。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.MemoryMetaManager#updateCursor(com.alibaba.otter.canal.protocol.ClientIdentity, com.alibaba.otter.canal.protocol.position.Position)}。
     */
    @Override
    public synchronized void updateCursor(ClientIdentity clientIdentity, Position position) {
        getClientBatch(clientIdentity);
        clientIdentity2CursorMap.put(clientIdentity, position);
    }

    /**
     * 生成递增批次号，并关联完整范围。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.MemoryMetaManager#addBatch(com.alibaba.otter.canal.protocol.ClientIdentity, com.alibaba.otter.canal.protocol.position.PositionRange)}。
     */
    @Override
    public synchronized Long addBatch(
            ClientIdentity clientIdentity, PositionRange<LogPosition> range) {
        MemoryClientIdentityBatch memoryClientIdentityBatch = getClientBatch(clientIdentity);
        long batchId = ++memoryClientIdentityBatch.maxBatchId;
        memoryClientIdentityBatch.batchId2RangeMap.put(batchId, range);
        return batchId;
    }

    /**
     * 返回最近领取范围，空批次集合返回 null。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.MemoryMetaManager#getLastestBatch(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    @Override
    public synchronized PositionRange<LogPosition> getLastestBatch(ClientIdentity clientIdentity) {
        NavigableMap<Long, PositionRange<LogPosition>> batchId2RangeMap =
                getClientBatch(clientIdentity).batchId2RangeMap;
        return batchId2RangeMap.isEmpty() ? null : batchId2RangeMap.lastEntry().getValue();
    }

    /**
     * 必须先确认最早领取批次，不能跳过尚未处理的数据。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.MemoryMetaManager#removeBatch(com.alibaba.otter.canal.protocol.ClientIdentity, java.lang.Long)}。
     */
    @Override
    public synchronized PositionRange<LogPosition> removeBatch(
            ClientIdentity clientIdentity, Long batchId) {
        NavigableMap<Long, PositionRange<LogPosition>> batchId2RangeMap =
                getClientBatch(clientIdentity).batchId2RangeMap;
        if (batchId2RangeMap.isEmpty() || !batchId2RangeMap.firstKey().equals(batchId))
            throw new IllegalArgumentException("批次不存在或不是最早未确认批次: " + batchId);
        return batchId2RangeMap.remove(batchId);
    }

    /**
     * 失败后只释放批次映射，不回退已确认游标和最大批次号。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.MemoryMetaManager#clearAllBatchs(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    @Override
    public synchronized void clearAllBatchs(ClientIdentity clientIdentity) {
        getClientBatch(clientIdentity).batchId2RangeMap.clear();
    }

    /**
     * 返回在途映射副本。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.MemoryMetaManager#listAllBatchs(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    @Override
    public synchronized Map<Long, PositionRange<LogPosition>> listAllBatchs(
            ClientIdentity clientIdentity) {
        return Collections.unmodifiableMap(
                new LinkedHashMap<>(getClientBatch(clientIdentity).batchId2RangeMap));
    }

    /**
     * 实例停止后清理本实例的订阅状态。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.MemoryMetaManager#stop()}。
     */
    @Override
    public synchronized void stop() {
        super.stop();
        clientIdentity2BatchMap.clear();
        clientIdentity2CursorMap.clear();
    }

    /**
     * 校验订阅状态，禁止隐式创建不存在的订阅。
     */
    private MemoryClientIdentityBatch getClientBatch(ClientIdentity clientIdentity) {
        ensureOpen();
        MemoryClientIdentityBatch memoryClientIdentityBatch =
                clientIdentity2BatchMap.get(clientIdentity);
        if (memoryClientIdentityBatch == null)
            throw new IllegalStateException("尚未订阅: " + clientIdentity.getDestination());
        return memoryClientIdentityBatch;
    }

    /**
     * 元数据未启动时拒绝写入。
     */
    private void ensureOpen() {
        if (!running) throw new IllegalStateException("元数据未运行");
    }

    /**
     * 对应 {@link com.alibaba.otter.canal.meta.MemoryMetaManager.MemoryClientIdentityBatch} 的内部归属，不是新增通用上下文。
     * TODO:subscribe 创建；addBatch 推进编号并加范围，removeBatch/clearAllBatchs 移除范围但保留最大编号。
     */
    private static final class MemoryClientIdentityBatch {
        /**
         * 该订阅已分配的最大批次号。
         */
        private long maxBatchId;

        /**
         * 按批次号排序，支持连续领取和按序确认。
         */
        private final NavigableMap<Long, PositionRange<LogPosition>> batchId2RangeMap =
                new TreeMap<>();
    }
}
