package com.xhj.canal.meta;

import com.alibaba.otter.canal.protocol.ClientIdentity;
import com.alibaba.otter.canal.protocol.position.LogPosition;
import com.alibaba.otter.canal.protocol.position.Position;
import com.alibaba.otter.canal.protocol.position.PositionRange;
import com.xhj.canal.common.CanalLifeCycle;

import java.util.Map;

/**
 * CanalMetaManager
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.meta.CanalMetaManager}，管理订阅、已确认游标和未确认批次。
 */
public interface CanalMetaManager extends CanalLifeCycle {
    /**
     * 注册一个采集订阅，不是 MQ 消费者组。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.CanalMetaManager#subscribe(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    void subscribe(ClientIdentity clientIdentity);

    /**
     * Server 检查是否已经订阅。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.CanalMetaManager#hasSubscribe(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    boolean hasSubscribe(ClientIdentity clientIdentity);

    /**
     * 读取已确认游标；首次为 null。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.CanalMetaManager#getCursor(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    Position getCursor(ClientIdentity clientIdentity);

    /**
     * Server.ack 更新已确认游标。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.CanalMetaManager#updateCursor(com.alibaba.otter.canal.protocol.ClientIdentity, com.alibaba.otter.canal.protocol.position.Position)}。
     */
    void updateCursor(ClientIdentity clientIdentity, Position position);

    /**
     * Server 非空领取后登记范围，生成该订阅的批次号。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.CanalMetaManager#addBatch(com.alibaba.otter.canal.protocol.ClientIdentity, com.alibaba.otter.canal.protocol.position.PositionRange)}。
     */
    Long addBatch(ClientIdentity clientIdentity, PositionRange<LogPosition> range);

    /**
     * Server 连续领取时从最近的未确认范围衔接。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.CanalMetaManager#getLastestBatch(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    PositionRange<LogPosition> getLastestBatch(ClientIdentity clientIdentity);

    /**
     * 按领取顺序移除首批，拒绝跳跃确认。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.CanalMetaManager#removeBatch(com.alibaba.otter.canal.protocol.ClientIdentity, java.lang.Long)}。
     */
    PositionRange<LogPosition> removeBatch(ClientIdentity clientIdentity, Long batchId);

    /**
     * Server.rollback 清除在途范围，不修改已确认游标。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.CanalMetaManager#clearAllBatchs(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    void clearAllBatchs(ClientIdentity clientIdentity);

    /**
     * 观测当前批次映射；返回副本，不暴露可修改容器。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.meta.CanalMetaManager#listAllBatchs(com.alibaba.otter.canal.protocol.ClientIdentity)}。
     */
    Map<Long, PositionRange<LogPosition>> listAllBatchs(ClientIdentity clientIdentity);
}
