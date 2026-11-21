package com.xhj.canal.store;

import com.alibaba.otter.canal.protocol.position.LogPosition;
import com.alibaba.otter.canal.protocol.position.Position;
import com.xhj.canal.common.CanalLifeCycle;
import com.xhj.canal.store.model.Events;

import java.util.List;

/**
 * CanalEventStore
 *
 * @param <E> 事件类型
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.store.CanalEventStore}，保留写入、按批读取、位置确认和回退的核心契约。
 */
public interface CanalEventStore<E> extends CanalLifeCycle {
    /**
     * Parser 经 Sink 写入事件；容量不足时等待，不覆盖未确认数据。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.CanalEventStore#put(java.util.List)}。
     */
    void put(List<E> eventList) throws InterruptedException;

    /**
     * Server 读取并推进 getSequence，返回位置范围。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.CanalEventStore#tryGet(com.alibaba.otter.canal.protocol.position.Position, int)}。
     */
    Events<E> tryGet(Position start, int batchSize);

    /**
     * 首次订阅从此位置读取；队列为空返回 null。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.CanalEventStore#getFirstPosition()}。
     */
    LogPosition getFirstPosition();

    /**
     * 确认精确 endSeq，释放容量；日志位置用于验证对应关系，不比较源编号大小。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.CanalEventStore#ack(com.alibaba.otter.canal.protocol.position.Position, java.lang.Long)}。
     */
    void ack(Position position, Long seqId);

    /**
     * getSequence 回到 ackSequence，允许重新领取尚未确认事件。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.CanalEventStore#rollback()}。
     */
    void rollback();
}
