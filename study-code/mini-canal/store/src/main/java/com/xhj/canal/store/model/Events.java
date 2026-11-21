package com.xhj.canal.store.model;

import com.alibaba.otter.canal.protocol.position.LogPosition;
import com.alibaba.otter.canal.protocol.position.PositionRange;

import java.util.List;

/**
 * Events
 *
 * @param <E> 存储事件类型
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.store.model.Events}，一次读取同时返回事件列表与位置范围。
 * TODO:Store.tryGet 创建本对象；Server 把 positionRange 登记到 MetaManager，返回的 Message 仅保存批次号和 Entry。
 *   列表按本轮队列顺序排列，位置范围关联精确endSeq；数据库日志不保存源消费确认状态。
 */
public final class Events<E> {
    /**
     * 本次查询的事件列表，构造后不增删。
     */
    private final List<E> eventList;

    /**
     * 本批起点、终点、安全确认点与精确队列 endSeq。
     */
    private final PositionRange<LogPosition> positionRange;

    /**
     * 保存 Store 创建的一个批次。
     *
     * <p>组装对应：{@link com.alibaba.otter.canal.store.model.Events#setPositionRange(com.alibaba.otter.canal.protocol.position.PositionRange)}。上游用无参对象和setter设置events/range，本例构造时一并固定。
     */
    public Events(List<E> eventList, PositionRange<LogPosition> positionRange) {
        this.eventList = List.copyOf(eventList);
        this.positionRange = positionRange;
    }

    /**
     * 返回本批事件。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.model.Events#getEvents()}。
     */
    public List<E> getEvents() {
        return eventList;
    }

    /**
     * MetaManager 登记本范围，确认时再取出。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.model.Events#getPositionRange()}。
     */
    public PositionRange<LogPosition> getPositionRange() {
        return positionRange;
    }
}
