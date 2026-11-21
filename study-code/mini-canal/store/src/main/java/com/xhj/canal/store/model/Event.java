package com.xhj.canal.store.model;

import com.alibaba.otter.canal.protocol.CanalEntry;

/**
 * Event
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.store.model.Event}，由 EntryEventSink 创建并交给 EventStore。
 * TODO:一条 H2 行日志 → 一条 Entry → 一个 Event；内存队列序号不等于 Entry.header.logfileOffset 的 H2 日志编号。
 */
public final class Event {
    /**
     * Sink 构造后固定的协议事件；不是接收方的 Dml。
     */
    private final CanalEntry.Entry entry;

    /**
     * 保存一条不可变协议事件。
     *
     * <p>构造适配：{@link com.alibaba.otter.canal.store.model.Event#Event(com.alibaba.otter.canal.protocol.position.LogIdentity, com.alibaba.otter.canal.protocol.CanalEntry.Entry)}。本例每实例固定来源，只保留Entry，不重复raw协议副本。
     */
    public Event(CanalEntry.Entry entry) {
        this.entry = java.util.Objects.requireNonNull(entry);
    }

    /**
     * Server 读取批次时从 Event 提取协议正文。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.model.Event#getEntry()}。
     */
    public CanalEntry.Entry getEntry() {
        return entry;
    }
}
