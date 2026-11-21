package com.xhj.canal.instance.core;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.xhj.canal.common.CanalLifeCycle;
import com.xhj.canal.meta.CanalMetaManager;
import com.xhj.canal.parse.CanalEventParser;
import com.xhj.canal.sink.CanalEventSink;
import com.xhj.canal.store.CanalEventStore;
import com.xhj.canal.store.model.Event;

import java.util.List;

/**
 * CanalInstance
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.instance.core.CanalInstance}：一条具名采集管线持有 Parser、Sink、Store、Meta。
 * TODO:多个 CanalInstance 归一个 Server 管理，Server 用 {@link #getDestination()} 作为注册表的键。
 *   这样同一服务可以分别管理各管线的生命周期、缓冲和订阅进度，而不要求每条管线另建一个 Server。
 *   destination 是实例逻辑名，不必等于库名、表名或 MQ Topic；一份实例也可以采集多张表。
 *   本接口表达组件关系，具体可直接使用 {@link AbstractCanalInstance}，不是所有组件都要业务重新实现。
 */
public interface CanalInstance extends CanalLifeCycle {
    /**
     * 返回采集实例的逻辑名 destination；用于 Server 注册、查找和接收方选择管线。
     * 调用方的 ClientIdentity.destination 应使用同一名称，才能访问这份实例的缓冲及进度。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.CanalInstance#getDestination()}。
     */
    String getDestination();

    /**
     * 返回源采集器。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.CanalInstance#getEventParser()}。
     */
    CanalEventParser<?> getEventParser();

    /**
     * 返回解析结果入存储桥。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.CanalInstance#getEventSink()}。
     */
    CanalEventSink<List<CanalEntry.Entry>> getEventSink();

    /**
     * 返回缓冲存储。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.CanalInstance#getEventStore()}。
     */
    CanalEventStore<Event> getEventStore();

    /**
     * 返回订阅元数据。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.CanalInstance#getMetaManager()}。
     */
    CanalMetaManager getMetaManager();
}
