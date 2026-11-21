package com.xhj.canal.instance.core;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.xhj.canal.common.AbstractCanalLifeCycle;
import com.xhj.canal.meta.CanalMetaManager;
import com.xhj.canal.parse.CanalEventParser;
import com.xhj.canal.sink.CanalEventSink;
import com.xhj.canal.store.CanalEventStore;
import com.xhj.canal.store.model.Event;

import java.util.List;
import java.util.Objects;

/**
 * AbstractCanalInstance
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.instance.core.AbstractCanalInstance}，按依赖顺序启动核心组件。
 * TODO:原类本身也不是 Java abstract 类；当前直接注入组件，省略 Spring/manager 配置实现，不添加空子类。
 *   Controller.start → Server.start(destination) → 本类 start：Meta → Store → Sink → Parser；stop 反序。
 */
public class AbstractCanalInstance extends AbstractCanalLifeCycle implements CanalInstance {
    /**
     * 此组 Parser/Sink/Store/Meta 的逻辑名，作为 Server 注册表中的实例键，不是表名或 MQ Topic。
     * 构造器赋值后不变；Server.start(destination) 校验它与注册键一致，后续订阅/批次操作用同名定位本实例。
     * 名称契约见 {@link CanalInstance#getDestination()}，不表示另一份目标数据存储。
     */
    private final String destination;

    /**
     * 源采集生命周期。
     */
    private final CanalEventParser<?> eventParser;

    /**
     * Entry 进入存储的桥。
     */
    private final CanalEventSink<List<CanalEntry.Entry>> eventSink;

    /**
     * Parser 写、Server 读/确认的同一份缓冲。
     */
    private final CanalEventStore<Event> eventStore;

    /**
     * 由 Server 更新的同一份订阅与批次状态。
     */
    private final CanalMetaManager metaManager;

    /**
     * 将一组实际组件绑定到具名采集实例，不隐式创建 H2 或 MQ。
     *
     * @param destination 本实例逻辑名，须与 Server 启动配置及源 ClientIdentity 中的 destination 对齐
     */
    public AbstractCanalInstance(
            String destination,
            CanalEventParser<?> parser,
            CanalEventSink<List<CanalEntry.Entry>> sink,
            CanalEventStore<Event> store,
            CanalMetaManager meta) {
        this.destination = Objects.requireNonNull(destination);
        eventParser = Objects.requireNonNull(parser);
        eventSink = Objects.requireNonNull(sink);
        eventStore = Objects.requireNonNull(store);
        metaManager = Objects.requireNonNull(meta);
    }

    /**
     * 上游启动次序；失败时关闭已经启动的组件。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.AbstractCanalInstance#start()}。
     */
    @Override
    public void start() {
        super.start();
        try {
            metaManager.start();
            eventStore.start();
            eventSink.start();
            eventParser.start();
        } catch (RuntimeException exception) {
            try {
                stop();
            } catch (RuntimeException cleanup) {
                exception.addSuppressed(cleanup);
            }
            throw exception;
        }
    }

    /**
     * 先停 Parser 避免继续写入，随后依次关闭下游资源。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.AbstractCanalInstance#stop()}。
     */
    @Override
    public void stop() {
        if (eventParser.isStart()) eventParser.stop();
        if (eventSink.isStart()) eventSink.stop();
        if (eventStore.isStart()) eventStore.stop();
        if (metaManager.isStart()) metaManager.stop();
        super.stop();
    }

    /**
     * 实例名。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.AbstractCanalInstance#getDestination()}。
     */
    @Override
    public String getDestination() {
        return destination;
    }

    /**
     * 源采集器。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.AbstractCanalInstance#getEventParser()}。
     */
    @Override
    public CanalEventParser<?> getEventParser() {
        return eventParser;
    }

    /**
     * 入存储桥。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.AbstractCanalInstance#getEventSink()}。
     */
    @Override
    public CanalEventSink<List<CanalEntry.Entry>> getEventSink() {
        return eventSink;
    }

    /**
     * 本实例的缓冲。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.AbstractCanalInstance#getEventStore()}。
     */
    @Override
    public CanalEventStore<Event> getEventStore() {
        return eventStore;
    }

    /**
     * 本实例的元数据。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.AbstractCanalInstance#getMetaManager()}。
     */
    @Override
    public CanalMetaManager getMetaManager() {
        return metaManager;
    }
}
