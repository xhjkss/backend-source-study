package com.xhj.canal.sink.entry;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.xhj.canal.common.AbstractCanalLifeCycle;
import com.xhj.canal.sink.CanalEventSink;
import com.xhj.canal.store.CanalEventStore;
import com.xhj.canal.store.model.Event;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * EntryEventSink
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.sink.entry.EntryEventSink} 的 Entry→Event→Store.put 关系。
 * TODO:Instance.start 启动；Parser 线程经 sink 包装存储事件；Store 容量不足时该线程等待。
 *   接收方经 Server.ack 确认源批次后释放容量；不是由 MQ 消费者向 Broker 确认来释放。
 *   原 AbstractCanalEventSink 的 filter/handler 扩展未使用，不制造空基类；不省略本层真正的入存储职责。
 */
@Slf4j
public final class EntryEventSink extends AbstractCanalLifeCycle
        implements CanalEventSink<List<CanalEntry.Entry>> {
    /**
     * 当前实例事件存储，由组装方注入。
     */
    private final CanalEventStore<Event> eventStore;

    /**
     * 固定本 Sink 的输出存储。
     */
    public EntryEventSink(CanalEventStore<Event> eventStore) {
        this.eventStore = Objects.requireNonNull(eventStore);
    }

    /**
     * 每条 Entry 包装成一条 Event，整批交给存储。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.sink.entry.EntryEventSink#sink(java.util.List, java.net.InetSocketAddress, java.lang.String)}。保留 Entry→Event→Store.put，省略远端地址和过滤/下游扩展。
     */
    @Override
    public boolean sink(List<CanalEntry.Entry> entryList, String destination)
            throws InterruptedException {
        if (!running) throw new IllegalStateException("Sink 未运行");
        List<Event> eventList = new ArrayList<>();
        for (CanalEntry.Entry entry : entryList) eventList.add(new Event(entry));
        eventStore.put(eventList);
        log.info("CANAL_EVENTS_STORED destination={} count={}", destination, eventList.size());
        return true;
    }
}
