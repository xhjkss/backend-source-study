package com.xhj.mq.store.queue;

import lombok.AllArgsConstructor;
import lombok.Data;

/**
 * 对应 {@link org.apache.rocketmq.store.queue.CqUnit} 的一条队列索引：不保存正文。
 * TODO:
 *  本对象就是 index.jsonl 的一行内容，而不是独立文件：queueOffset 是队列逻辑编号，pos/size 定位 CommitLog 字节区间。
 *  统一案例 M6 的实际索引是 {"queueOffset":1,"pos":1242,"size":211}；它是 events/Q1 的第二条消息，正文只占 4 字节而整条日志记录占 211 字节。
 *  它由 {@link com.xhj.mq.store.ConsumeQueue#putMessagePositionInfoWrapper} 保存，由 {@link com.xhj.mq.store.DefaultMessageStore#getMessage} 读取后定位正文。
 * <p>
 * TODO:
 *  数量关系：六条新增消息对应六个 CqUnit，分布在三个队列索引文件中；不是六个索引文件，也不是 CommitLog 中再存六份 CqUnit。
 *  同样的 queueOffset=1 在不同队列有不同 pos，所以必须先确定 {@link com.xhj.mq.model.message.MessageQueue}，再查这一行。
 *  读取 M6 时 pos/512=2，所以段基址是 1024；段内位置是 1242-1024=218，再取 size=211 字节。
 */
@Data
@AllArgsConstructor
public final class CqUnit {
    /**
     * 当前队列的逻辑位置。
     */
    private final long queueOffset;

    /**
     * 对应 CommitLog 的全局字节位置。
     */
    private final long pos;

    /**
     * 对应 JSONL 记录的字节长度。
     */
    private final int size;
}
