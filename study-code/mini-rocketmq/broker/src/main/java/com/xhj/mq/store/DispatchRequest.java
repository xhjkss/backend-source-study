package com.xhj.mq.store;

import com.xhj.mq.model.message.MessageQueue;

import lombok.AllArgsConstructor;
import lombok.Data;

/**
 * 对应 {@link org.apache.rocketmq.store.DispatchRequest} 的索引分发角色：只有位置信息，不复制正文。
 * TODO:
 *  这是内存中的索引分发结果，没有自己的 DispatchRequest 文件；{@link CommitLog#putMessage} 写完正文后创建它。
 *  messageQueue/consumeQueueOffset 说明是哪条队列记录，commitLogOffset/msgSize 说明正文保存在哪段字节区间。
 *  {@link com.xhj.mq.store.queue.ConsumeQueueStore#putMessagePositionInfoWrapper} 根据它写入 CqUnit；它不是消费者请求，也不代表检查点提交成功。
 * <p>
 * TODO:
 *  沿统一案例追加 M6 后，本对象为 messageQueue=(broker-a,events,1)、consumeQueueOffset=1、commitLogOffset=1242、msgSize=211。
 *  传给 ConsumeQueue 后保存的行是 {"queueOffset":1,"pos":1242,"size":211}；字段含义一致，只是一个用于分发、一个用于索引落盘。
 *  前一阶段该队列只有 M3 的一行索引，追加后变成 M3/M6 两行，原来的 M3 位置不变。
 */
@Data
@AllArgsConstructor
public final class DispatchRequest {
    /**
     * Topic/queueId 身份。
     */
    private final MessageQueue messageQueue;

    /**
     * 队列逻辑位置。
     */
    private final long consumeQueueOffset;

    /**
     * CommitLog 全局字节位置，包含分段基址。
     */
    private final long commitLogOffset;

    /**
     * 本条 JSONL 记录的 UTF-8 字节数。
     */
    private final int msgSize;
}
