package com.xhj.mq.store.codec;

import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.store.StoredMessage;

import lombok.AllArgsConstructor;
import lombok.Data;

/**
 * JSON 记录的实际文件协议：路由与逻辑位置用于从正文日志重建 ConsumeQueue，不是第二份业务消息。
 * TODO:
 *  本对象是 commitlog/*.jsonl 的一整行记录结构，不是另一份状态快照或单独文件。
 *  messageQueue 标明 Broker/Topic/queueId，queueOffset 标明本队列第几条，storedMessage 包含 messageId 和完整 Message。
 *  它保存正文而不保存消费者组的 acknowledged；组之间共享原记录，各组确认进度保存在检查点。
 *  恢复先校验本记录，再用 {@link com.xhj.mq.store.DispatchRequest} 重建索引；两者一个含正文、一个只含地址，不是重复套壳。
 * <p>
 * TODO:
 *  一个 CommitLog 段内可连续编码多个本类对象；不是每个对象单独创建一个 jsonl 文件。六条消息的三个完整段文件见 {@link com.xhj.mq.store.CommitLog}。
 *  同一段可先写 events/Q0 的 M1，再写 logs/Q0 的 M2；记录自身保留队列身份，不能把“文件的第几行”当成某队列的 queueOffset。
 */
@Data
@AllArgsConstructor
public final class CommitLogRecord {
    /**
     * 本条记录所属的 Broker、Topic 与队列。
     */
    private final MessageQueue messageQueue;

    /**
     * 本队列的逻辑位置，不是文件字节数。
     */
    private final long queueOffset;

    /**
     * 唯一消息编号及不可变正文。
     *
     * TODO:持久内容链是 {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage} → {@link com.xhj.mq.store.DefaultMessageStore#putMessage} → {@link com.xhj.mq.store.CommitLog#putMessage} → {@link JsonMessageCodec#encode(Object)}。
     *   storedMessage.message 保存整个不可变 Message，FIFO 消息组在 JSON 中的路径为 storedMessage.message.messageGroup；恢复读取原值，消费者领取时再随正文返回。
     *   messageGroup 属于这条原消息，不按每个 consumerGroup 复制一份正文；各消费组自己的确认/次数状态仍保存于检查点。
     */
    private final StoredMessage storedMessage;
}
